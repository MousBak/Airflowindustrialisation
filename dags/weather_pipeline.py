import json
import logging
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "plugins"))

from extractors.open_meteo import fetch_weather, CITIES
from transformers.weather import transform_weather
from quality.checks import run_quality_checks

logger = logging.getLogger(__name__)

POSTGRES_CONN_ID = "postgres_weather"
DAG_ID = "weather_pipeline"

DEFAULT_ARGS = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=10),
    "email_on_failure": False,
    "email_on_retry": False,
}


def _get_cities() -> list:
    raw = Variable.get("weather_cities", default_var=None)
    if raw:
        return json.loads(raw)
    return list(CITIES.keys())


# ── Task functions ─────────────────────────────────────────────────────────────

def extract_and_archive(city: str, **context):
    execution_date = context["ds"]
    data = fetch_weather(city, execution_date)

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(
        """
        INSERT INTO weather_raw_archive (city, execution_date, raw_payload)
        VALUES (%s, %s, %s)
        ON CONFLICT (city, execution_date) DO UPDATE
            SET raw_payload  = EXCLUDED.raw_payload,
                archived_at  = NOW()
        """,
        parameters=(city, execution_date, json.dumps(data)),
    )
    logger.info("Archived raw data for %s on %s", city, execution_date)
    context["ti"].xcom_push(key=f"raw_{city}", value=data)


def transform(city: str, **context):
    execution_date = context["ds"]
    city_slug = city.lower().replace(" ", "_")
    raw = context["ti"].xcom_pull(task_ids=f"extract_{city_slug}", key=f"raw_{city}")
    records = transform_weather(raw, city, execution_date)
    context["ti"].xcom_push(key=f"records_{city}", value=records)


def quality_check_branch(city: str, **context):
    city_slug = city.lower().replace(" ", "_")
    records = context["ti"].xcom_pull(task_ids=f"transform_{city_slug}", key=f"records_{city}")
    passed, message = run_quality_checks(records, city)
    context["ti"].xcom_push(key=f"qc_message_{city}", value=message)

    if passed:
        return f"load_{city_slug}"
    return f"skip_load_{city_slug}"


def load(city: str, **context):
    execution_date = context["ds"]
    run_id = context["run_id"]
    city_slug = city.lower().replace(" ", "_")
    records = context["ti"].xcom_pull(task_ids=f"transform_{city_slug}", key=f"records_{city}")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    rows_loaded = 0

    for r in records:
        hook.run(
            """
            INSERT INTO weather_data
                (city, execution_date, measured_at, temperature_c, humidity_pct,
                 wind_speed_kmh, precipitation_mm)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (city, measured_at) DO NOTHING
            """,
            parameters=(
                r["city"], r["execution_date"], r["measured_at"],
                r["temperature_c"], r["humidity_pct"],
                r["wind_speed_kmh"], r["precipitation_mm"],
            ),
        )
        rows_loaded += 1

    _write_ingestion_log(hook, DAG_ID, run_id, city, execution_date, "success", rows_loaded, None)
    logger.info("Loaded %d records for %s", rows_loaded, city)


def skip_load(city: str, **context):
    execution_date = context["ds"]
    run_id = context["run_id"]
    message = context["ti"].xcom_pull(key=f"qc_message_{city}")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    _write_ingestion_log(hook, DAG_ID, run_id, city, execution_date, "quality_failure", 0, message)
    logger.warning("Load skipped for %s — quality failure: %s", city, message)


def _write_ingestion_log(hook, dag_id, run_id, city, execution_date, status, records_loaded, error_message):
    hook.run(
        """
        INSERT INTO ingestion_log (dag_id, run_id, city, execution_date, status, records_loaded, error_message)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        parameters=(dag_id, run_id, city, execution_date, status, records_loaded, error_message),
    )


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id=DAG_ID,
    description="Weather pipeline: extract, archive, transform, QC, load — Open-Meteo",
    default_args=DEFAULT_ARGS,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["weather", "open-meteo", "postgres"],
) as dag:

    cities = _get_cities()

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    for city in cities:
        city_slug = city.lower().replace(" ", "_")

        t_extract = PythonOperator(
            task_id=f"extract_{city_slug}",
            python_callable=extract_and_archive,
            op_kwargs={"city": city},
        )

        t_transform = PythonOperator(
            task_id=f"transform_{city_slug}",
            python_callable=transform,
            op_kwargs={"city": city},
        )

        t_qc = BranchPythonOperator(
            task_id=f"quality_check_{city_slug}",
            python_callable=quality_check_branch,
            op_kwargs={"city": city},
        )

        t_load = PythonOperator(
            task_id=f"load_{city_slug}",
            python_callable=load,
            op_kwargs={"city": city},
        )

        t_skip = PythonOperator(
            task_id=f"skip_load_{city_slug}",
            python_callable=skip_load,
            op_kwargs={"city": city},
        )

        start >> t_extract >> t_transform >> t_qc >> [t_load, t_skip] >> end
