import logging
from typing import List, Dict, Any

logger = logging.getLogger(__name__)


def transform_weather(raw_data: dict, city: str, execution_date: str) -> List[Dict[str, Any]]:
    hourly = raw_data.get("hourly", {})
    times = hourly.get("time", [])
    temperatures = hourly.get("temperature_2m", [])
    humidities = hourly.get("relative_humidity_2m", [])
    wind_speeds = hourly.get("wind_speed_10m", [])
    precipitations = hourly.get("precipitation", [])

    records = []
    for i, time in enumerate(times):
        record = {
            "city": city,
            "execution_date": execution_date,
            "measured_at": time,
            "temperature_c": temperatures[i] if i < len(temperatures) else None,
            "humidity_pct": humidities[i] if i < len(humidities) else None,
            "wind_speed_kmh": wind_speeds[i] if i < len(wind_speeds) else None,
            "precipitation_mm": precipitations[i] if i < len(precipitations) else None,
        }
        records.append(record)

    logger.info("Transformed %d records for %s", len(records), city)
    return records
