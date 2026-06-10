-- Table principale des données météo transformées
CREATE TABLE IF NOT EXISTS weather_data (
    id                SERIAL,
    city              VARCHAR(100)     NOT NULL,
    execution_date    DATE             NOT NULL,
    measured_at       TIMESTAMP        NOT NULL,
    temperature_c     NUMERIC(5, 2),
    humidity_pct      NUMERIC(5, 2),
    wind_speed_kmh    NUMERIC(6, 2),
    precipitation_mm  NUMERIC(6, 2),
    ingested_at       TIMESTAMP        NOT NULL DEFAULT NOW(),
    PRIMARY KEY (city, measured_at)
);

-- Table de traçabilité d'ingestion
CREATE TABLE IF NOT EXISTS ingestion_log (
    id             SERIAL PRIMARY KEY,
    dag_id         VARCHAR(200)  NOT NULL,
    run_id         VARCHAR(200)  NOT NULL,
    city           VARCHAR(100)  NOT NULL,
    execution_date DATE          NOT NULL,
    status         VARCHAR(20)   NOT NULL,  -- 'success' | 'quality_failure' | 'error'
    records_loaded INTEGER,
    error_message  TEXT,
    logged_at      TIMESTAMP     NOT NULL DEFAULT NOW()
);

-- Table d'archivage des données brutes
CREATE TABLE IF NOT EXISTS weather_raw_archive (
    id             SERIAL PRIMARY KEY,
    city           VARCHAR(100)  NOT NULL,
    execution_date DATE          NOT NULL,
    raw_payload    JSONB         NOT NULL,
    archived_at    TIMESTAMP     NOT NULL DEFAULT NOW(),
    UNIQUE (city, execution_date)
);
