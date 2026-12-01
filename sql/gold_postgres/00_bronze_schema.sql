CREATE SCHEMA IF NOT EXISTS project_bronze;

CREATE TABLE IF NOT EXISTS project_bronze.raw_port_visits (
    id BIGSERIAL PRIMARY KEY,
    source_file TEXT NOT NULL,
    loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS project_bronze.raw_vessel_events (
    id BIGSERIAL PRIMARY KEY,
    event_type TEXT NOT NULL,
    source_file TEXT NOT NULL,
    loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS project_bronze.raw_ais_gaps (
    id BIGSERIAL PRIMARY KEY,
    source_file TEXT NOT NULL,
    loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload JSONB NOT NULL
);

CREATE TABLE IF NOT EXISTS project_bronze.raw_vessels (
    id BIGSERIAL PRIMARY KEY,
    source_file TEXT NOT NULL,
    loaded_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    payload JSONB NOT NULL
);