CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE DATABASE mlflow OWNER ptdll;

CREATE TABLE IF NOT EXISTS ingestion_batch (
    batch_id uuid PRIMARY KEY,
    source text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'partial')),
    record_count bigint NOT NULL DEFAULT 0,
    error_count bigint NOT NULL DEFAULT 0,
    source_uri text,
    is_synthetic boolean NOT NULL DEFAULT false
);

CREATE TABLE IF NOT EXISTS region (
    region_id text PRIMARY KEY,
    region_name text NOT NULL,
    country_code char(2) NOT NULL,
    country_name text NOT NULL,
    geom geometry(MultiPolygon, 4326)
);

CREATE TABLE IF NOT EXISTS station (
    station_id text PRIMARY KEY,
    station_name text NOT NULL,
    region_id text REFERENCES region(region_id),
    source text NOT NULL,
    elevation_m double precision,
    active boolean NOT NULL DEFAULT true,
    geom geometry(Point, 4326) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_region_geom ON region USING gist (geom);
CREATE INDEX IF NOT EXISTS idx_station_geom ON station USING gist (geom);

CREATE TABLE IF NOT EXISTS current_fire_hotspot (
    fire_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_time timestamptz NOT NULL,
    frp double precision,
    confidence text,
    satellite text,
    source_batch_id uuid REFERENCES ingestion_batch(batch_id),
    is_synthetic boolean NOT NULL DEFAULT false,
    geom geometry(Point, 4326) NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_fire_event_time ON current_fire_hotspot (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_fire_geom ON current_fire_hotspot USING gist (geom);

CREATE TABLE IF NOT EXISTS environment_observation_hourly (
    observed_at timestamptz NOT NULL,
    station_id text NOT NULL REFERENCES station(station_id),
    pm25 double precision,
    temperature_c double precision,
    humidity_pct double precision,
    precipitation_mm double precision,
    wind_speed_ms double precision,
    wind_direction_deg double precision,
    fire_count_25km integer,
    fire_count_50km integer,
    fire_count_100km integer,
    avg_frp_50km double precision,
    max_frp_50km double precision,
    nearest_fire_km double precision,
    is_synthetic boolean NOT NULL DEFAULT false,
    PRIMARY KEY (observed_at, station_id)
);

SELECT create_hypertable(
    'environment_observation_hourly',
    by_range('observed_at'),
    if_not_exists => true
);

CREATE INDEX IF NOT EXISTS idx_observation_station_time
    ON environment_observation_hourly (station_id, observed_at DESC);

CREATE TABLE IF NOT EXISTS data_quality_result (
    result_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id uuid NOT NULL REFERENCES ingestion_batch(batch_id),
    checked_at timestamptz NOT NULL DEFAULT now(),
    rule_name text NOT NULL,
    status text NOT NULL CHECK (status IN ('passed', 'warning', 'failed')),
    affected_rows bigint NOT NULL DEFAULT 0,
    details jsonb NOT NULL DEFAULT '{}'::jsonb
);

