CREATE TABLE IF NOT EXISTS station_status_raw (
  raw_id BIGSERIAL PRIMARY KEY,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  station_id TEXT,
  observed_at TIMESTAMPTZ,
  payload_json JSONB NOT NULL,
  source TEXT NOT NULL DEFAULT 'velib'
);

CREATE INDEX IF NOT EXISTS idx_raw_station_time ON station_status_raw(station_id, observed_at);
CREATE INDEX IF NOT EXISTS idx_raw_observed_at ON station_status_raw(observed_at);

CREATE TABLE IF NOT EXISTS dim_station (
  station_id TEXT PRIMARY KEY,
  name TEXT,
  lat DOUBLE PRECISION,
  lon DOUBLE PRECISION,
  capacity INTEGER
);

CREATE TABLE IF NOT EXISTS fact_station_status (
  station_id TEXT NOT NULL REFERENCES dim_station(station_id),
  observed_at TIMESTAMPTZ NOT NULL,
  bikes_mechanical INTEGER,
  bikes_ebike INTEGER,
  docks_available INTEGER,
  capacity_snapshot INTEGER,
  is_installed SMALLINT,
  is_renting SMALLINT,
  is_returning SMALLINT,
  station_status TEXT,
  PRIMARY KEY (station_id, observed_at)
);

CREATE INDEX IF NOT EXISTS idx_fact_observed_at ON fact_station_status(observed_at);

CREATE TABLE IF NOT EXISTS kpi_station_hourly (
  station_id TEXT NOT NULL REFERENCES dim_station(station_id),
  hour_start TIMESTAMPTZ NOT NULL,
  avg_availability_rate DOUBLE PRECISION,
  saturation_ratio DOUBLE PRECISION,
  empty_ratio DOUBLE PRECISION,
  avg_ebike_share DOUBLE PRECISION,
  PRIMARY KEY (station_id, hour_start)
);