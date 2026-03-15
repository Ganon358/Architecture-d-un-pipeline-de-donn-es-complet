import os
import json
import time
from datetime import datetime, timezone

from dateutil import parser as dtparser
from prometheus_client import Counter, Gauge, Histogram, start_http_server

import psycopg2
from kafka import KafkaConsumer

BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "velib.station_status")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "velib_dw")
PG_USER = os.getenv("POSTGRES_USER", "velib")
PG_PWD = os.getenv("POSTGRES_PASSWORD", "velib")

# Prometheus metrics
MESSAGES_CONSUMED = Counter(
    "velib_messages_consumed_total",
    "Messages Kafka consommés"
)
DB_ROWS_INSERTED = Counter(
    "velib_db_rows_inserted_total",
    "Lignes insérées en base (RAW + FACT)"
)
CONSUMER_ERRORS = Counter(
    "velib_consumer_errors_total",
    "Erreurs consumer (Kafka/DB)"
)
LAST_SUCCESS_TS = Gauge(
    "velib_last_success_timestamp",
    "Timestamp dernier traitement OK (epoch seconds)"
)
PROCESSING_TIME = Histogram(
    "velib_processing_seconds",
    "Temps de traitement d'un message"
)


def parse_ts(s: str):
    try:
        return dtparser.isoparse(s)
    except Exception:
        return None


DDL_BOOTSTRAP = """
CREATE TABLE IF NOT EXISTS station_status_raw (
  raw_id BIGSERIAL PRIMARY KEY,
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  station_id TEXT,
  observed_at TIMESTAMPTZ,
  payload_json JSONB NOT NULL,
  source TEXT NOT NULL DEFAULT 'velib'
);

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
"""


def main():
    # Start Prometheus metrics endpoint
    metrics_port = int(os.getenv("METRICS_PORT", "8001"))
    start_http_server(metrics_port)
    print(f"[consumer] metrics on :{metrics_port}/metrics")

    # DB connection
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PWD
    )
    conn.autocommit = False

    with conn.cursor() as cur:
        cur.execute(DDL_BOOTSTRAP)
        conn.commit()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BROKER,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        group_id="velib-consumer",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        max_poll_records=1000,
    )

    print("[consumer] started")

    for msg in consumer:
        start = time.time()
        payload = msg.value
        station_id = payload.get("station_id")
        observed_at = parse_ts(payload.get("observed_at") or "") or datetime.now(timezone.utc)

        try:
            # Metric: a message was consumed
            MESSAGES_CONSUMED.inc()

            with conn.cursor() as cur:
                # RAW insert
                cur.execute(
                    """
                    INSERT INTO station_status_raw(station_id, observed_at, payload_json, source)
                    VALUES (%s, %s, %s::jsonb, %s)
                    """,
                    (
                        station_id,
                        observed_at,
                        json.dumps(payload),
                        payload.get("source", "velib"),
                    ),
                )

                # DIM upsert
                cur.execute(
                    """
                    INSERT INTO dim_station(station_id, name, lat, lon, capacity)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (station_id) DO UPDATE SET
                      name = COALESCE(EXCLUDED.name, dim_station.name),
                      lat = COALESCE(EXCLUDED.lat, dim_station.lat),
                      lon = COALESCE(EXCLUDED.lon, dim_station.lon),
                      capacity = COALESCE(EXCLUDED.capacity, dim_station.capacity)
                    """,
                    (
                        station_id,
                        payload.get("name"),
                        payload.get("lat"),
                        payload.get("lon"),
                        payload.get("capacity"),
                    ),
                )

                # FACT upsert (idempotent via PK)
                cur.execute(
                    """
                    INSERT INTO fact_station_status(
                      station_id, observed_at,
                      bikes_mechanical, bikes_ebike, docks_available, capacity_snapshot,
                      is_installed, is_renting, is_returning, station_status
                    )
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (station_id, observed_at) DO UPDATE SET
                      bikes_mechanical = EXCLUDED.bikes_mechanical,
                      bikes_ebike = EXCLUDED.bikes_ebike,
                      docks_available = EXCLUDED.docks_available,
                      capacity_snapshot = EXCLUDED.capacity_snapshot,
                      is_installed = EXCLUDED.is_installed,
                      is_renting = EXCLUDED.is_renting,
                      is_returning = EXCLUDED.is_returning,
                      station_status = EXCLUDED.station_status
                    """,
                    (
                        station_id,
                        observed_at,
                        payload.get("bikes_mechanical"),
                        payload.get("bikes_ebike"),
                        payload.get("docks_available"),
                        payload.get("capacity"),
                        payload.get("is_installed"),
                        payload.get("is_renting"),
                        payload.get("is_returning"),
                        payload.get("station_status"),
                    ),
                )

            # DB commit OK -> Kafka commit OK
            conn.commit()
            consumer.commit()

            # Metrics for successful processing
            DB_ROWS_INSERTED.inc(2)  # RAW + FACT (approx)
            LAST_SUCCESS_TS.set(time.time())

        except Exception as e:
            CONSUMER_ERRORS.inc()
            conn.rollback()
            print(f"[consumer] ERROR: {e} (station_id={station_id})")

        finally:
            PROCESSING_TIME.observe(time.time() - start)


if __name__ == "__main__":
    main()