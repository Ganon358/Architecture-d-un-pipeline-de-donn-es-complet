import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2


PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "velib_dw")
PG_USER = os.getenv("POSTGRES_USER", "velib")
PG_PWD = os.getenv("POSTGRES_PASSWORD", "velib")


def compute_hourly_kpis(**context):
    """
    KPI:
      - avg_availability_rate = avg( (bikes_mech + bikes_ebike) / capacity_snapshot )
      - saturation_ratio = avg( docks_available==0 )
      - empty_ratio = avg( (bikes_mech + bikes_ebike)==0 )
      - avg_ebike_share = avg( bikes_ebike / (bikes_mech+bikes_ebike) ) when total>0
    """
    now = datetime.now(timezone.utc)
    hour_end = now.replace(minute=0, second=0, microsecond=0)
    hour_start = hour_end - timedelta(hours=1)

    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB, user=PG_USER, password=PG_PWD
    )
    conn.autocommit = False

    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS kpi_station_hourly (
              station_id TEXT NOT NULL REFERENCES dim_station(station_id),
              hour_start TIMESTAMPTZ NOT NULL,
              avg_availability_rate DOUBLE PRECISION,
              saturation_ratio DOUBLE PRECISION,
              empty_ratio DOUBLE PRECISION,
              avg_ebike_share DOUBLE PRECISION,
              PRIMARY KEY (station_id, hour_start)
            );
            """
        )

        cur.execute(
            """
            INSERT INTO kpi_station_hourly(
              station_id, hour_start,
              avg_availability_rate, saturation_ratio, empty_ratio, avg_ebike_share
            )
            SELECT
              station_id,
              %s::timestamptz AS hour_start,
              AVG(
                CASE
                  WHEN capacity_snapshot IS NOT NULL AND capacity_snapshot > 0
                  THEN ((COALESCE(bikes_mechanical,0)+COALESCE(bikes_ebike,0))::double precision / capacity_snapshot)
                  ELSE NULL
                END
              ) AS avg_availability_rate,
              AVG(CASE WHEN docks_available = 0 THEN 1.0 ELSE 0.0 END) AS saturation_ratio,
              AVG(CASE WHEN (COALESCE(bikes_mechanical,0)+COALESCE(bikes_ebike,0)) = 0 THEN 1.0 ELSE 0.0 END) AS empty_ratio,
              AVG(
                CASE
                  WHEN (COALESCE(bikes_mechanical,0)+COALESCE(bikes_ebike,0)) > 0
                  THEN (COALESCE(bikes_ebike,0)::double precision /
                        (COALESCE(bikes_mechanical,0)+COALESCE(bikes_ebike,0))::double precision)
                  ELSE NULL
                END
              ) AS avg_ebike_share
            FROM fact_station_status
            WHERE observed_at >= %s AND observed_at < %s
            GROUP BY station_id
            ON CONFLICT (station_id, hour_start) DO UPDATE SET
              avg_availability_rate = EXCLUDED.avg_availability_rate,
              saturation_ratio = EXCLUDED.saturation_ratio,
              empty_ratio = EXCLUDED.empty_ratio,
              avg_ebike_share = EXCLUDED.avg_ebike_share
            """,
            (hour_start, hour_start, hour_end),
        )

    conn.commit()
    conn.close()


default_args = {
    "owner": "tp-final",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="velib_kpi_hourly",
    default_args=default_args,
    start_date=datetime(2026, 2, 1),
    schedule="0 * * * *", 
    catchup=False,
    tags=["velib", "kpi"],
) as dag:
    compute = PythonOperator(
        task_id="compute_hourly_kpis",
        python_callable=compute_hourly_kpis,
        provide_context=True,
    )