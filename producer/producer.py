import os
import json
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

API_URL = os.getenv("VELIB_API_URL")
BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "velib.station_status")

POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT", "10"))


def to_int(x):
    try:
        return int(x)
    except Exception:
        return None


def normalize_station(rec: dict) -> dict:
    """
    Normalise un enregistrement vers un schéma stable.
    L'API opendata peut varier selon endpoint/export; on fait des 'get' tolérants.
    """
    station_id = str(rec.get("stationcode") or rec.get("station_id") or rec.get("stationcode ") or rec.get("id") or "")
    observed_at = rec.get("duedate") or rec.get("last_reported") or rec.get("observed_at")

    # Convert observed_at to ISO string
    if isinstance(observed_at, (int, float)):
        # epoch seconds
        dt = datetime.fromtimestamp(int(observed_at), tz=timezone.utc)
        observed_at_iso = dt.isoformat()
    elif isinstance(observed_at, str):
        observed_at_iso = observed_at
    else:
        observed_at_iso = datetime.now(timezone.utc).isoformat()

    bikes_mech = rec.get("mechanical") or rec.get("num_bikes_available_mechanical") or rec.get("mechanical_bikes")
    bikes_ebike = rec.get("ebike") or rec.get("num_bikes_available_ebike") or rec.get("ebikes")
    docks_avail = rec.get("numdocksavailable") or rec.get("num_docks_available") or rec.get("docks_available")
    capacity = rec.get("capacity")

    # Status flags 
    is_installed = rec.get("is_installed")
    is_renting = rec.get("is_renting")
    is_returning = rec.get("is_returning")
    station_status = rec.get("station_status") or rec.get("status") 

    # Name / geo 
    name = rec.get("name")
    lat = rec.get("lat") or rec.get("latitude")
    lon = rec.get("lon") or rec.get("longitude")

    out = {
        "station_id": station_id,
        "observed_at": observed_at_iso,
        "bikes_mechanical": to_int(bikes_mech),
        "bikes_ebike": to_int(bikes_ebike),
        "docks_available": to_int(docks_avail),
        "capacity": to_int(capacity),
        "is_installed": to_int(is_installed),
        "is_renting": to_int(is_renting),
        "is_returning": to_int(is_returning),
        "station_status": station_status,
        "name": name,
        "lat": float(lat) if lat is not None else None,
        "lon": float(lon) if lon is not None else None,
        "source": "velib-opendata",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    return out


def fetch_api() -> list[dict]:
    r = requests.get(API_URL, timeout=HTTP_TIMEOUT)
    r.raise_for_status()
    data = r.json()
    if isinstance(data, list):
        return data
    if isinstance(data, dict) and "results" in data:
        return data["results"]
    return []


def main():
    if not API_URL:
        raise RuntimeError("VELIB_API_URL manquant (voir .env)")

    producer = KafkaProducer(
        bootstrap_servers=BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=50,
    )

    while True:
        try:
            records = fetch_api()
            sent = 0
            for rec in records:
                msg = normalize_station(rec)
                if not msg["station_id"]:
                    continue
                producer.send(TOPIC, key=msg["station_id"], value=msg)
                sent += 1

            producer.flush(timeout=10)
            print(f"[producer] sent={sent} topic={TOPIC} at={datetime.now(timezone.utc).isoformat()}")
        except Exception as e:
            print(f"[producer] ERROR: {e}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()