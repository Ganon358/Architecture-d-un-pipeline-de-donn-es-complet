from producer.producer import normalize_station

def test_normalize_station_has_station_id():
    rec = {"stationcode": "123", "duedate": "2026-02-26T10:00:00Z", "capacity": 10}
    out = normalize_station(rec)
    assert out["station_id"] == "123"
    assert "observed_at" in out