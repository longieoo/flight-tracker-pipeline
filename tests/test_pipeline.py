"""Bộ kiểm thử tự động v4.0 cho Flight Tracker Modern Data Stack & Aviation AI."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
ML_DIR = PROJECT_ROOT / "ml"
DBT_DIR = PROJECT_ROOT / "flight_dbt"

for p in (EXTRACTOR_DIR, ML_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import aviation_intelligence  # noqa: E402
import flight_extractor  # noqa: E402
import warehouse_loader  # noqa: E402


def test_normalize_state_vector_17_and_18_columns() -> None:
    vec17 = [
        "888123",
        " HVN250  ",
        "Vietnam",
        1761213180,
        1761213185,
        105.84,
        21.02,
        4200.0,
        False,
        195.0,
        180.0,
        2.5,
        None,
        4250.0,
        "1000",
        False,
        0,
    ]
    rec17 = flight_extractor.normalize_state_vector(vec17, is_synthetic=False)
    assert rec17["icao24"] == "888123"
    assert rec17["callsign"] == "HVN250"
    assert rec17["category"] is None
    assert rec17["is_synthetic"] is False

    rec18 = flight_extractor.normalize_state_vector(vec17 + [4], is_synthetic=True)
    assert rec18["category"] == 4
    assert rec18["is_synthetic"] is True


def test_no_hardcoded_secrets_in_source() -> None:
    forbidden = (
        "7vhoJJ2HRzDNOGG5u2NsUtXH2KcshIKd",
        "longie-api-client",
        "flight-tracker-longie",
        "WZPAOQO-IL35642",
        "LONGIE_DEV",
        'print(f"AWS_SECRET_ACCESS_KEY',
    )
    roots = [
        PROJECT_ROOT / "run_pipeline.py",
        *list((PROJECT_ROOT / "extractor").glob("*.py")),
        *list((PROJECT_ROOT / "ml").glob("*.py")),
        *list((PROJECT_ROOT / "dashboard").glob("*.py")),
        *list((PROJECT_ROOT / "infra").glob("*.py")),
        *list((PROJECT_ROOT / "scripts").glob("*.py")),
    ]
    for path in roots:
        src = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in src, f"Phát hiện secret/pattern cấm {token!r} trong {path}"


def test_strict_extractor_propagates_auth_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENSKY_CLIENT_ID", "dummy-id")
    monkeypatch.setenv("OPENSKY_CLIENT_SECRET", "dummy-secret")
    monkeypatch.setenv("STRICT_EXTRACTOR", "true")

    def boom(*args, **kwargs):
        raise RuntimeError("network unreachable")

    monkeypatch.setattr(flight_extractor.requests, "post", boom)
    with pytest.raises(RuntimeError, match="Lỗi xác thực OpenSky"):
        flight_extractor.get_opensky_token(cache_path=tmp_path / "token.json")


def test_sigmet_geojson_normalization() -> None:
    sample = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {
                    "icaoId": "VVNB",
                    "firId": "VVHN",
                    "firName": "VVHN HANOI FIR",
                    "seriesId": "A1",
                    "hazard": "TS",
                    "qualifier": "EMBD",
                    "base": 0,
                    "top": 42000,
                    "validTimeFrom": "2025-10-23T09:00:00Z",
                    "validTimeTo": "2025-10-23T13:00:00Z",
                },
                "geometry": {
                    "type": "Polygon",
                    "coordinates": [[[104.5, 20.0], [107.5, 20.0], [107.5, 22.0], [104.5, 22.0], [104.5, 20.0]]],
                },
            }
        ],
    }
    parsed = flight_extractor.normalize_sigmet_geojson(sample)
    assert len(parsed) == 1
    assert parsed[0]["severity"] == "HIGH"
    assert len(parsed[0]["edges"]) == 4
    assert parsed[0]["fir_id"] == "VVHN"


def test_warehouse_loader_utc_sessionization_and_dbt_marts(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    (raw_dir / "bronze" / "states" / "dt=2025-10-23" / "hour=09").mkdir(parents=True)
    (raw_dir / "bronze" / "journeys" / "dt=2025-10-23" / "hour=09").mkdir(parents=True)
    (raw_dir / "bronze" / "weather_sigmet" / "dt=2025-10-23" / "hour=09").mkdir(parents=True)
    (raw_dir / "bronze" / "weather_metar" / "dt=2025-10-23" / "hour=09").mkdir(parents=True)
    (raw_dir / "reference-data").mkdir(parents=True)

    # 1761213000 = 2025-10-23 09:50:00 UTC; +60m later => tách thành 2 flight sessions riêng!
    snap1 = [
        {
            "icao24": "888001",
            "callsign": "HVN250",
            "origin_country": "Vietnam",
            "time_position": 1761213000,
            "last_contact": 1761213000,
            "longitude": 105.84,
            "latitude": 21.02,
            "baro_altitude": 4500.0,
            "on_ground": False,
            "velocity": 200.0,
            "true_track": 160.0,
            "vertical_rate": 0.0,
            "sensors": None,
            "geo_altitude": 4550.0,
            "squawk": "1000",
            "spi": False,
            "position_source": 0,
            "category": 4,
            "is_synthetic": False,
        },
        {
            "icao24": "76ce01",
            "callsign": "SIA916",
            "origin_country": "Singapore",
            "time_position": 1761213000,
            "last_contact": 1761213000,
            "longitude": 103.99,
            "latitude": 1.36,
            "baro_altitude": 1500.0,
            "on_ground": False,
            "velocity": 150.0,
            "true_track": 40.0,
            "vertical_rate": 3.0,
            "sensors": None,
            "geo_altitude": 1530.0,
            "squawk": "2000",
            "spi": False,
            "position_source": 0,
            "category": 5,
            "is_synthetic": False,
        },
    ]
    snap2 = [{**snap1[0], "time_position": 1761213060, "last_contact": 1761213060, "longitude": 106.05, "latitude": 20.85}]
    # Chuyến thứ 2 sau >45 phút (3600s) -> phải tách thành session S2
    snap3 = [{**snap1[0], "time_position": 1761216700, "last_contact": 1761216700, "longitude": 106.20, "latitude": 19.50}]
    snap4 = [{**snap1[0], "time_position": 1761216760, "last_contact": 1761216760, "longitude": 106.40, "latitude": 18.80}]

    for fname, payload in [
        ("states_20251023_095000.json", snap1),
        ("states_20251023_095100.json", snap2),
        ("states_20251023_105140.json", snap3),
        ("states_20251023_105240.json", snap4),
    ]:
        (raw_dir / "bronze" / "states" / "dt=2025-10-23" / "hour=09" / fname).write_text(
            json.dumps(payload), encoding="utf-8"
        )

    (raw_dir / "bronze" / "journeys" / "dt=2025-10-23" / "hour=09" / "journeys_20251023_095100.json").write_text(
        json.dumps(
            [
                {
                    "icao24": "888001",
                    "callsign": "HVN250",
                    "estDepartureAirport": "VVNB",
                    "estArrivalAirport": "VVTS",
                    "firstSeen": 1761212000,
                    "lastSeen": 1761213060,
                }
            ]
        ),
        encoding="utf-8",
    )

    sigmet_records = flight_extractor.normalize_sigmet_geojson(
        {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {
                        "icaoId": "VVNB",
                        "firId": "VVHN",
                        "firName": "VVHN HANOI FIR",
                        "seriesId": "A1",
                        "hazard": "TS",
                        "qualifier": "EMBD",
                        "base": 0,
                        "top": 42000,
                        "validTimeFrom": "2025-10-23T09:00:00Z",
                        "validTimeTo": "2025-10-23T14:00:00Z",
                    },
                    "geometry": {
                        "type": "Polygon",
                        "coordinates": [[[105.0, 18.0], [107.0, 18.0], [107.0, 21.5], [105.0, 21.5], [105.0, 18.0]]],
                    },
                }
            ],
        }
    )
    (raw_dir / "bronze" / "weather_sigmet" / "dt=2025-10-23" / "hour=09" / "sigmet_20251023_095100.json").write_text(
        json.dumps(sigmet_records), encoding="utf-8"
    )
    (raw_dir / "bronze" / "weather_metar" / "dt=2025-10-23" / "hour=09" / "metar_20251023_095100.json").write_text(
        json.dumps(
            [
                {
                    "icaoId": "VVTS",
                    "reportTime": "2025-10-23T09:30:00.000Z",
                    "temp": 31.0,
                    "dewp": 24.0,
                    "wdir": 180,
                    "wspd": 10,
                    "visib": "6+",
                    "altim": 1011.0,
                    "fltCat": "VFR",
                    "rawOb": "METAR VVTS 230930Z 18010KT 9999 FEW020 31/24 Q1011",
                }
            ]
        ),
        encoding="utf-8",
    )

    (raw_dir / "reference-data" / "countries.csv").write_text(
        '"id","code","name","continent","wikipedia_link","keywords"\n302,"VN","Vietnam","AS","",""\n303,"SG","Singapore","AS","",""\n',
        encoding="utf-8",
    )
    (raw_dir / "reference-data" / "regions.csv").write_text(
        '"id","code","local_code","name","continent","iso_country","wikipedia_link","keywords"\n1,"VN-HN","HN","Hanoi","AS","VN","",""\n',
        encoding="utf-8",
    )
    (raw_dir / "reference-data" / "airports.csv").write_text(
        '"id","ident","type","name","latitude_deg","longitude_deg","elevation_ft","continent","iso_country","iso_region","municipality","scheduled_service","icao_code","iata_code","gps_code","local_code","home_link","wikipedia_link","keywords"\n'
        '1,"VVNB","large_airport","Noi Bai International Airport",21.2212,105.807,39,"AS","VN","VN-HN","Hanoi","yes","VVNB","HAN","VVNB","","","",""\n'
        '2,"VVTS","large_airport","Tan Son Nhat International Airport",10.8188,106.652,33,"AS","VN","VN-HN","Ho Chi Minh City","yes","VVTS","SGN","VVTS","","","",""\n',
        encoding="utf-8",
    )
    (raw_dir / "reference-data" / "runways.csv").write_text(
        '"id","airport_ref","airport_ident","length_ft","width_ft","surface","lighted","closed"\n1,1,"VVNB",12467,148,"CON",1,0\n',
        encoding="utf-8",
    )
    (raw_dir / "reference-data" / "airlines.dat").write_text(
        '5309,"Vietnam Airlines",\\N,"VN","HVN","VIET NAM AIRLINES","Vietnam","Y"\n'
        '4435,"Singapore Airlines",\\N,"SQ","SIA","SINGAPORE","Singapore","Y"\n',
        encoding="utf-8",
    )
    (raw_dir / "reference-data" / "aircraft.csv").write_text(
        "icao24,registration,manufacturerIcao,manufacturerName,model,owner,operator,operatorIcao,built,categoryDescription\n"
        "888001,VN-A868,AIRBUS,Airbus,A350-900,Vietnam Airlines,Vietnam Airlines,HVN,2019,A359\n",
        encoding="utf-8",
    )

    db_path = tmp_path / "warehouse" / "test.duckdb"
    first = warehouse_loader.load_all_to_duckdb(data_dir=data_dir, duckdb_path=db_path)
    second = warehouse_loader.load_all_to_duckdb(data_dir=data_dir, duckdb_path=db_path)

    assert first["states_files_ingested"] == 4
    assert first["sigmet_files_ingested"] == 1
    assert first["metar_files_ingested"] == 1
    assert second["states_files_ingested"] == 0

    env = os.environ.copy()
    env["DBT_TARGET"] = "local"
    env["DUCKDB_PATH"] = str(db_path)
    for sub in ["run", "snapshot", "test"]:
        proc = subprocess.run(
            [sys.executable, "-m", "dbt.cli.main", sub, "--profiles-dir", ".", "--target", "local"],
            cwd=str(DBT_DIR),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"dbt {sub} failed:\n{proc.stdout}\n{proc.stderr}"

    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        # Kiểm chứng UTC timestamp chính xác (1761213000 == 2025-10-23 09:50:00 UTC)
        ts_val = con.execute(
            "SELECT MIN(observation_time) FROM TRANSFORMED.fct_flight_states WHERE icao24='888001'"
        ).fetchone()[0]
        assert ts_val == datetime(2025, 10, 23, 9, 50, 0)

        # Kiểm chứng disable demo route fallback mặc định
        routes = dict(
            con.execute("SELECT icao24, route_status FROM TRANSFORMED.flights_enriched").fetchall()
        )
        assert routes == {"888001": "verified_route", "76ce01": "unassigned"}

        # Kiểm chứng flight sessionization tách thành 2 đường bay S1 và S2
        paths = con.execute(
            "SELECT flight_session_id, point_count FROM TRANSFORMED.flight_paths ORDER BY flight_session_id"
        ).fetchall()
        assert paths == [("888001_S1", 2), ("888001_S2", 2)]

        # Kiểm chứng giao cắt live SIGMET 3D
        alerts = con.execute("SELECT icao24, weather_source FROM TRANSFORMED.fct_weather_alerts").fetchall()
        assert alerts == [("888001", "aviationweather_isigmet")]

    # Kiểm chứng ML Anomaly & ETA chạy trực tiếp trên kho vừa build (sau khi đóng read_only con)
    ml_res = aviation_intelligence.run_aviation_ml(duckdb_path=db_path, sync_snowflake=False)
    assert ml_res["airborne_scored"] == 2
    assert ml_res["eta_predicted"] == 1


def test_aviation_ml_emergency_squawk_and_eta() -> None:
    df = pd.DataFrame(
        [
            {
                "icao24": "888999",
                "callsign": "HVN999",
                "airline_name": "Vietnam Airlines",
                "aircraft_model": "A321",
                "on_ground": False,
                "altitude_feet": 32000.0,
                "velocity_kmh": 800.0,
                "vertical_rate_mps": 0.0,
                "squawk": "7700",
                "latitude": 16.0,
                "longitude": 107.0,
                "departure_icao": "VVNB",
                "arrival_icao": "VVTS",
                "arrival_lat": 10.8188,
                "arrival_lon": 106.652,
            }
        ]
    )
    anoms = aviation_intelligence.detect_flight_anomalies(df)
    assert bool(anoms.loc[0, "is_anomaly"]) is True
    assert "7700" in str(anoms.loc[0, "anomaly_reason"])
    assert anoms.loc[0, "flight_phase"] == "Cruising"

    etas = aviation_intelligence.predict_flight_eta(df, pd.DataFrame())
    assert len(etas) == 1
    assert 500.0 <= float(etas.loc[0, "remaining_distance_km"]) <= 650.0
    assert float(etas.loc[0, "remaining_minutes"]) > 30.0
    assert etas.loc[0, "model_used"] == "physics_fallback"


def test_real_trajectory_ml_training_and_zero_synthetic_data() -> None:
    ml_src = (ML_DIR / "aviation_intelligence.py").read_text(encoding="utf-8")
    assert "default_rng" not in ml_src
    assert "_train_eta_calibrator" not in ml_src

    # Dựng 6 phiên bay thật có nhiều điểm liên tiếp để kiểm tra GroupShuffleSplit & Model Comparison
    hist_rows = []
    base_ts = pd.Timestamp("2026-12-02 08:00:00")
    for s_idx in range(6):
        sess = f"icao{s_idx}_S1"
        speed = 450.0 + s_idx * 65.0
        for step in range(4):
            hist_rows.append(
                {
                    "icao24": f"icao{s_idx}",
                    "flight_session_id": sess,
                    "arrival_airport_icao": "VVTS",
                    "observation_time": base_ts + pd.Timedelta(minutes=step * 2),
                    "latitude": 15.0 + step * (speed * (2.0 / 60.0) / 111.0),
                    "longitude": 106.0,
                    "altitude_feet": 28000.0 + s_idx * 1500.0,
                    "velocity_kmh": speed,
                    "vertical_rate_mps": 0.0,
                    "on_ground": False,
                }
            )
    df_hist = pd.DataFrame(hist_rows)
    df_weather = pd.DataFrame([{"airport_icao": "VVTS", "flight_category": "VFR"}])

    train_df = aviation_intelligence.build_trajectory_training_data(df_hist, df_weather)
    assert len(train_df) == 18
    model, selected_name, metrics_df = aviation_intelligence.train_and_select_eta_model(train_df)
    assert len(metrics_df) == 3
    assert selected_name in {"physics_baseline", "ridge_regression", "gradient_boosting"}
    assert int(metrics_df["is_selected"].sum()) == 1
    assert (metrics_df["val_mae_kmh"] >= 0.0).all()
    if selected_name != "physics_baseline":
        assert model is not None


def test_save_artifact_weather_metar_sigmet_and_journeys(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("STORAGE_BACKEND", "both")
    monkeypatch.setenv("S3_BUCKET_NAME", "test-bucket")

    uploaded: list[tuple[str, str, int]] = []

    class FakeS3:
        def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:
            uploaded.append((Bucket, Key, len(Body)))

    monkeypatch.setattr(flight_extractor, "get_s3_client", lambda: FakeS3())

    saved = flight_extractor.save_artifact("bronze/states/dt=2026-12-02/hour=12/sample.json", '[{"icao24":"888111"}]')
    assert Path(saved["local"]).is_file()
    assert saved["s3"] == "s3://test-bucket/bronze/states/dt=2026-12-02/hour=12/sample.json"
    assert uploaded and uploaded[0][0] == "test-bucket"

    class FakeResp:
        def __init__(self, status_code: int, payload: Any) -> None:
            self.status_code = status_code
            self._payload = payload

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def json(self) -> Any:
            return self._payload

    def fake_get(url: str, **kwargs: Any) -> FakeResp:
        if "isigmet" in url:
            return FakeResp(
                200,
                {
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "properties": {
                                "icaoId": "VVTS",
                                "firId": "VVTS",
                                "firName": "VVTS HO CHI MINH FIR",
                                "hazard": "TS",
                                "base": 1000,
                                "top": 38000,
                                "validTimeFrom": "2026-12-02T10:00:00Z",
                                "validTimeTo": "2026-12-02T14:00:00Z",
                            },
                            "geometry": {
                                "type": "Polygon",
                                "coordinates": [[[106.0, 10.0], [107.0, 10.0], [107.0, 11.0], [106.0, 11.0], [106.0, 10.0]]],
                            },
                        }
                    ],
                },
            )
        if "metar" in url:
            return FakeResp(200, [{"icaoId": "VVNB", "fltCat": "VFR", "temp": 24.0}])
        if "adsbdb.com/v0/aircraft" in url:
            return FakeResp(200, {"response": {"aircraft": {"type": "A321", "registered_owner": "Vietnam Airlines"}}})
        if "adsbdb.com/v0/callsign" in url:
            return FakeResp(
                200,
                {
                    "response": {
                        "flightroute": {
                            "origin": {"icao_code": "VVNB"},
                            "destination": {"icao_code": "VVTS"},
                        }
                    }
                },
            )
        return FakeResp(404, {})

    monkeypatch.setattr(flight_extractor.requests, "get", fake_get)

    sigmets = flight_extractor.fetch_weather_sigmet()
    assert len(sigmets) == 1
    assert sigmets[0]["hazard"] == "TS"

    metars = flight_extractor.fetch_weather_metar("VVNB")
    assert len(metars) == 1
    assert metars[0]["icaoId"] == "VVNB"

    journeys = flight_extractor.get_flight_journeys(
        token=None,
        latest_states=[{"icao24": "888222", "callsign": "HVN222", "latitude": 21.0, "longitude": 105.8, "time_position": 1761213000}],
    )
    assert len(journeys) == 1
    assert journeys[0]["estDepartureAirport"] == "VVNB"
    assert journeys[0]["estArrivalAirport"] == "VVTS"


def test_poll_localstack_sqs_and_observability_report(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:4566")
    monkeypatch.setattr(warehouse_loader, "is_localstack_healthy", lambda: True)

    deleted: list[str] = []

    class FakeSQS:
        def __init__(self) -> None:
            self.calls = 0

        def get_queue_url(self, QueueName: str) -> dict[str, str]:
            return {"QueueUrl": f"http://localhost:4566/0000/{QueueName}"}

        def receive_message(self, **kwargs: Any) -> dict[str, Any]:
            self.calls += 1
            if self.calls == 1:
                return {
                    "Messages": [
                        {
                            "ReceiptHandle": "rh-1",
                            "Body": json.dumps({"Records": [{"s3": {"object": {"key": "bronze/states/dt%3D2026-12-02/s.json"}}}]}),
                        }
                    ]
                }
            return {}

        def delete_message(self, QueueUrl: str, ReceiptHandle: str) -> None:
            deleted.append(ReceiptHandle)

    import boto3

    monkeypatch.setattr(boto3, "client", lambda *a, **kw: FakeSQS())
    keys = warehouse_loader.poll_localstack_sqs(max_batches=3)
    assert keys == ["bronze/states/dt=2026-12-02/s.json"]
    assert deleted == ["rh-1"]

    scripts_dir = PROJECT_ROOT / "scripts"
    if str(scripts_dir) not in sys.path:
        sys.path.insert(0, str(scripts_dir))
    from generate_observability_report import generate_observability_report

    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text(
        json.dumps({"nodes": {"model.x.dim_date": {"resource_type": "model", "name": "dim_date", "config": {"contract": {"enforced": True}}}}}),
        encoding="utf-8",
    )
    (target_dir / "run_results.json").write_text(
        json.dumps({"results": [{"unique_id": "model.x.dim_date", "status": "success", "execution_time": 0.12}]}),
        encoding="utf-8",
    )
    (target_dir / "sources.json").write_text(
        json.dumps(
            {
                "results": [
                    {
                        "unique_id": "source.flight_tracker_dbt.raw_data.FLIGHTS_RAW",
                        "status": "pass",
                        "max_loaded_at": "2026-12-17T12:00:00+00:00",
                        "max_loaded_at_time_ago_in_s": 180.0,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    out_dir = tmp_path / "site"
    report_file = generate_observability_report(out_dir=out_dir, target_dir=target_dir, duckdb_path=tmp_path / "missing.duckdb")
    html_text = report_file.read_text(encoding="utf-8")
    assert "Flight Tracker - Data Observability Report" in html_text
    assert "dim_date" in html_text
    assert "Source Freshness (sources.json)" in html_text
    assert "raw_data.FLIGHTS_RAW" in html_text


def test_load_env_file_parse_bbox_and_synthetic_parquet(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("# comment\nFOO_TEST_VAR=\"hello_world\"\nBAR_TEST_VAR='123'\n", encoding="utf-8")
    monkeypatch.delenv("FOO_TEST_VAR", raising=False)
    monkeypatch.delenv("BAR_TEST_VAR", raising=False)
    flight_extractor.load_env_file(env_file)
    assert os.environ["FOO_TEST_VAR"] == "hello_world"
    assert os.environ["BAR_TEST_VAR"] == "123"

    assert flight_extractor.parse_bbox("") == {}
    assert flight_extractor.parse_bbox("0, 95, 30, 130") == {"lamin": 0.0, "lomin": 95.0, "lamax": 30.0, "lomax": 130.0}
    with pytest.raises(ValueError):
        flight_extractor.parse_bbox("0,95,30")

    synth = flight_extractor._build_synthetic_states()
    assert len(synth) == 8
    assert all(r["is_synthetic"] is True for r in synth)
    synth[0]["sensors"] = [101, 102]
    pq_bytes = flight_extractor._states_to_parquet_bytes(synth)
    assert len(pq_bytes) > 100


def test_opensky_token_and_fetch_states_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("STRICT_EXTRACTOR", "false")
    monkeypatch.delenv("OPENSKY_CLIENT_ID", raising=False)
    monkeypatch.delenv("OPENSKY_CLIENT_SECRET", raising=False)
    assert flight_extractor.get_opensky_token(tmp_path / "cache" / "tok.json") is None

    monkeypatch.setenv("OPENSKY_CLIENT_ID", "cid")
    monkeypatch.setenv("OPENSKY_CLIENT_SECRET", "csec")
    cache_file = tmp_path / "cache" / "tok.json"

    class FakeResp:
        def __init__(self, status_code: int, payload: Any) -> None:
            self.status_code = status_code
            self._payload = payload

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise flight_extractor.RequestException(f"HTTP {self.status_code}")

        def json(self) -> Any:
            return self._payload

    monkeypatch.setattr(
        flight_extractor.requests,
        "post",
        lambda *a, **kw: FakeResp(200, {"access_token": "tok-abc", "expires_in": 600}),
    )
    tok1 = flight_extractor.get_opensky_token(cache_file)
    assert tok1 == "tok-abc"
    assert cache_file.is_file()
    # Hit cache on second call
    monkeypatch.setattr(flight_extractor.requests, "post", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("no POST")))
    assert flight_extractor.get_opensky_token(cache_file) == "tok-abc"

    # Corrupt cache + auth error falls back to anonymous when non-strict
    cache_file.write_text("{bad-json", encoding="utf-8")
    monkeypatch.setattr(
        flight_extractor.requests,
        "post",
        lambda *a, **kw: (_ for _ in ()).throw(flight_extractor.RequestException("auth down")),
    )
    assert flight_extractor.get_opensky_token(cache_file) is None

    # 401 retry succeeds anonymously
    calls = {"n": 0}
    sample_vec = ["888001", "HVN250 ", "Vietnam", 1761213000, 1761213005, 105.84, 21.02, 4200.0, False, 195.0, 180.0, 2.0, None, 4250.0, "1000", False, 0, 4]

    def fake_get_states(*a: Any, **kw: Any) -> FakeResp:
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResp(401, {})
        return FakeResp(200, {"states": [sample_vec]})

    monkeypatch.setattr(flight_extractor.requests, "get", fake_get_states)
    res = flight_extractor.fetch_states_and_upload(token="expired-tok", cache_path=cache_file)
    assert calls["n"] == 2
    assert len(res) == 1
    assert res[0]["icao24"] == "888001"
    assert res[0]["is_synthetic"] is False

    # Network failure falls back to synthetic when ALLOW_SYNTHETIC_FALLBACK=true
    monkeypatch.setenv("ALLOW_SYNTHETIC_FALLBACK", "true")
    monkeypatch.setattr(
        flight_extractor.requests,
        "get",
        lambda *a, **kw: (_ for _ in ()).throw(flight_extractor.RequestException("offline")),
    )
    fallback_res = flight_extractor.fetch_states_and_upload(token=None, cache_path=cache_file)
    assert len(fallback_res) == 8
    assert fallback_res[0]["is_synthetic"] is True


def test_fetch_reference_datasets_and_journeys_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("STORAGE_BACKEND", "local")
    monkeypatch.setenv("STRICT_EXTRACTOR", "false")

    class FakeBytesResp:
        def __init__(self, status_code: int, content: bytes = b"", payload: Any = None) -> None:
            self.status_code = status_code
            self.content = content
            self._payload = payload

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def json(self) -> Any:
            return self._payload

    def fake_get(url: str, **kwargs: Any) -> FakeBytesResp:
        if "flights/all" in url:
            return FakeBytesResp(200, payload=[{"icao24": "888001", "callsign": "HVN250", "estDepartureAirport": "VVNB", "estArrivalAirport": "VVTS"}])
        if "adsbdb.com" in url:
            return FakeBytesResp(404, payload={})
        return FakeBytesResp(200, content=b"id,name\n" + b"x" * 120)

    monkeypatch.setattr(flight_extractor.requests, "get", fake_get)
    saved = flight_extractor.fetch_reference_datasets(force=True)
    assert len(saved) == len(flight_extractor.REFERENCE_URLS)
    # Reuses cached files on second call
    saved2 = flight_extractor.fetch_reference_datasets(force=False)
    assert len(saved2) == len(flight_extractor.REFERENCE_URLS)

    # Save a states file so _load_latest_states finds it cleanly
    flight_extractor.save_artifact(
        "bronze/states/dt=2026-12-02/hour=13/states_20261202_130000_000.json",
        json.dumps([{"icao24": "888001", "callsign": "HVN250", "latitude": 21.0, "longitude": 105.8, "time_position": 1761213000}]),
    )
    loaded_states = flight_extractor._load_latest_states()
    assert len(loaded_states) == 1

    journeys = flight_extractor.get_flight_journeys(token="tok-123", latest_states=loaded_states)
    assert len(journeys) == 1
    assert journeys[0]["estArrivalAirport"] == "VVTS"


def test_observability_stage_metrics_and_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import observability

    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    with observability.track_stage("unit_ok_stage", flight_extractor.logger) as ctx:
        ctx["rows"] = 5

    with pytest.raises(RuntimeError, match="boom"):
        with observability.track_stage("unit_err_stage", flight_extractor.logger):
            raise RuntimeError("boom")

    metrics_lines = observability.get_metrics_file().read_text(encoding="utf-8").splitlines()
    assert any('"status": "success"' in line and "unit_ok_stage" in line for line in metrics_lines)
    assert any('"status": "error"' in line and "unit_err_stage" in line for line in metrics_lines)


def test_ml_snowflake_history_and_writer_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    hist_rows = []
    base_ts = datetime(2026, 12, 2, 8, 0, 0)
    for s_idx in range(6):
        sess = f"sficao{s_idx}_S1"
        for step in range(4):
            hist_rows.append(
                (
                    f"sficao{s_idx}",
                    sess,
                    "VVTS",
                    pd.Timestamp(base_ts) + pd.Timedelta(minutes=step * 2),
                    14.0 + step * 0.12,
                    106.0,
                    30000.0,
                    750.0,
                    0.0,
                    False,
                )
            )

    class FakeCursor:
        def __init__(self) -> None:
            self.description = [
                ("ICAO24",),
                ("FLIGHT_SESSION_ID",),
                ("ARRIVAL_AIRPORT_ICAO",),
                ("OBSERVATION_TIME",),
                ("LATITUDE",),
                ("LONGITUDE",),
                ("ALTITUDE_FEET",),
                ("VELOCITY_KMH",),
                ("VERTICAL_RATE_MPS",),
                ("ON_GROUND",),
            ]
            self.executed: list[str] = []
            self.batches: list[int] = []

        def execute(self, sql: str) -> None:
            self.executed.append(sql)

        def executemany(self, sql: str, rows: list[Any]) -> None:
            self.executed.append(sql)
            self.batches.append(len(rows))

        def fetchall(self) -> list[tuple[Any, ...]]:
            return hist_rows

    class FakeConn:
        def __init__(self) -> None:
            self.cur = FakeCursor()
            self.closed = False

        def cursor(self) -> FakeCursor:
            return self.cur

        def close(self) -> None:
            self.closed = True

    fake_conns: list[FakeConn] = []

    def fake_get_sf() -> FakeConn:
        c = FakeConn()
        fake_conns.append(c)
        return c

    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setattr(aviation_intelligence, "get_snowflake_connection", fake_get_sf)

    # Minimal DuckDB with required tables so run_aviation_ml runs full sync_snowflake path
    db_path = tmp_path / "ml_sf.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS TRANSFORMED")
        con.execute(
            """
            CREATE TABLE TRANSFORMED.flights_enriched AS
            SELECT
                'sficao0' AS icao24, 'HVN100' AS callsign, 'Vietnam Airlines' AS airline_name,
                'A321' AS aircraft_model, false AS on_ground, 30000.0 AS altitude_feet,
                750.0 AS velocity_kmh, 0.0 AS vertical_rate_mps, '1000' AS squawk,
                16.0 AS latitude, 107.0 AS longitude, 'VVNB' AS departure_icao,
                'VVTS' AS arrival_icao, 10.8188 AS arrival_lat, 106.652 AS arrival_lon
            """
        )
        con.execute(
            """
            CREATE TABLE TRANSFORMED.fct_flight_states AS
            SELECT
                'sficao0' AS icao24, 'sficao0_S1' AS flight_session_id, 'VVTS' AS arrival_airport_icao,
                TIMESTAMP '2026-12-02 08:00:00' AS observation_time, 14.0 AS latitude,
                106.0 AS longitude, 30000.0 AS altitude_feet, 750.0 AS velocity_kmh,
                0.0 AS vertical_rate_mps, false AS on_ground
            """
        )
        con.execute("CREATE TABLE TRANSFORMED.mart_airport_weather AS SELECT 'VVTS' AS airport_icao, 'VFR' AS flight_category")

    result = aviation_intelligence.run_aviation_ml(duckdb_path=db_path, sync_snowflake=True)
    assert result["airborne_scored"] == 1
    assert result["eta_predicted"] == 1
    assert len(fake_conns) == 2
    assert all(c.closed for c in fake_conns)
    assert sum(fake_conns[1].cur.batches) >= 5  # anomalies + eta + 3 model metrics

    with duckdb.connect(str(db_path), read_only=True) as con:
        sources = {r[0] for r in con.execute("SELECT DISTINCT data_source FROM TRANSFORMED.ML_MODEL_METRICS").fetchall()}
        assert sources == {"SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES"}


def test_warehouse_loader_snowflake_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import types

    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    priv = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem_bytes = priv.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    monkeypatch.setenv("DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT", "TEST-ACC")
    monkeypatch.setenv("DBT_ENV_SECRET_SNOWFLAKE_USER", "TEST_USER")
    monkeypatch.setenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY", pem_bytes.decode("utf-8").replace("\n", "\\n"))
    monkeypatch.delenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PATH", raising=False)

    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    (raw_dir / "bronze" / "states" / "dt=2026-12-02" / "hour=13").mkdir(parents=True)
    (raw_dir / "bronze" / "states" / "dt=2026-12-02" / "hour=13" / "states_20261202_130000_000.json").write_text(
        json.dumps([{"icao24": "888001"}]), encoding="utf-8"
    )
    (raw_dir / "reference-data").mkdir(parents=True)
    (raw_dir / "reference-data" / "countries.csv").write_text("id,code\n1,VN\n", encoding="utf-8")

    executed_sql: list[str] = []

    class FakeSfCur:
        def __init__(self) -> None:
            self._last_sql = ""

        def execute(self, sql: str, params: Any = None) -> None:
            self._last_sql = sql
            executed_sql.append(sql.strip())

        def fetchall(self) -> list[tuple[Any, ...]]:
            return []

        def fetchone(self) -> tuple[Any, ...]:
            return (1,)

    class FakeSfConn:
        def __init__(self) -> None:
            self.closed = False

        def cursor(self) -> FakeSfCur:
            return FakeSfCur()

        def close(self) -> None:
            self.closed = True

    fake_conn = FakeSfConn()
    connect_calls: list[dict[str, Any]] = []
    fake_sf_pkg = types.SimpleNamespace(
        connector=types.SimpleNamespace(connect=lambda **kw: (connect_calls.append(kw) or fake_conn))
    )
    monkeypatch.setitem(sys.modules, "snowflake", fake_sf_pkg)
    monkeypatch.setitem(sys.modules, "snowflake.connector", fake_sf_pkg.connector)

    summary = warehouse_loader.sync_to_snowflake(data_dir=data_dir)
    assert connect_calls and connect_calls[0]["account"] == "TEST-ACC"
    assert summary["json_files_ingested"]["FLIGHTS_RAW"] == 1
    assert summary["reference_tables_updated"] == ["COUNTRIES_RAW"]
    assert any("COPY INTO FLIGHT_TRACKER_DB.RAW.FLIGHTS_RAW" in s for s in executed_sql)
    assert fake_conn.closed is True


def test_dashboard_helpers_and_streamlit_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    dash_dir = PROJECT_ROOT / "dashboard"
    if str(dash_dir) not in sys.path:
        sys.path.insert(0, str(dash_dir))
    import app as dash_app

    monkeypatch.delenv("TEST_CLOUD_SECRET_KEY", raising=False)
    monkeypatch.setattr(dash_app.st, "secrets", {"TEST_CLOUD_SECRET_KEY": "  secret_val  "})
    dash_app._hydrate_env_from_streamlit_secrets()
    assert os.environ["TEST_CLOUD_SECRET_KEY"] == "secret_val"

    monkeypatch.setenv("DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT", "LOGRBIS-FF02421")
    monkeypatch.setenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY", "pem")
    assert dash_app._has_snowflake_config() is True

    assert dash_app._severity_rgba("CRITICAL") == [220, 38, 38, 105]
    assert dash_app._metar_rgba("IFR") == [249, 115, 22, 230]
    row = pd.Series({"icao24": "888001", "on_ground": False, "altitude_feet": 34000.0})
    assert dash_app._flight_rgba(row, set(), {"888001"}) == [217, 70, 239, 250]
    assert dash_app._flight_rgba(row, {"888001"}, set()) == [239, 68, 68, 245]
    assert dash_app._flight_rgba(row, set(), set()) == [56, 189, 248, 220]

    local_db = PROJECT_ROOT / "requirements.txt"
    monkeypatch.delenv("ENABLE_UI_PIPELINE_TRIGGER", raising=False)
    monkeypatch.delenv("STREAMLIT_SHARING_MODE", raising=False)
    assert dash_app._allow_ui_pipeline_trigger(local_db) is True
    assert dash_app._allow_ui_pipeline_trigger(PROJECT_ROOT / "__missing_db__.duckdb") is False
    monkeypatch.setenv("STREAMLIT_SHARING_MODE", "1")
    assert dash_app._allow_ui_pipeline_trigger(local_db) is False
    monkeypatch.setenv("ENABLE_UI_PIPELINE_TRIGGER", "true")
    assert dash_app._allow_ui_pipeline_trigger(local_db) is True


def test_prune_old_data_duckdb_and_snowflake_mocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "retention.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.execute("SET TimeZone = 'UTC'")
        con.execute("CREATE SCHEMA RAW")
        con.execute("CREATE SCHEMA TRANSFORMED")
        con.execute("CREATE TABLE RAW.FLIGHTS_RAW (RAW_DATA VARCHAR, LOAD_TIMESTAMP TIMESTAMP)")
        con.execute("CREATE TABLE TRANSFORMED.fct_flight_states (icao24 VARCHAR, observation_time TIMESTAMP)")
        con.execute(
            """
            INSERT INTO RAW.FLIGHTS_RAW VALUES
            ('[]', (NOW() AT TIME ZONE 'UTC') - INTERVAL '45 days'),
            ('[]', (NOW() AT TIME ZONE 'UTC') - INTERVAL '1 day')
            """
        )
        con.execute(
            """
            INSERT INTO TRANSFORMED.fct_flight_states VALUES
            ('old001', (NOW() AT TIME ZONE 'UTC') - INTERVAL '40 days'),
            ('new001', (NOW() AT TIME ZONE 'UTC') - INTERVAL '2 hours')
            """
        )

    assert warehouse_loader.prune_old_data(retention_days=0, duckdb_path=db_path) == {}

    deleted_sqls: list[str] = []

    class FakeRetCur:
        rowcount = 3

        def execute(self, sql: str) -> None:
            deleted_sqls.append(sql)

    class FakeRetConn:
        closed = False

        def cursor(self) -> FakeRetCur:
            return FakeRetCur()

        def close(self) -> None:
            self.closed = True

    fake_sf = FakeRetConn()
    monkeypatch.setattr(warehouse_loader, "get_snowflake_connection", lambda: fake_sf)

    res = warehouse_loader.prune_old_data(retention_days=30, duckdb_path=db_path, sync_snowflake=True)
    assert res["duckdb.RAW.FLIGHTS_RAW"] == 1
    assert res["duckdb.TRANSFORMED.fct_flight_states"] == 1
    assert res["snowflake.RAW.FLIGHTS_RAW"] == 3
    assert any("DATEADD('day', -30, CURRENT_TIMESTAMP())" in s for s in deleted_sqls)
    assert fake_sf.closed is True

    with duckdb.connect(str(db_path), read_only=True) as con:
        assert con.execute("SELECT COUNT(*) FROM RAW.FLIGHTS_RAW").fetchone()[0] == 1
        assert con.execute("SELECT icao24 FROM TRANSFORMED.fct_flight_states").fetchall() == [("new001",)]
