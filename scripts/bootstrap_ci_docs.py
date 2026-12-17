"""Khởi tạo catalog đầy đủ cho GitHub Pages (dbt Docs + Data Observability) mà không cần DuckDB sẵn có."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
DBT_DIR = PROJECT_ROOT / "flight_dbt"

for p in (EXTRACTOR_DIR, SCRIPTS_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import flight_extractor  # noqa: E402
import warehouse_loader  # noqa: E402
from generate_observability_report import generate_observability_report  # noqa: E402


def _seed_sample_lake(data_dir: Path) -> None:
    raw_dir = data_dir / "raw"
    (raw_dir / "bronze" / "states" / "dt=2025-10-23" / "hour=09").mkdir(parents=True, exist_ok=True)
    (raw_dir / "bronze" / "journeys" / "dt=2025-10-23" / "hour=09").mkdir(parents=True, exist_ok=True)
    (raw_dir / "bronze" / "weather_sigmet" / "dt=2025-10-23" / "hour=09").mkdir(parents=True, exist_ok=True)
    (raw_dir / "bronze" / "weather_metar" / "dt=2025-10-23" / "hour=09").mkdir(parents=True, exist_ok=True)
    (raw_dir / "reference-data").mkdir(parents=True, exist_ok=True)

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
    (raw_dir / "bronze" / "states" / "dt=2025-10-23" / "hour=09" / "states_ci_1.json").write_text(
        json.dumps(snap1), encoding="utf-8"
    )
    (raw_dir / "bronze" / "states" / "dt=2025-10-23" / "hour=09" / "states_ci_2.json").write_text(
        json.dumps(snap2), encoding="utf-8"
    )
    (raw_dir / "bronze" / "journeys" / "dt=2025-10-23" / "hour=09" / "journeys_ci.json").write_text(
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
    (raw_dir / "bronze" / "weather_sigmet" / "dt=2025-10-23" / "hour=09" / "sigmet_ci.json").write_text(
        json.dumps(sigmet_records), encoding="utf-8"
    )
    (raw_dir / "bronze" / "weather_metar" / "dt=2025-10-23" / "hour=09" / "metar_ci.json").write_text(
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


def _run_dbt(args: list[str], env: dict[str, str]) -> None:
    rc = subprocess.run(
        [sys.executable, "-m", "dbt.cli.main", *args, "--profiles-dir", ".", "--target", "local"],
        cwd=str(DBT_DIR),
        env=env,
        check=False,
    ).returncode
    if rc != 0:
        raise RuntimeError(f"dbt {' '.join(args)} thất bại (exit={rc})")


def main() -> None:
    parser = argparse.ArgumentParser(description="Build dbt Docs (với catalog.json đầy đủ) + Observability HTML cho GitHub Pages.")
    parser.add_argument("--out-dir", type=Path, default=PROJECT_ROOT / "_site")
    args = parser.parse_args()

    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="ci_docs_") as tmp:
        tmp_path = Path(tmp)
        data_dir = tmp_path / "data"
        db_path = tmp_path / "warehouse" / "ci_docs.duckdb"
        _seed_sample_lake(data_dir)
        warehouse_loader.load_all_to_duckdb(data_dir=data_dir, duckdb_path=db_path)

        env = os.environ.copy()
        env["DBT_TARGET"] = "local"
        env["DUCKDB_PATH"] = str(db_path)
        env["DATA_DIR"] = str(data_dir)

        _run_dbt(["run"], env)
        _run_dbt(["snapshot"], env)
        _run_dbt(["test"], env)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "dbt.cli.main",
                "source",
                "freshness",
                "--profiles-dir",
                ".",
                "--target",
                "local",
            ],
            cwd=str(DBT_DIR),
            env=env,
            check=False,
        )
        _run_dbt(["docs", "generate"], env)

        dbt_target = DBT_DIR / "target"
        for fname in ("index.html", "manifest.json", "catalog.json"):
            src = dbt_target / fname
            if src.exists():
                shutil.copy2(src, out_dir / fname)

        generate_observability_report(out_dir=out_dir, target_dir=dbt_target, duckdb_path=db_path)
        print(f"Đã đóng gói GitHub Pages đầy đủ tại: {out_dir}")


if __name__ == "__main__":
    main()
