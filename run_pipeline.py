"""CLI Orchestrator v3.0: LocalStack Lakehouse -> DuckDB + Real Cloud Snowflake -> dbt + Aviation ML."""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
INFRA_DIR = PROJECT_ROOT / "infra"
ML_DIR = PROJECT_ROOT / "ml"
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
DBT_DIR = PROJECT_ROOT / "flight_dbt"

for p in (EXTRACTOR_DIR, INFRA_DIR, ML_DIR, SCRIPTS_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from aviation_intelligence import run_aviation_ml  # noqa: E402
from flight_extractor import (  # noqa: E402
    fetch_reference_datasets,
    fetch_states_and_upload,
    fetch_weather_metar,
    fetch_weather_sigmet,
    get_flight_journeys,
    get_opensky_token,
    get_storage_backend,
    is_localstack_healthy,
    load_env_file,
)
from generate_observability_report import generate_observability_report  # noqa: E402
from observability import track_stage  # noqa: E402
from warehouse_loader import (  # noqa: E402
    get_duckdb_path,
    get_snowflake_connection,
    load_all_to_duckdb,
    prune_old_data,
    sync_to_snowflake,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("run_pipeline")


def _run_dbt(args_list: list[str], target: str, db_path: Path) -> None:
    env = os.environ.copy()
    env["DBT_TARGET"] = target
    env["DUCKDB_PATH"] = str(db_path)
    cmd = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        *args_list,
        "--profiles-dir",
        ".",
        "--target",
        target,
    ]
    logger.info("Đang chạy: dbt %s (target=%s)...", " ".join(args_list), target)
    proc = subprocess.run(cmd, cwd=str(DBT_DIR), env=env, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"dbt {' '.join(args_list)} (target={target}) thất bại với mã lỗi {proc.returncode}")


def _run_dbt_nonfatal(args_list: list[str], target: str, db_path: Path) -> int:
    env = os.environ.copy()
    env["DBT_TARGET"] = target
    env["DUCKDB_PATH"] = str(db_path)
    cmd = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        *args_list,
        "--profiles-dir",
        ".",
        "--target",
        target,
    ]
    logger.info("Đang chạy: dbt %s (target=%s)...", " ".join(args_list), target)
    proc = subprocess.run(cmd, cwd=str(DBT_DIR), env=env, check=False)
    if proc.returncode != 0:
        logger.warning("dbt %s (target=%s) kết thúc với cảnh báo/lỗi (exit=%d).", " ".join(args_list), target, proc.returncode)
    return proc.returncode


def _print_summary(db_path: Path, synced_snowflake: bool) -> None:
    with duckdb.connect(str(db_path), read_only=True) as con:
        con.execute("SET TimeZone = 'UTC'")
        queries = {
            "RAW.FLIGHTS_RAW (batches)": "SELECT COUNT(*) FROM RAW.FLIGHTS_RAW",
            "RAW.WEATHER_SIGMET_RAW (batches)": "SELECT COUNT(*) FROM RAW.WEATHER_SIGMET_RAW",
            "RAW.WEATHER_METAR_RAW (batches)": "SELECT COUNT(*) FROM RAW.WEATHER_METAR_RAW",
            "TRANSFORMED.flights_enriched": "SELECT COUNT(*) FROM TRANSFORMED.flights_enriched",
            "TRANSFORMED.flights_enriched (chặng thật)": "SELECT COUNT(*) FROM TRANSFORMED.flights_enriched WHERE route_status = 'verified_route'",
            "TRANSFORMED.flight_paths (theo session)": "SELECT COUNT(*) FROM TRANSFORMED.flight_paths",
            "TRANSFORMED.fct_flight_states (incremental)": "SELECT COUNT(*) FROM TRANSFORMED.fct_flight_states",
            "TRANSFORMED.fct_weather_alerts (3D SIGMET)": "SELECT COUNT(*) FROM TRANSFORMED.fct_weather_alerts",
            "TRANSFORMED.mart_airport_weather (METAR)": "SELECT COUNT(*) FROM TRANSFORMED.mart_airport_weather",
            "TRANSFORMED.mart_airspace_hexgrid": "SELECT COUNT(*) FROM TRANSFORMED.mart_airspace_hexgrid",
            "TRANSFORMED.ML_FLIGHT_ANOMALIES (flagged)": "SELECT COUNT(*) FROM TRANSFORMED.ML_FLIGHT_ANOMALIES WHERE is_anomaly",
            "TRANSFORMED.ML_FLIGHT_ETA (predicted)": "SELECT COUNT(*) FROM TRANSFORMED.ML_FLIGHT_ETA",
            "SNAPSHOTS.snap_aircraft (SCD2)": "SELECT COUNT(*) FROM SNAPSHOTS.snap_aircraft",
        }
        print("\n=== TỔNG KẾT LOCAL DUCKDB WAREHOUSE ===")
        for label, sql in queries.items():
            try:
                cnt = con.execute(sql).fetchone()[0]
                print(f"  - {label:<48}: {cnt:>8,}")
            except Exception:
                print(f"  - {label:<48}:      N/A")
        print("===========================================")

    if synced_snowflake:
        con = get_snowflake_connection()
        try:
            cur = con.cursor()
            print("\n=== TỔNG KẾT REAL CLOUD SNOWFLAKE (LOGRBIS-FF02421) ===")
            sf_tables = [
                ("RAW.FLIGHTS_RAW", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.RAW.FLIGHTS_RAW"),
                ("TRANSFORMED.FLIGHTS_ENRICHED", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.FLIGHTS_ENRICHED"),
                ("TRANSFORMED.FLIGHT_PATHS (GEOGRAPHY)", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.FLIGHT_PATHS"),
                ("TRANSFORMED.FCT_FLIGHT_STATES", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.FCT_FLIGHT_STATES"),
                ("TRANSFORMED.FCT_WEATHER_ALERTS (ST_INTERSECTS)", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.FCT_WEATHER_ALERTS"),
                ("TRANSFORMED.MART_AIRSPACE_HEXGRID (Uber H3)", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.MART_AIRSPACE_HEXGRID"),
                ("TRANSFORMED.ML_FLIGHT_ANOMALIES", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ANOMALIES"),
                ("TRANSFORMED.ML_FLIGHT_ETA", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ETA"),
                ("SNAPSHOTS.SNAP_AIRCRAFT", "SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.SNAPSHOTS.SNAP_AIRCRAFT"),
            ]
            for label, sql in sf_tables:
                cur.execute(sql)
                cnt = cur.fetchone()[0]
                print(f"  - {label:<48}: {cnt:>8,}")
            print("=====================================================\n")
        finally:
            con.close()


def run_pipeline(
    snapshots: int = 1,
    snapshot_delay: int = 12,
    skip_extract: bool = False,
    skip_dbt_test: bool = False,
    force_reference: bool = False,
    sync_snowflake: bool | None = None,
    skip_ml: bool = False,
    skip_docs: bool = False,
) -> None:
    load_env_file()
    os.environ.setdefault("STORAGE_BACKEND", "local")
    db_path = get_duckdb_path()

    do_sf = (
        sync_snowflake
        if sync_snowflake is not None
        else os.getenv("ENABLE_SNOWFLAKE_SYNC", "").lower() in {"1", "true", "yes"}
    )

    with track_stage("full_pipeline", logger) as root_metrics:
        if get_storage_backend() == "localstack" and is_localstack_healthy():
            from provision_localstack import provision_all

            logger.info("=== BƯỚC 0: Đảm bảo hạ tầng LocalStack S3 + SQS + Secrets Manager ===")
            provision_all()

        if not skip_extract:
            logger.info("=== BƯỚC 1: Tải dữ liệu tham chiếu (OurAirports & OpenFlights) ===")
            fetch_reference_datasets(force=force_reference)

            token = get_opensky_token()
            latest_states = []
            logger.info("=== BƯỚC 2: Thu thập dữ liệu vị trí live (%d snapshot) ===", snapshots)
            for idx in range(snapshots):
                latest_states = fetch_states_and_upload(token=token)
                if idx < snapshots - 1:
                    logger.info("Đợi %ds trước snapshot tiếp theo để dựng đường bay...", snapshot_delay)
                    time.sleep(snapshot_delay)

            logger.info("=== BƯỚC 3: Thu thập thời tiết hàng không live (ISIGMET & METAR) & hành trình ADSBdb ===")
            fetch_weather_sigmet()
            fetch_weather_metar()
            get_flight_journeys(token=token, latest_states=latest_states)

        logger.info("=== BƯỚC 4: Nạp tăng trưởng vào Local DuckDB (UTC) ===")
        load_all_to_duckdb(duckdb_path=db_path)

        if do_sf:
            logger.info("=== BƯỚC 4B: Đồng bộ tăng trưởng lên Real Cloud Snowflake ===")
            sync_to_snowflake()

        logger.info("=== BƯỚC 5: Chạy dbt run, snapshot, test & source freshness trên Local DuckDB ===")
        _run_dbt(["run"], "local", db_path)
        _run_dbt(["snapshot"], "local", db_path)
        if not skip_dbt_test:
            _run_dbt(["test"], "local", db_path)
        _run_dbt_nonfatal(["source", "freshness"], "local", db_path)

        if do_sf:
            sf_target = (
                "dev_inline"
                if os.getenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY", "").strip()
                and not os.getenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PATH", "").strip()
                else "dev"
            )
            logger.info("=== BƯỚC 5B: Chạy dbt run, snapshot, test & freshness trên Real Cloud Snowflake (target=%s) ===", sf_target)
            _run_dbt(["run"], sf_target, db_path)
            _run_dbt(["snapshot"], sf_target, db_path)
            if not skip_dbt_test:
                _run_dbt(["test"], sf_target, db_path)
            _run_dbt_nonfatal(["source", "freshness"], sf_target, db_path)

        prune_old_data(duckdb_path=db_path, sync_snowflake=do_sf)

        if not skip_ml:
            logger.info("=== BƯỚC 6: Chạy động cơ Aviation AI/ML (IsolationForest & ETA) ===")
            run_aviation_ml(duckdb_path=db_path, sync_snowflake=do_sf)

        if not skip_docs:
            logger.info("=== BƯỚC 7: Tạo tài liệu dbt docs (lineage & catalog) & Data Observability HTML ===")
            _run_dbt(["docs", "generate"], "local", db_path)
            generate_observability_report(
                out_dir=DBT_DIR / "target",
                target_dir=DBT_DIR / "target",
                duckdb_path=db_path,
            )

        root_metrics["sync_snowflake"] = do_sf
        _print_summary(db_path, synced_snowflake=do_sf)


def main() -> None:
    parser = argparse.ArgumentParser(description="Chạy toàn bộ pipeline Flight Tracker Modern Data Stack v3.0.")
    parser.add_argument("--snapshots", type=int, default=1, help="Số lượt lấy vị trí live OpenSky (mặc định: 1).")
    parser.add_argument("--snapshot-delay", type=int, default=12, help="Số giây nghỉ giữa các snapshot (mặc định: 12).")
    parser.add_argument("--skip-extract", action="store_true", help="Bỏ qua bước gọi API, chỉ nạp lại & chạy dbt/ML.")
    parser.add_argument("--skip-dbt-test", action="store_true", help="Bỏ qua bước chạy dbt test.")
    parser.add_argument("--force-reference", action="store_true", help="Tải lại toàn bộ file tham chiếu từ Internet.")
    parser.add_argument("--sync-snowflake", action="store_true", help="Ép đồng bộ & chạy dbt trên Real Cloud Snowflake.")
    parser.add_argument("--no-snowflake", action="store_true", help="Chỉ chạy Local DuckDB kể cả khi .env bật Snowflake.")
    parser.add_argument("--skip-ml", action="store_true", help="Bỏ qua bước ML Anomaly & ETA.")
    parser.add_argument("--skip-docs", action="store_true", help="Bỏ qua bước dbt docs generate.")
    args = parser.parse_args()

    sf_flag: bool | None = None
    if args.sync_snowflake:
        sf_flag = True
    elif args.no_snowflake:
        sf_flag = False

    run_pipeline(
        snapshots=max(1, args.snapshots),
        snapshot_delay=max(1, args.snapshot_delay),
        skip_extract=args.skip_extract,
        skip_dbt_test=args.skip_dbt_test,
        force_reference=args.force_reference,
        sync_snowflake=sf_flag,
        skip_ml=args.skip_ml,
        skip_docs=args.skip_docs,
    )


if __name__ == "__main__":
    main()
