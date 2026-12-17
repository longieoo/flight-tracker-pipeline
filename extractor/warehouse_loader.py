"""Event-Driven Dual-Warehouse Loader v3.0 (LocalStack SQS -> DuckDB + Real Cloud Snowflake).

- Tự động tiêu thụ S3 Event Notifications từ LocalStack SQS (khi LocalStack đang chạy).
- Nạp tăng trưởng idempotent (SHA-256 manifest) vào Local DuckDB với TimeZone = 'UTC'.
- Đồng bộ tăng trưởng lên Real Cloud Snowflake qua RSA Key-Pair + PUT @RAW.FLIGHT_LAKE_STAGE + COPY INTO.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote_plus

import duckdb
from flight_extractor import (
    PROJECT_ROOT,
    S3_FOLDER_JOURNEYS,
    S3_FOLDER_METAR,
    S3_FOLDER_REFERENCE,
    S3_FOLDER_SIGMET,
    S3_FOLDER_STATES,
    get_data_dir,
    is_localstack_healthy,
    load_env_file,
)
from observability import track_stage

logger = logging.getLogger("warehouse_loader")

_TS_PATTERN = re.compile(r"_(\d{8})_(\d{6})(?:_(\d+))?")


def get_duckdb_path() -> Path:
    raw = os.getenv("DUCKDB_PATH", "").strip()
    if raw:
        p = Path(raw)
        return p if p.is_absolute() else (PROJECT_ROOT / p).resolve()
    return get_data_dir() / "warehouse" / "flight_tracker.duckdb"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _extract_timestamp_from_filename(path: Path) -> datetime:
    match = _TS_PATTERN.search(path.stem)
    if match:
        date_part, time_part, ms_part = match.groups()
        dt = datetime.strptime(f"{date_part}{time_part}", "%Y%m%d%H%M%S")
        if ms_part:
            dt = dt.replace(microsecond=int(ms_part.ljust(6, "0")[:6]))
        return dt
    return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc).replace(tzinfo=None)


def poll_localstack_sqs(max_batches: int = 10) -> list[str]:
    """Đọc các S3 ObjectCreated events từ LocalStack SQS queue (nếu LocalStack khả dụng)."""
    if not is_localstack_healthy():
        return []

    import boto3

    endpoint = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566").strip()
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip() or "us-east-1"
    queue_name = os.getenv("SQS_QUEUE_NAME", "flight-raw-events-queue").strip()
    sqs = boto3.client(
        "sqs",
        endpoint_url=endpoint,
        region_name=region,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test") or "test",
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test") or "test",
    )
    try:
        queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
    except Exception:
        return []

    consumed_keys: list[str] = []
    for _ in range(max_batches):
        resp = sqs.receive_message(QueueUrl=queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=0)
        messages = resp.get("Messages") or []
        if not messages:
            break
        for msg in messages:
            try:
                body = json.loads(msg["Body"])
                for rec in body.get("Records") or []:
                    key = unquote_plus(rec["s3"]["object"]["key"])
                    consumed_keys.append(key)
            except Exception:
                pass
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
    if consumed_keys:
        logger.info("SQS: Đã tiêu thụ %d S3 event notifications từ LocalStack.", len(consumed_keys))
    return consumed_keys


def _collect_json_files(raw_dir: Path, folders: tuple[str, ...], glob_pattern: str) -> list[tuple[str, Path]]:
    found: list[tuple[str, Path]] = []
    for prefix in folders:
        folder = raw_dir / prefix
        if not folder.is_dir():
            continue
        for file_path in sorted(folder.rglob(glob_pattern)):
            rel_key = file_path.relative_to(raw_dir).as_posix()
            found.append((rel_key, file_path))
    return found


def _init_duckdb_raw_schema(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("SET TimeZone = 'UTC'")
    con.execute("CREATE SCHEMA IF NOT EXISTS RAW")
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS RAW._INGESTION_MANIFEST (
            file_key VARCHAR PRIMARY KEY,
            sha256 VARCHAR NOT NULL,
            target_table VARCHAR NOT NULL,
            record_count BIGINT NOT NULL,
            ingested_at TIMESTAMP NOT NULL
        )
        """
    )
    for tbl in ("FLIGHTS_RAW", "FLIGHTS_JOURNEY_RAW", "WEATHER_SIGMET_RAW", "WEATHER_METAR_RAW"):
        con.execute(
            f"""
            CREATE TABLE IF NOT EXISTS RAW.{tbl} (
                RAW_DATA JSON,
                LOAD_TIMESTAMP TIMESTAMP
            )
            """
        )


def _ingest_json_files_duckdb(
    con: duckdb.DuckDBPyConnection,
    raw_dir: Path,
    folders: tuple[str, ...],
    glob_pattern: str,
    target_table: str,
) -> int:
    files = _collect_json_files(raw_dir, folders, glob_pattern)
    if not files:
        return 0

    existing_hashes = {
        row[0]: row[1]
        for row in con.execute(
            "SELECT file_key, sha256 FROM RAW._INGESTION_MANIFEST WHERE target_table = ?",
            [target_table],
        ).fetchall()
    }

    ingested = 0
    for file_key, file_path in files:
        file_hash = _sha256_file(file_path)
        if existing_hashes.get(file_key) == file_hash:
            continue

        raw_text = file_path.read_text(encoding="utf-8")
        parsed = json.loads(raw_text)
        record_count = len(parsed) if isinstance(parsed, list) else 1
        load_ts = _extract_timestamp_from_filename(file_path)

        con.execute(
            f"INSERT INTO {target_table} (RAW_DATA, LOAD_TIMESTAMP) VALUES (CAST(? AS JSON), ?)",
            [raw_text, load_ts],
        )
        con.execute(
            """
            INSERT OR REPLACE INTO RAW._INGESTION_MANIFEST
            (file_key, sha256, target_table, record_count, ingested_at)
            VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
            """,
            [file_key, file_hash, target_table, record_count],
        )
        ingested += 1
    return ingested


def _load_reference_table_duckdb(
    con: duckdb.DuckDBPyConnection,
    file_path: Path,
    table_name: str,
    sql_select: str,
) -> bool:
    if not file_path.is_file():
        return False

    file_key = f"{S3_FOLDER_REFERENCE}/{file_path.name}"
    file_hash = _sha256_file(file_path)
    existing = con.execute(
        "SELECT sha256 FROM RAW._INGESTION_MANIFEST WHERE file_key = ?",
        [file_key],
    ).fetchone()
    table_exists = (
        con.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'RAW' AND table_name = ?",
            [table_name],
        ).fetchone()[0]
        > 0
    )

    if existing and existing[0] == file_hash and table_exists:
        return False

    resolved = str(file_path.resolve()).replace("'", "''")
    con.execute(f"CREATE OR REPLACE TABLE RAW.{table_name} AS {sql_select.format(path=resolved)}")
    row_count = con.execute(f"SELECT COUNT(*) FROM RAW.{table_name}").fetchone()[0]
    con.execute(
        """
        INSERT OR REPLACE INTO RAW._INGESTION_MANIFEST
        (file_key, sha256, target_table, record_count, ingested_at)
        VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
        """,
        [file_key, file_hash, f"RAW.{table_name}", row_count],
    )
    return True


def load_all_to_duckdb(
    data_dir: Path | None = None,
    duckdb_path: Path | None = None,
) -> dict[str, Any]:
    """Nạp toàn bộ dữ liệu mới từ Data Lake vào DuckDB RAW schema (chuẩn UTC)."""
    with track_stage("load_duckdb", logger) as metrics:
        sqs_events = poll_localstack_sqs()
        base_dir = data_dir or get_data_dir()
        db_path = duckdb_path or get_duckdb_path()
        db_path.parent.mkdir(parents=True, exist_ok=True)

        raw_dir = base_dir / "raw"
        ref_dir = raw_dir / S3_FOLDER_REFERENCE

        with duckdb.connect(str(db_path)) as con:
            _init_duckdb_raw_schema(con)

            states_loaded = _ingest_json_files_duckdb(
                con, raw_dir, (S3_FOLDER_STATES, "raw-flights-states"), "states_*.json", "RAW.FLIGHTS_RAW"
            )
            journeys_loaded = _ingest_json_files_duckdb(
                con, raw_dir, (S3_FOLDER_JOURNEYS, "raw-flights-journey"), "journeys_*.json", "RAW.FLIGHTS_JOURNEY_RAW"
            )
            sigmet_loaded = _ingest_json_files_duckdb(
                con, raw_dir, (S3_FOLDER_SIGMET,), "sigmet_*.json", "RAW.WEATHER_SIGMET_RAW"
            )
            metar_loaded = _ingest_json_files_duckdb(
                con, raw_dir, (S3_FOLDER_METAR,), "metar_*.json", "RAW.WEATHER_METAR_RAW"
            )

            ref_specs: list[tuple[str, str, str]] = [
                (
                    "airports.csv",
                    "AIRPORTS_RAW",
                    "SELECT * FROM read_csv('{path}', header=true, auto_detect=true, nullstr=['', 'NULL', 'null'])",
                ),
                (
                    "countries.csv",
                    "COUNTRIES_RAW",
                    "SELECT * FROM read_csv('{path}', header=true, auto_detect=true, nullstr=['', 'NULL', 'null'])",
                ),
                (
                    "regions.csv",
                    "REGIONS_RAW",
                    "SELECT * FROM read_csv('{path}', header=true, auto_detect=true, nullstr=['', 'NULL', 'null'])",
                ),
                (
                    "runways.csv",
                    "RUNWAYS_RAW",
                    "SELECT * FROM read_csv('{path}', header=true, auto_detect=true, nullstr=['', 'NULL', 'null'])",
                ),
                (
                    "airlines.dat",
                    "AIRLINES_RAW",
                    """
                    SELECT * FROM read_csv(
                        '{path}',
                        header=false,
                        escape='"',
                        columns={{
                            'airline_id': 'INTEGER',
                            'name': 'VARCHAR',
                            'alias': 'VARCHAR',
                            'iata': 'VARCHAR',
                            'icao': 'VARCHAR',
                            'callsign': 'VARCHAR',
                            'country': 'VARCHAR',
                            'active': 'VARCHAR'
                        }},
                        nullstr=['', '\\N', 'N/A', '-']
                    )
                    """,
                ),
                (
                    "aircraft.csv",
                    "AIRCRAFT_RAW",
                    """
                    SELECT * FROM read_csv(
                        '{path}',
                        header=true,
                        escape='"',
                        columns={{
                            'icao24': 'VARCHAR',
                            'registration': 'VARCHAR',
                            'manufacturerIcao': 'VARCHAR',
                            'manufacturerName': 'VARCHAR',
                            'model': 'VARCHAR',
                            'owner': 'VARCHAR',
                            'operator': 'VARCHAR',
                            'operatorIcao': 'VARCHAR',
                            'built': 'VARCHAR',
                            'categoryDescription': 'VARCHAR'
                        }},
                        nullstr=['', 'NULL', 'null']
                    )
                    """,
                ),
            ]

            ref_updated: list[str] = []
            for fname, tbl, sql_tpl in ref_specs:
                if _load_reference_table_duckdb(con, ref_dir / fname, tbl, sql_tpl):
                    ref_updated.append(tbl)

        summary = {
            "duckdb_path": str(db_path),
            "sqs_events_consumed": len(sqs_events),
            "states_files_ingested": states_loaded,
            "journeys_files_ingested": journeys_loaded,
            "sigmet_files_ingested": sigmet_loaded,
            "metar_files_ingested": metar_loaded,
            "reference_tables_updated": ref_updated,
        }
        metrics.update(summary)
        logger.info("DUCKDB LOAD: %s", summary)
        return summary


def get_snowflake_connection():
    """Tạo kết nối tới Real Cloud Snowflake bằng RSA Key-Pair Auth (không dùng password)."""
    import snowflake.connector
    from cryptography.hazmat.backends import default_backend
    from cryptography.hazmat.primitives import serialization

    account = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT", "").strip()
    user = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_USER", "").strip()
    role = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_ROLE", "FLIGHT_TRACKER_ROLE").strip()
    warehouse = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_WAREHOUSE", "FLIGHT_WH").strip()
    database = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_DATABASE", "FLIGHT_TRACKER_DB").strip()
    schema = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_SCHEMA", "TRANSFORMED").strip()

    key_path_str = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PATH", "").strip()
    key_inline = os.getenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY", "").strip()

    if key_path_str:
        pem_bytes = Path(key_path_str).expanduser().read_bytes()
    elif key_inline:
        pem_bytes = key_inline.replace("\\n", "\n").encode("utf-8")
    else:
        raise RuntimeError("Thiếu DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PATH hoặc DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY.")

    p_key = serialization.load_pem_private_key(pem_bytes, password=None, backend=default_backend())
    pkb = p_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    return snowflake.connector.connect(
        account=account,
        user=user,
        private_key=pkb,
        role=role,
        warehouse=warehouse,
        database=database,
        schema=schema,
    )


def _sf_upsert_manifest(cur: Any, file_key: str, file_hash: str, target_table: str, record_count: int) -> None:
    cur.execute(
        """
        MERGE INTO FLIGHT_TRACKER_DB.RAW._INGESTION_MANIFEST AS tgt
        USING (
            SELECT %s AS file_key, %s AS sha256, %s AS target_table, %s AS record_count, CURRENT_TIMESTAMP() AS ingested_at
        ) AS src
        ON tgt.file_key = src.file_key
        WHEN MATCHED THEN UPDATE SET
            sha256 = src.sha256,
            target_table = src.target_table,
            record_count = src.record_count,
            ingested_at = src.ingested_at
        WHEN NOT MATCHED THEN INSERT (file_key, sha256, target_table, record_count, ingested_at)
        VALUES (src.file_key, src.sha256, src.target_table, src.record_count, src.ingested_at)
        """,
        (file_key, file_hash, target_table, record_count),
    )


def sync_to_snowflake(data_dir: Path | None = None) -> dict[str, Any]:
    """Đồng bộ tăng trưởng Data Lake lên Real Cloud Snowflake qua PUT + COPY INTO."""
    with track_stage("sync_snowflake", logger) as metrics:
        base_dir = data_dir or get_data_dir()
        raw_dir = base_dir / "raw"
        ref_dir = raw_dir / S3_FOLDER_REFERENCE

        con = get_snowflake_connection()
        try:
            cur = con.cursor()
            cur.execute("USE SCHEMA FLIGHT_TRACKER_DB.RAW")
            cur.execute("SELECT file_key, sha256 FROM FLIGHT_TRACKER_DB.RAW._INGESTION_MANIFEST")
            existing = {r[0]: r[1] for r in cur.fetchall()}

            dynamic_specs = [
                ((S3_FOLDER_STATES, "raw-flights-states"), "states_*.json", "FLIGHTS_RAW"),
                ((S3_FOLDER_JOURNEYS, "raw-flights-journey"), "journeys_*.json", "FLIGHTS_JOURNEY_RAW"),
                ((S3_FOLDER_SIGMET,), "sigmet_*.json", "WEATHER_SIGMET_RAW"),
                ((S3_FOLDER_METAR,), "metar_*.json", "WEATHER_METAR_RAW"),
            ]

            json_counts: dict[str, int] = {}
            for folders, glob_pat, tbl in dynamic_specs:
                loaded = 0
                for file_key, file_path in _collect_json_files(raw_dir, folders, glob_pat):
                    file_hash = _sha256_file(file_path)
                    if existing.get(file_key) == file_hash:
                        continue
                    parsed = json.loads(file_path.read_text(encoding="utf-8"))
                    record_count = len(parsed) if isinstance(parsed, list) else 1
                    load_ts_str = _extract_timestamp_from_filename(file_path).strftime("%Y-%m-%d %H:%M:%S.%f")
                    posix_path = file_path.resolve().as_posix()

                    cur.execute(
                        f"PUT 'file://{posix_path}' @FLIGHT_TRACKER_DB.RAW.FLIGHT_LAKE_STAGE/ AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
                    )
                    staged_gz = f"{file_path.name}.gz"
                    cur.execute(
                        f"""
                        COPY INTO FLIGHT_TRACKER_DB.RAW.{tbl} (RAW_DATA, LOAD_TIMESTAMP)
                        FROM (
                            SELECT $1, TO_TIMESTAMP_NTZ('{load_ts_str}')
                            FROM '@FLIGHT_TRACKER_DB.RAW.FLIGHT_LAKE_STAGE/{staged_gz}'
                        )
                        FILE_FORMAT = (FORMAT_NAME = 'FLIGHT_TRACKER_DB.RAW.JSON_FORMAT')
                        PURGE = TRUE
                        """
                    )
                    _sf_upsert_manifest(cur, file_key, file_hash, f"RAW.{tbl}", record_count)
                    loaded += 1
                json_counts[tbl] = loaded

            ref_specs = [
                ("airports.csv", "AIRPORTS_RAW", "FLIGHT_TRACKER_DB.RAW.CSV_HEADER_FORMAT"),
                ("countries.csv", "COUNTRIES_RAW", "FLIGHT_TRACKER_DB.RAW.CSV_HEADER_FORMAT"),
                ("regions.csv", "REGIONS_RAW", "FLIGHT_TRACKER_DB.RAW.CSV_HEADER_FORMAT"),
                ("runways.csv", "RUNWAYS_RAW", "FLIGHT_TRACKER_DB.RAW.CSV_HEADER_FORMAT"),
                ("airlines.dat", "AIRLINES_RAW", "FLIGHT_TRACKER_DB.RAW.AIRLINES_DAT_FORMAT"),
                ("aircraft.csv", "AIRCRAFT_RAW", "FLIGHT_TRACKER_DB.RAW.CSV_HEADER_FORMAT"),
            ]

            ref_updated: list[str] = []
            for fname, tbl, fmt in ref_specs:
                fpath = ref_dir / fname
                if not fpath.is_file():
                    continue
                file_key = f"{S3_FOLDER_REFERENCE}/{fname}"
                file_hash = _sha256_file(fpath)
                if existing.get(file_key) == file_hash:
                    continue
                cur.execute(f"TRUNCATE TABLE FLIGHT_TRACKER_DB.RAW.{tbl}")
                posix_path = fpath.resolve().as_posix()
                cur.execute(
                    f"PUT 'file://{posix_path}' @FLIGHT_TRACKER_DB.RAW.FLIGHT_LAKE_STAGE/ AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
                )
                cur.execute(
                    f"""
                    COPY INTO FLIGHT_TRACKER_DB.RAW.{tbl}
                    FROM '@FLIGHT_TRACKER_DB.RAW.FLIGHT_LAKE_STAGE/{fname}.gz'
                    FILE_FORMAT = (FORMAT_NAME = '{fmt}')
                    ON_ERROR = 'CONTINUE'
                    PURGE = TRUE
                    """
                )
                cur.execute(f"SELECT COUNT(*) FROM FLIGHT_TRACKER_DB.RAW.{tbl}")
                cnt = int(cur.fetchone()[0])
                _sf_upsert_manifest(cur, file_key, file_hash, f"RAW.{tbl}", cnt)
                ref_updated.append(tbl)

            summary = {"json_files_ingested": json_counts, "reference_tables_updated": ref_updated}
            metrics.update(summary)
            logger.info("SNOWFLAKE SYNC: %s", summary)
            return summary
        finally:
            con.close()


def prune_old_data(
    retention_days: int | None = None,
    duckdb_path: Path | None = None,
    sync_snowflake: bool = False,
) -> dict[str, int]:
    """Dọn dẹp dữ liệu quá hạn (mặc định 30 ngày) để tránh phình bảng RAW và FCT_FLIGHT_STATES."""
    days = retention_days if retention_days is not None else int(os.getenv("DATA_RETENTION_DAYS", "30"))
    if days <= 0:
        return {}

    deleted: dict[str, int] = {}
    targets: list[tuple[str, str]] = [
        ("RAW.FLIGHTS_RAW", "LOAD_TIMESTAMP"),
        ("RAW.FLIGHTS_JOURNEY_RAW", "LOAD_TIMESTAMP"),
        ("RAW.WEATHER_SIGMET_RAW", "LOAD_TIMESTAMP"),
        ("RAW.WEATHER_METAR_RAW", "LOAD_TIMESTAMP"),
        ("TRANSFORMED.fct_flight_states", "observation_time"),
    ]

    db_file = duckdb_path or get_duckdb_path()
    if db_file.is_file():
        with duckdb.connect(str(db_file)) as con:
            con.execute("SET TimeZone = 'UTC'")
            for tbl, col in targets:
                schema_name, table_name = tbl.split(".", 1)
                exists = con.execute(
                    """
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE LOWER(table_schema) = LOWER(?) AND LOWER(table_name) = LOWER(?)
                    """,
                    [schema_name, table_name],
                ).fetchone()[0]
                if not exists:
                    continue
                cnt = int(
                    con.execute(
                        f"SELECT COUNT(*) FROM {tbl} WHERE {col} < (NOW() AT TIME ZONE 'UTC') - INTERVAL '{int(days)} days'"
                    ).fetchone()[0]
                )
                if cnt > 0:
                    con.execute(
                        f"DELETE FROM {tbl} WHERE {col} < (NOW() AT TIME ZONE 'UTC') - INTERVAL '{int(days)} days'"
                    )
                deleted[f"duckdb.{tbl}"] = cnt

    if sync_snowflake:
        con = get_snowflake_connection()
        try:
            cur = con.cursor()
            for tbl, col in targets:
                try:
                    cur.execute(
                        f"DELETE FROM FLIGHT_TRACKER_DB.{tbl.upper()} "
                        f"WHERE {col.upper()} < DATEADD('day', -{int(days)}, CURRENT_TIMESTAMP())"
                    )
                    deleted[f"snowflake.{tbl}"] = int(cur.rowcount or 0)
                except Exception as exc:
                    logger.warning("RETENTION: Bỏ qua %s trên Snowflake (%s).", tbl, exc)
        finally:
            con.close()

    total_removed = sum(deleted.values())
    if total_removed > 0:
        logger.info("RETENTION (%dd): Đã dọn %d bản ghi cũ (%s).", days, total_removed, deleted)
    return deleted


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    load_env_file()
    load_all_to_duckdb()
    if os.getenv("ENABLE_SNOWFLAKE_SYNC", "").lower() in {"1", "true", "yes"}:
        sync_to_snowflake()
    prune_old_data(sync_snowflake=os.getenv("ENABLE_SNOWFLAKE_SYNC", "").lower() in {"1", "true", "yes"})
