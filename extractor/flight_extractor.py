"""Flight Tracker Extractor v3.0: OpenSky + AviationWeather (SIGMET & METAR) + ADSBdb + OurAirports/OpenFlights.

Hỗ trợ Dual-Mode Lakehouse:
- STORAGE_BACKEND=localstack: Ghi vào Local Data Lake + LocalStack S3 (tự fallback về local nếu LocalStack :4566 chưa chạy)
- STORAGE_BACKEND=local: Lưu vào ./data/raw (Hive-partitioned Bronze Parquet/JSON)
- STORAGE_BACKEND=s3 | both: Đẩy lên AWS S3 thật
"""

from __future__ import annotations

import csv
import io
import json
import logging
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from observability import track_stage
from requests.exceptions import RequestException

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("flight_extractor")

TOKEN_URL = (
    "https://auth.opensky-network.org/auth/realms/"
    "opensky-network/protocol/openid-connect/token"
)
API_URL_STATES = "https://opensky-network.org/api/states/all"
API_URL_JOURNEYS = "https://opensky-network.org/api/flights/all"
API_URL_ISIGMET = "https://aviationweather.gov/api/data/isigmet?format=geojson"
API_URL_METAR = "https://aviationweather.gov/api/data/metar"
ADSBDB_AIRCRAFT_URL = "https://api.adsbdb.com/v0/aircraft/{icao24}"
ADSBDB_CALLSIGN_URL = "https://api.adsbdb.com/v0/callsign/{callsign}"

S3_FOLDER_STATES = "bronze/states"
S3_FOLDER_JOURNEYS = "bronze/journeys"
S3_FOLDER_SIGMET = "bronze/weather_sigmet"
S3_FOLDER_METAR = "bronze/weather_metar"
S3_FOLDER_REFERENCE = "reference-data"

METAR_HUB_AIRPORTS = (
    "VVNB,VVTS,VVDN,VVCR,VVPQ,WSSS,VTBS,VTBD,WMKK,WIII,RPLL,VHHH,"
    "VMMC,RCTP,ZGGG,ZGSZ,ZSPD,ZBAA,ZUCK,VDPP,VLVT,VYYY,RJTT,RKSI"
)

REFERENCE_URLS: dict[str, str] = {
    "airports.csv": "https://davidmegginson.github.io/ourairports-data/airports.csv",
    "countries.csv": "https://davidmegginson.github.io/ourairports-data/countries.csv",
    "regions.csv": "https://davidmegginson.github.io/ourairports-data/regions.csv",
    "runways.csv": "https://davidmegginson.github.io/ourairports-data/runways.csv",
    "airlines.dat": "https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat",
}

COLUMN_NAMES: list[str] = [
    "icao24",
    "callsign",
    "origin_country",
    "time_position",
    "last_contact",
    "longitude",
    "latitude",
    "baro_altitude",
    "on_ground",
    "velocity",
    "true_track",
    "vertical_rate",
    "sensors",
    "geo_altitude",
    "squawk",
    "spi",
    "position_source",
    "category",
]

AIRCRAFT_CSV_HEADERS: list[str] = [
    "icao24",
    "registration",
    "manufacturerIcao",
    "manufacturerName",
    "model",
    "owner",
    "operator",
    "operatorIcao",
    "built",
    "categoryDescription",
]

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def load_env_file(env_path: Path | None = None) -> None:
    """Nạp biến môi trường từ .env nếu tồn tại (không ghi đè env hiện có)."""
    candidates = [env_path] if env_path else [PROJECT_ROOT / ".env", Path.cwd() / ".env"]
    for path in candidates:
        if not path or not path.is_file():
            continue
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val
        break


def _is_truthy(val: str | None, default: bool = False) -> bool:
    if val is None or val.strip() == "":
        return default
    return val.strip().lower() in {"1", "true", "yes", "on"}


def get_data_dir() -> Path:
    raw = os.getenv("DATA_DIR", "").strip()
    if raw:
        p = Path(raw)
        return p if p.is_absolute() else (PROJECT_ROOT / p).resolve()
    return PROJECT_ROOT / "data"


def get_storage_backend() -> str:
    backend = os.getenv("STORAGE_BACKEND", "local").strip().lower()
    if backend not in {"local", "localstack", "s3", "both"}:
        raise ValueError(f"STORAGE_BACKEND không hợp lệ: {backend!r} (chọn local|localstack|s3|both)")
    return backend


def is_localstack_healthy(timeout_s: float = 2.0) -> bool:
    endpoint = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566").strip()
    if not endpoint:
        return False
    try:
        r = requests.get(f"{endpoint.rstrip('/')}/_localstack/health", timeout=timeout_s)
        return r.status_code == 200
    except Exception:
        return False


def get_s3_client():
    """Khởi tạo boto3 S3 client (hỗ trợ cả AWS S3 thật và LocalStack endpoint)."""
    import boto3

    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip() or "us-east-1"
    endpoint = os.getenv("AWS_ENDPOINT_URL", "").strip() or None
    kwargs: dict[str, Any] = {"region_name": region}
    if endpoint:
        kwargs["endpoint_url"] = endpoint
        kwargs["aws_access_key_id"] = os.getenv("AWS_ACCESS_KEY_ID", "test") or "test"
        kwargs["aws_secret_access_key"] = os.getenv("AWS_SECRET_ACCESS_KEY", "test") or "test"
    return boto3.client("s3", **kwargs)


def save_artifact(relative_key: str, payload: bytes | str) -> dict[str, str]:
    """Lưu artifact vào Local Data Lake và/hoặc S3/LocalStack theo STORAGE_BACKEND."""
    backend = get_storage_backend()
    data_bytes = payload.encode("utf-8") if isinstance(payload, str) else payload
    results: dict[str, str] = {}

    if backend in {"local", "localstack", "both"}:
        target_path = get_data_dir() / "raw" / relative_key
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_bytes(data_bytes)
        results["local"] = str(target_path)

    if backend in {"s3", "both"} or (backend == "localstack" and is_localstack_healthy()):
        bucket = os.getenv("S3_BUCKET_NAME", "").strip()
        if not bucket:
            raise RuntimeError("STORAGE_BACKEND yêu cầu S3 nhưng S3_BUCKET_NAME đang trống.")
        s3 = get_s3_client()
        s3.put_object(Bucket=bucket, Key=relative_key, Body=data_bytes)
        results["s3"] = f"s3://{bucket}/{relative_key}"
    elif backend == "localstack":
        logger.info("LocalStack chưa chạy tại :4566 -> giữ bản ghi an toàn ở Local Lake (%s).", relative_key)

    return results


def _hive_partition_prefix(base_prefix: str, dt: datetime | None = None) -> str:
    ts = dt or datetime.now(timezone.utc)
    return f"{base_prefix}/dt={ts.strftime('%Y-%m-%d')}/hour={ts.strftime('%H')}"


def parse_bbox(bbox_str: str | None) -> dict[str, float]:
    """Chuyển chuỗi 'lamin,lomin,lamax,lomax' thành dict query params cho OpenSky."""
    if not bbox_str or not bbox_str.strip():
        return {}
    parts = [p.strip() for p in bbox_str.split(",")]
    if len(parts) != 4:
        raise ValueError(f"OPENSKY_BBOX phải gồm 4 số 'lamin,lomin,lamax,lomax', nhận được: {bbox_str!r}")
    lamin, lomin, lamax, lomax = (float(x) for x in parts)
    return {"lamin": lamin, "lomin": lomin, "lamax": lamax, "lomax": lomax}


def normalize_state_vector(raw_vec: list[Any], is_synthetic: bool = False) -> dict[str, Any]:
    """Chuẩn hóa vector 17 hoặc 18 phần tử từ OpenSky thành dict theo COLUMN_NAMES + is_synthetic."""
    padded = list(raw_vec) + [None] * max(0, len(COLUMN_NAMES) - len(raw_vec))
    record = dict(zip(COLUMN_NAMES, padded[: len(COLUMN_NAMES)]))
    if isinstance(record.get("icao24"), str):
        record["icao24"] = record["icao24"].strip().lower()
    if isinstance(record.get("callsign"), str):
        cleaned_cs = record["callsign"].strip().upper()
        record["callsign"] = cleaned_cs or None
    record["is_synthetic"] = bool(is_synthetic)
    return record


def get_opensky_token(cache_path: Path | None = None) -> str | None:
    """Lấy OpenSky OAuth2 token (có cache). Trả None nếu chạy chế độ anonymous."""
    client_id = os.getenv("OPENSKY_CLIENT_ID", "").strip()
    client_secret = os.getenv("OPENSKY_CLIENT_SECRET", "").strip()
    strict = _is_truthy(os.getenv("STRICT_EXTRACTOR"), default=False)

    if not client_id or not client_secret:
        logger.info("Không cấu hình OPENSKY_CLIENT_ID/SECRET; dùng OpenSky API anonymous.")
        return None

    cache_file = cache_path or (get_data_dir() / "cache" / "opensky_token.json")
    try:
        if cache_file.is_file():
            token_data = json.loads(cache_file.read_text(encoding="utf-8"))
            if float(token_data.get("expires_at", 0)) > time.time() + 60:
                logger.info("Sử dụng OpenSky access token từ cache.")
                return str(token_data["access_token"])
    except Exception as exc:
        logger.warning("Không đọc được token cache (%s), sẽ lấy token mới.", exc)

    try:
        resp = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=15,
        )
        resp.raise_for_status()
        payload = resp.json()
        access_token = payload["access_token"]
        expires_in = int(payload.get("expires_in", 300))

        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_text(
            json.dumps({"access_token": access_token, "expires_at": time.time() + expires_in}),
            encoding="utf-8",
        )
        logger.info("Đã cấp mới và lưu cache OpenSky access token.")
        return access_token
    except Exception as exc:
        if strict:
            raise RuntimeError(f"Lỗi xác thực OpenSky OAuth2: {exc}") from exc
        logger.warning("Xác thực OpenSky thất bại (%s); chuyển sang anonymous.", exc)
        return None


def _build_synthetic_states() -> list[dict[str, Any]]:
    """Sinh snapshot dự phòng quanh không phận Việt Nam & Đông Nam Á (đánh dấu rõ is_synthetic=True)."""
    now_ts = int(time.time())
    samples = [
        ("888001", "HVN250", "Vietnam", 105.84, 21.02, 4200.0, False, 195.0, 185.0, 2.5, 3),
        ("888002", "VJC123", "Vietnam", 106.66, 20.85, 6800.0, False, 225.0, 145.0, 0.0, 4),
        ("888003", "HVN174", "Vietnam", 106.20, 20.45, 9200.0, False, 240.0, 178.0, 0.0, 4),
        ("888004", "QH1202", "Vietnam", 108.20, 16.05, 10600.0, False, 245.0, 170.0, -1.2, 4),
        ("888005", "VJC324", "Vietnam", 106.65, 10.82, 0.0, True, 8.0, 90.0, 0.0, 3),
        ("885226", "THA668", "Thailand", 100.75, 13.69, 10300.0, False, 252.0, 72.0, 0.0, 5),
        ("76ce01", "SIA916", "Singapore", 103.99, 1.36, 9800.0, False, 248.0, 35.0, 1.0, 5),
        ("780a12", "CSN8470", "China", 106.90, 21.15, 7600.0, False, 218.0, 210.0, -3.5, 4),
    ]
    rows: list[dict[str, Any]] = []
    for icao24, callsign, country, lon, lat, alt, on_ground, vel, track, vrate, cat in samples:
        rows.append(
            {
                "icao24": icao24,
                "callsign": callsign,
                "origin_country": country,
                "time_position": now_ts,
                "last_contact": now_ts,
                "longitude": lon,
                "latitude": lat,
                "baro_altitude": alt,
                "on_ground": on_ground,
                "velocity": vel,
                "true_track": track,
                "vertical_rate": vrate,
                "sensors": None,
                "geo_altitude": alt + 45.0 if alt else 0.0,
                "squawk": "1000",
                "spi": False,
                "position_source": 0,
                "category": cat,
                "is_synthetic": True,
            }
        )
    return rows


def _states_to_parquet_bytes(flights_list: list[dict[str, Any]]) -> bytes:
    """Chuyển danh sách dict trạng thái bay thành Parquet bytes (zstd compression)."""
    sanitized = []
    for row in flights_list:
        copy = dict(row)
        if copy.get("sensors") is not None:
            copy["sensors"] = json.dumps(copy["sensors"])
        sanitized.append(copy)
    table = pa.Table.from_pylist(sanitized)
    sink = io.BytesIO()
    pq.write_table(table, sink, compression="zstd")
    return sink.getvalue()


def fetch_states_and_upload(token: str | None = None, cache_path: Path | None = None) -> list[dict[str, Any]]:
    """Thu thập dữ liệu states/all từ OpenSky (kèm extended=1) và lưu Bronze JSON + Parquet."""
    with track_stage("extract_states", logger) as metrics:
        strict = _is_truthy(os.getenv("STRICT_EXTRACTOR"), default=False)
        allow_fallback = _is_truthy(os.getenv("ALLOW_SYNTHETIC_FALLBACK"), default=not strict)
        bbox_env = os.getenv("OPENSKY_BBOX")
        if bbox_env is None:
            bbox_env = "0,95,30,130"
        params: dict[str, Any] = {"extended": 1}
        params.update(parse_bbox(bbox_env))

        flights_list: list[dict[str, Any]] = []
        used_token = token
        cache_file = cache_path or (get_data_dir() / "cache" / "opensky_token.json")
        is_synthetic = False

        for attempt in range(2):
            headers = {"Authorization": f"Bearer {used_token}"} if used_token else {}
            try:
                logger.info("Đang gọi OpenSky states/all (params=%s, auth=%s)...", params, bool(used_token))
                resp = requests.get(API_URL_STATES, params=params, headers=headers, timeout=30)
                if resp.status_code == 401 and used_token and attempt == 0:
                    logger.warning("OpenSky token bị từ chối (401), xóa cache và thử lại.")
                    cache_file.unlink(missing_ok=True)
                    used_token = None
                    continue
                resp.raise_for_status()
                raw_states = resp.json().get("states") or []
                flights_list = [
                    normalize_state_vector(vec, is_synthetic=False)
                    for vec in raw_states
                    if vec and len(vec) >= 7
                ]
                break
            except RequestException as exc:
                if attempt == 0 and used_token:
                    used_token = None
                    continue
                if strict or not allow_fallback:
                    raise RuntimeError(f"Lỗi gọi OpenSky states/all: {exc}") from exc
                logger.warning("OpenSky states/all không khả dụng (%s); dùng snapshot dự phòng (is_synthetic=True).", exc)
                flights_list = _build_synthetic_states()
                is_synthetic = True
                break

        if not flights_list:
            if strict:
                raise RuntimeError("OpenSky states/all trả về danh sách rỗng.")
            logger.warning("OpenSky states/all trả về rỗng trong vùng lọc.")
            metrics["rows"] = 0
            return []

        now_utc = datetime.now(timezone.utc)
        part_prefix = _hive_partition_prefix(S3_FOLDER_STATES, now_utc)
        ts_str = now_utc.strftime("%Y%m%d_%H%M%S_%f")[:-3]

        json_key = f"{part_prefix}/states_{ts_str}.json"
        pq_key = f"{part_prefix}/states_{ts_str}.parquet"

        saved_json = save_artifact(json_key, json.dumps(flights_list, ensure_ascii=False))
        saved_pq = save_artifact(pq_key, _states_to_parquet_bytes(flights_list))
        metrics["rows"] = len(flights_list)
        metrics["is_synthetic"] = is_synthetic
        logger.info("STATES: Đã lưu %d chuyến bay -> JSON=%s | Parquet=%s", len(flights_list), saved_json, saved_pq)
        return flights_list


def _classify_sigmet_severity(hazard: str, qualifier: str) -> str:
    hz = (hazard or "").upper()
    ql = (qualifier or "").upper()
    if hz in {"VA", "TC", "RDOACT"}:
        return "CRITICAL"
    if hz in {"TS", "TURB", "ICE", "MTW"} or "SEV" in ql or "EMBD" in ql:
        return "HIGH"
    return "MEDIUM"


def normalize_sigmet_geojson(geojson_payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Chuẩn hóa FeatureCollection ISIGMET từ AviationWeather.gov thành danh sách polygon + ray-casting edges."""
    features = geojson_payload.get("features") or []
    records: list[dict[str, Any]] = []
    for idx, feat in enumerate(features):
        geom = feat.get("geometry") or {}
        if geom.get("type") != "Polygon":
            continue
        coords = geom.get("coordinates") or []
        if not coords or not isinstance(coords[0], list) or len(coords[0]) < 4:
            continue
        ring = coords[0]
        # Đảm bảo đa giác khép kín
        if ring[0] != ring[-1]:
            ring = ring + [ring[0]]

        edges = [
            {
                "lon1": float(ring[i][0]),
                "lat1": float(ring[i][1]),
                "lon2": float(ring[i + 1][0]),
                "lat2": float(ring[i + 1][1]),
            }
            for i in range(len(ring) - 1)
        ]

        props = feat.get("properties") or {}
        hazard = str(props.get("hazard") or "WX").strip().upper()
        qualifier = str(props.get("qualifier") or "").strip()
        fir_id = str(props.get("firId") or "UNK").strip().upper()
        series_id = str(props.get("seriesId") or idx).strip()
        valid_from = str(props.get("validTimeFrom") or "")
        valid_to = str(props.get("validTimeTo") or "")
        sigmet_id = f"{fir_id}_{series_id}_{hazard}_{valid_from[:16]}"

        base_ft = props.get("base")
        top_ft = props.get("top")
        records.append(
            {
                "sigmet_id": sigmet_id,
                "icao_id": props.get("icaoId"),
                "fir_id": fir_id,
                "fir_name": props.get("firName") or fir_id,
                "hazard": hazard,
                "qualifier": qualifier,
                "severity": _classify_sigmet_severity(hazard, qualifier),
                "base_ft": int(base_ft) if base_ft is not None else 0,
                "top_ft": int(top_ft) if top_ft is not None else 60000,
                "valid_from": valid_from,
                "valid_to": valid_to,
                "weather_source": "aviationweather_isigmet",
                "polygon_geojson": json.dumps({"type": "Polygon", "coordinates": [ring]}),
                "ring_coords": ring,
                "edges": edges,
            }
        )
    return records


def fetch_weather_sigmet() -> list[dict[str, Any]]:
    """Thu thập International SIGMET live (GeoJSON) từ AviationWeather.gov."""
    with track_stage("extract_weather_sigmet", logger) as metrics:
        try:
            resp = requests.get(
                API_URL_ISIGMET,
                headers={"User-Agent": "FlightTrackerModernDataStack/3.0"},
                timeout=20,
            )
            resp.raise_for_status()
            records = normalize_sigmet_geojson(resp.json())
        except Exception as exc:
            logger.warning("WEATHER SIGMET: Không lấy được từ AviationWeather.gov (%s).", exc)
            metrics["rows"] = 0
            return []

        if not records:
            metrics["rows"] = 0
            return []

        now_utc = datetime.now(timezone.utc)
        part_prefix = _hive_partition_prefix(S3_FOLDER_SIGMET, now_utc)
        ts_str = now_utc.strftime("%Y%m%d_%H%M%S_%f")[:-3]
        rel_key = f"{part_prefix}/sigmet_{ts_str}.json"
        saved = save_artifact(rel_key, json.dumps(records, ensure_ascii=False))
        metrics["rows"] = len(records)
        logger.info("SIGMET: Đã lưu %d vùng thời tiết nguy hiểm thực tế -> %s", len(records), saved)
        return records


def fetch_weather_metar(station_ids: str = METAR_HUB_AIRPORTS) -> list[dict[str, Any]]:
    """Thu thập METAR live của các sân bay hub Việt Nam & APAC từ AviationWeather.gov."""
    with track_stage("extract_weather_metar", logger) as metrics:
        try:
            resp = requests.get(
                API_URL_METAR,
                params={"ids": station_ids, "format": "json"},
                headers={"User-Agent": "FlightTrackerModernDataStack/3.0"},
                timeout=20,
            )
            resp.raise_for_status()
            data = resp.json()
            records = data if isinstance(data, list) else []
        except Exception as exc:
            logger.warning("WEATHER METAR: Không lấy được từ AviationWeather.gov (%s).", exc)
            metrics["rows"] = 0
            return []

        if not records:
            metrics["rows"] = 0
            return []

        now_utc = datetime.now(timezone.utc)
        part_prefix = _hive_partition_prefix(S3_FOLDER_METAR, now_utc)
        ts_str = now_utc.strftime("%Y%m%d_%H%M%S_%f")[:-3]
        rel_key = f"{part_prefix}/metar_{ts_str}.json"
        saved = save_artifact(rel_key, json.dumps(records, ensure_ascii=False))
        metrics["rows"] = len(records)
        logger.info("METAR: Đã lưu %d bản tin thời tiết sân bay -> %s", len(records), saved)
        return records


def _load_adsbdb_cache() -> dict[str, dict[str, Any]]:
    cache_file = get_data_dir() / "cache" / "adsbdb_cache.json"
    if cache_file.is_file():
        try:
            data = json.loads(cache_file.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("aircraft", {})
                data.setdefault("callsigns", {})
                return data
        except Exception:
            pass
    return {"aircraft": {}, "callsigns": {}}


def _save_adsbdb_cache(cache: dict[str, dict[str, Any]]) -> None:
    cache_file = get_data_dir() / "cache" / "adsbdb_cache.json"
    cache_file.parent.mkdir(parents=True, exist_ok=True)
    cache_file.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")


def _lookup_adsbdb_item(kind: str, key: str) -> tuple[str, str, dict[str, Any] | None]:
    url = (
        ADSBDB_AIRCRAFT_URL.format(icao24=key)
        if kind == "aircraft"
        else ADSBDB_CALLSIGN_URL.format(callsign=key)
    )
    try:
        resp = requests.get(
            url,
            headers={"User-Agent": "FlightTrackerModernDataStack/3.0"},
            timeout=5,
        )
        if resp.status_code == 200:
            return kind, key, resp.json().get("response") or {}
    except RequestException:
        pass
    return kind, key, None


def _prioritize_states_for_enrichment(states_list: list[dict[str, Any]], limit: int) -> list[dict[str, Any]]:
    """Ưu tiên các chuyến bay có callsign hợp lệ và nằm gần khu vực Việt Nam / Đông Nam Á."""
    def score(row: dict[str, Any]) -> tuple[int, int, str]:
        lon = row.get("longitude") or 0.0
        lat = row.get("latitude") or 0.0
        in_vn_sea = 1 if (7.0 <= lat <= 24.5 and 101.0 <= lon <= 116.0) else 0
        has_cs = 1 if (row.get("callsign") and len(str(row["callsign"])) >= 4) else 0
        return (-in_vn_sea, -has_cs, str(row.get("icao24", "")))

    return sorted(states_list, key=score)[:limit]


def _load_latest_states() -> list[dict[str, Any]]:
    """Đọc snapshot states mới nhất từ Local Lake (cả Hive bronze/states và thư mục cũ) hoặc S3/LocalStack."""
    raw_dir = get_data_dir() / "raw"
    candidates: list[Path] = []
    for folder_name in (S3_FOLDER_STATES, "raw-flights-states"):
        folder = raw_dir / folder_name
        if folder.is_dir():
            candidates.extend(folder.rglob("states_*.json"))
    if candidates:
        latest = max(candidates, key=lambda p: p.name)
        try:
            return json.loads(latest.read_text(encoding="utf-8"))
        except Exception:
            pass

    backend = get_storage_backend()
    if backend in {"s3", "both"} or (backend == "localstack" and is_localstack_healthy()):
        bucket = os.getenv("S3_BUCKET_NAME", "").strip()
        if bucket:
            try:
                s3 = get_s3_client()
                objs = s3.list_objects_v2(Bucket=bucket, Prefix=f"{S3_FOLDER_STATES}/").get("Contents", [])
                json_objs = [o for o in objs if o["Key"].endswith(".json")]
                if json_objs:
                    newest_key = max(json_objs, key=lambda o: o["LastModified"])["Key"]
                    body = s3.get_object(Bucket=bucket, Key=newest_key)["Body"].read().decode("utf-8")
                    return json.loads(body)
            except Exception as exc:
                logger.warning("Không đọc được states mới nhất từ S3/LocalStack: %s", exc)
    return []


def _write_aircraft_reference_from_cache(cache: dict[str, dict[str, Any]]) -> None:
    """Xuất danh mục tàu bay chuẩn hóa từ cache ADSBdb vào reference-data/aircraft.csv."""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=AIRCRAFT_CSV_HEADERS)
    writer.writeheader()
    for icao24, info in sorted(cache.get("aircraft", {}).items()):
        if not isinstance(info, dict) or not info:
            continue
        writer.writerow(
            {
                "icao24": icao24.lower(),
                "registration": info.get("registration") or "",
                "manufacturerIcao": info.get("manufacturer_icao") or "",
                "manufacturerName": info.get("manufacturer") or "",
                "model": info.get("type") or "",
                "owner": info.get("registered_owner") or "",
                "operator": info.get("registered_owner") or "",
                "operatorIcao": info.get("registered_owner_operator_flag_code") or "",
                "built": info.get("built") or "",
                "categoryDescription": info.get("icao_type") or "",
            }
        )
    save_artifact(f"{S3_FOLDER_REFERENCE}/aircraft.csv", buf.getvalue())


def fetch_reference_datasets(force: bool = False) -> dict[str, str]:
    """Tải dữ liệu tham chiếu tĩnh từ OurAirports và OpenFlights vào Data Lake."""
    with track_stage("extract_reference", logger) as metrics:
        saved_map: dict[str, str] = {}
        ref_dir = get_data_dir() / "raw" / S3_FOLDER_REFERENCE
        backend = get_storage_backend()

        for filename, url in REFERENCE_URLS.items():
            local_file = ref_dir / filename
            if not force and local_file.is_file() and local_file.stat().st_size > 100:
                logger.info("REFERENCE: Tái sử dụng file đã có %s", local_file)
                saved_map[filename] = str(local_file)
                if backend in {"s3", "both"} or (backend == "localstack" and is_localstack_healthy()):
                    save_artifact(f"{S3_FOLDER_REFERENCE}/{filename}", local_file.read_bytes())
                continue

            logger.info("REFERENCE: Đang tải %s từ %s...", filename, url)
            try:
                resp = requests.get(url, timeout=45)
                resp.raise_for_status()
                res = save_artifact(f"{S3_FOLDER_REFERENCE}/{filename}", resp.content)
                saved_map[filename] = next(iter(res.values()))
            except Exception as exc:
                if _is_truthy(os.getenv("STRICT_EXTRACTOR"), default=False):
                    raise RuntimeError(f"Lỗi tải reference {filename}: {exc}") from exc
                logger.warning("Không tải được %s (%s).", filename, exc)

        cache = _load_adsbdb_cache()
        if not (ref_dir / "aircraft.csv").is_file() or force:
            _write_aircraft_reference_from_cache(cache)

        metrics["files"] = len(saved_map)
        return saved_map


def get_flight_journeys(
    token: str | None = None,
    latest_states: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Thu thập hành trình từ OpenSky flights/all và làm giàu qua ADSBdb (có cache)."""
    with track_stage("extract_journeys", logger) as metrics:
        journeys_by_icao: dict[str, dict[str, Any]] = {}
        now_ts = int(time.time())

        if token:
            begin_time = now_ts - 3600
            try:
                resp = requests.get(
                    API_URL_JOURNEYS,
                    params={"begin": begin_time, "end": now_ts},
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=30,
                )
                if resp.status_code == 200:
                    for item in resp.json() or []:
                        icao24 = str(item.get("icao24") or "").strip().lower()
                        if icao24:
                            journeys_by_icao[icao24] = item
                    logger.info("JOURNEYS: OpenSky trả về %d hành trình.", len(journeys_by_icao))
            except RequestException as exc:
                logger.warning("JOURNEYS: Lỗi OpenSky flights/all (%s), tiếp tục với ADSBdb.", exc)

        states = latest_states if latest_states is not None else _load_latest_states()
        max_lookups = int(os.getenv("ADSBDB_MAX_LOOKUPS", "100"))
        candidates = _prioritize_states_for_enrichment(states, limit=max_lookups)
        cache = _load_adsbdb_cache()

        tasks: list[tuple[str, str]] = []
        seen_cs: set[str] = set()
        seen_ac: set[str] = set()
        for row in candidates:
            icao24 = str(row.get("icao24") or "").strip().lower()
            callsign = str(row.get("callsign") or "").strip().upper()
            if icao24 and icao24 not in cache["aircraft"] and icao24 not in seen_ac:
                seen_ac.add(icao24)
                tasks.append(("aircraft", icao24))
            if callsign and len(callsign) >= 4 and callsign not in cache["callsigns"] and callsign not in seen_cs:
                seen_cs.add(callsign)
                tasks.append(("callsign", callsign))

        if tasks:
            logger.info("ADSBdb: Đang tra cứu %d thực thể mới (tàu bay & chặng bay)...", len(tasks))
            with ThreadPoolExecutor(max_workers=10) as pool:
                futures = [pool.submit(_lookup_adsbdb_item, kind, key) for kind, key in tasks]
                for fut in as_completed(futures):
                    kind, key, payload = fut.result()
                    if payload is None:
                        continue
                    if kind == "aircraft":
                        cache["aircraft"][key] = payload.get("aircraft") or {}
                    else:
                        cache["callsigns"][key] = payload.get("flightroute") or {}
            _save_adsbdb_cache(cache)

        _write_aircraft_reference_from_cache(cache)

        for row in states:
            icao24 = str(row.get("icao24") or "").strip().lower()
            callsign = str(row.get("callsign") or "").strip().upper()
            if not icao24 or icao24 in journeys_by_icao:
                continue
            route = cache["callsigns"].get(callsign)
            if not isinstance(route, dict) or not route:
                continue
            origin = route.get("origin") or {}
            dest = route.get("destination") or {}
            dep_icao = origin.get("icao_code")
            arr_icao = dest.get("icao_code")
            if dep_icao or arr_icao:
                journeys_by_icao[icao24] = {
                    "icao24": icao24,
                    "callsign": callsign,
                    "estDepartureAirport": dep_icao,
                    "estArrivalAirport": arr_icao,
                    "firstSeen": row.get("time_position") or now_ts,
                    "lastSeen": row.get("last_contact") or now_ts,
                    "source": "adsbdb",
                }

        journeys = list(journeys_by_icao.values())
        if not journeys:
            logger.info("JOURNEYS: Không có dữ liệu hành trình mới để lưu.")
            metrics["rows"] = 0
            return []

        now_utc = datetime.now(timezone.utc)
        part_prefix = _hive_partition_prefix(S3_FOLDER_JOURNEYS, now_utc)
        ts_str = now_utc.strftime("%Y%m%d_%H%M%S_%f")[:-3]
        rel_key = f"{part_prefix}/journeys_{ts_str}.json"
        saved = save_artifact(rel_key, json.dumps(journeys, ensure_ascii=False))
        metrics["rows"] = len(journeys)
        logger.info("JOURNEYS: Đã lưu %d hành trình -> %s", len(journeys), saved)
        return journeys


def cli_main(argv: list[str] | None = None) -> None:
    load_env_file()
    args = argv if argv is not None else sys.argv[1:]
    task = args[0].lower() if args else "all"
    force_ref = "--force" in args

    if task == "reference":
        fetch_reference_datasets(force=force_ref)
    elif task == "states":
        fetch_states_and_upload(token=get_opensky_token())
    elif task == "journeys":
        get_flight_journeys(token=get_opensky_token())
    elif task == "weather":
        fetch_weather_sigmet()
        fetch_weather_metar()
    elif task == "load":
        from warehouse_loader import load_all_to_duckdb, sync_to_snowflake

        fetch_reference_datasets(force=False)
        load_all_to_duckdb()
        if os.getenv("ENABLE_SNOWFLAKE_SYNC", "").lower() in {"1", "true", "yes"}:
            sync_to_snowflake()
    elif task == "all":
        token = get_opensky_token()
        fetch_reference_datasets(force=force_ref)
        states = fetch_states_and_upload(token=token)
        fetch_weather_sigmet()
        fetch_weather_metar()
        get_flight_journeys(token=token, latest_states=states)
    else:
        raise SystemExit(
            f"Tác vụ không hợp lệ: {task!r}. Vui lòng dùng 'states', 'journeys', 'weather', 'reference', 'load', hoặc 'all'."
        )


if __name__ == "__main__":
    cli_main()
