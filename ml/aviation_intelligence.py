"""Aviation AI / ML Engine: Phát hiện Bất thường Hành vi Bay & Dự đoán Thời gian Đến (ETA).

Đọc dữ liệu từ TRANSFORMED.flights_enriched & TRANSFORMED.mart_airport_weather (DuckDB),
huấn luyện/suy luận bằng scikit-learn và lưu kết quả vào:
- TRANSFORMED.ML_FLIGHT_ANOMALIES
- TRANSFORMED.ML_FLIGHT_ETA
trên cả Local DuckDB và Real Cloud Snowflake (khi sync_snowflake=True).
"""

from __future__ import annotations

import logging
import math
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor, IsolationForest
from sklearn.preprocessing import StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
if str(EXTRACTOR_DIR) not in sys.path:
    sys.path.insert(0, str(EXTRACTOR_DIR))

from flight_extractor import load_env_file  # noqa: E402
from observability import track_stage  # noqa: E402
from warehouse_loader import get_duckdb_path, get_snowflake_connection  # noqa: E402

logger = logging.getLogger("aviation_ml")

EMERGENCY_SQUAWKS = {
    "7500": "Squawk 7500 (Hijack Alert)",
    "7600": "Squawk 7600 (Radio Communication Failure)",
    "7700": "Squawk 7700 (General Emergency)",
}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


def detect_flight_anomalies(df_flights: pd.DataFrame) -> pd.DataFrame:
    """Kết hợp quy tắc an toàn hàng không + IsolationForest phát hiện hành vi bay bất thường."""
    cols = [
        "icao24",
        "callsign",
        "airline_name",
        "aircraft_model",
        "altitude_feet",
        "velocity_kmh",
        "vertical_rate_mps",
        "squawk",
        "anomaly_score",
        "is_anomaly",
        "anomaly_reason",
        "scored_at_utc",
    ]
    if df_flights.empty:
        return pd.DataFrame(columns=cols)

    airborne = df_flights[~df_flights["on_ground"].fillna(False)].copy()
    if airborne.empty:
        return pd.DataFrame(columns=cols)

    airborne["altitude_feet"] = airborne["altitude_feet"].fillna(0.0).astype(float)
    airborne["velocity_kmh"] = airborne["velocity_kmh"].fillna(0.0).astype(float)
    airborne["vertical_rate_mps"] = airborne["vertical_rate_mps"].fillna(0.0).astype(float)
    airborne["alt_speed_ratio"] = airborne["altitude_feet"] / (airborne["velocity_kmh"] + 50.0)

    ml_flags = np.zeros(len(airborne), dtype=bool)
    ml_scores = np.zeros(len(airborne), dtype=float)
    if len(airborne) >= 10:
        features = airborne[["altitude_feet", "velocity_kmh", "vertical_rate_mps", "alt_speed_ratio"]].to_numpy()
        scaled = StandardScaler().fit_transform(features)
        iso = IsolationForest(contamination=0.05, random_state=42)
        preds = iso.fit_predict(scaled)
        raw_scores = -iso.decision_function(scaled)
        ml_flags = preds == -1
        ml_scores = np.round(raw_scores, 4)

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    reasons_list: list[str] = []
    final_flags: list[bool] = []
    for idx, (_, row) in enumerate(airborne.iterrows()):
        reasons: list[str] = []
        sq = str(row.get("squawk") or "").strip()
        if sq in EMERGENCY_SQUAWKS:
            reasons.append(EMERGENCY_SQUAWKS[sq])
        if abs(float(row["vertical_rate_mps"])) > 22.0:
            reasons.append(f"Extreme vertical rate ({row['vertical_rate_mps']:.1f} m/s)")
        if float(row["altitude_feet"]) < 10000.0 and float(row["velocity_kmh"]) > 550.0:
            reasons.append("High speed below FL100 (>550 km/h)")
        if float(row["altitude_feet"]) > 20000.0 and 0.0 < float(row["velocity_kmh"]) < 320.0:
            reasons.append("Unusually low cruise speed (<320 km/h)")
        if bool(ml_flags[idx]):
            reasons.append(f"IsolationForest outlier (score={ml_scores[idx]:.3f})")

        is_anom = len(reasons) > 0
        final_flags.append(is_anom)
        reasons_list.append("; ".join(reasons) if reasons else "Normal")

    out = pd.DataFrame(
        {
            "icao24": airborne["icao24"].astype(str),
            "callsign": airborne["callsign"],
            "airline_name": airborne["airline_name"],
            "aircraft_model": airborne["aircraft_model"],
            "altitude_feet": airborne["altitude_feet"].round(1),
            "velocity_kmh": airborne["velocity_kmh"].round(1),
            "vertical_rate_mps": airborne["vertical_rate_mps"].round(2),
            "squawk": airborne["squawk"],
            "anomaly_score": ml_scores,
            "is_anomaly": final_flags,
            "anomaly_reason": reasons_list,
            "scored_at_utc": now_utc,
        }
    )
    return out.sort_values(by=["is_anomaly", "anomaly_score"], ascending=[False, False]).reset_index(drop=True)


def _train_eta_calibrator() -> GradientBoostingRegressor:
    """Huấn luyện regressor nhẹ hiệu chỉnh thời gian tiếp cận & hạ cánh theo độ cao/thời tiết."""
    rng = np.random.default_rng(42)
    n = 400
    dist_km = rng.uniform(20.0, 4000.0, n)
    speed_kmh = rng.uniform(280.0, 960.0, n)
    alt_ft = rng.uniform(1500.0, 42000.0, n)
    ifr_flag = rng.integers(0, 2, n)

    cruise_min = (dist_km / np.maximum(speed_kmh, 250.0)) * 60.0
    approach_buffer = 6.0 + (alt_ft / 4000.0) + (ifr_flag * 7.5)
    target_min = cruise_min + approach_buffer

    X = np.column_stack([dist_km, speed_kmh, alt_ft, ifr_flag])
    model = GradientBoostingRegressor(n_estimators=80, max_depth=3, random_state=42)
    model.fit(X, target_min)
    return model


def predict_flight_eta(df_flights: pd.DataFrame, df_weather: pd.DataFrame) -> pd.DataFrame:
    """Dự đoán khoảng cách còn lại và ETA (UTC) cho các chuyến bay có sân bay đến thực tế."""
    cols = [
        "icao24",
        "callsign",
        "departure_icao",
        "arrival_icao",
        "remaining_distance_km",
        "current_speed_kmh",
        "dest_flight_category",
        "remaining_minutes",
        "estimated_arrival_utc",
        "predicted_at_utc",
    ]
    if df_flights.empty:
        return pd.DataFrame(columns=cols)

    routed = df_flights[
        (~df_flights["on_ground"].fillna(False))
        & df_flights["arrival_lat"].notna()
        & df_flights["arrival_lon"].notna()
        & (df_flights["velocity_kmh"].fillna(0) > 80.0)
    ].copy()
    if routed.empty:
        return pd.DataFrame(columns=cols)

    weather_map: dict[str, str] = {}
    if not df_weather.empty:
        weather_map = dict(
            zip(df_weather["airport_icao"].astype(str), df_weather["flight_category"].fillna("VFR").astype(str))
        )

    model = _train_eta_calibrator()
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

    rows: list[dict[str, Any]] = []
    for _, r in routed.iterrows():
        dist = haversine_km(
            float(r["latitude"]),
            float(r["longitude"]),
            float(r["arrival_lat"]),
            float(r["arrival_lon"]),
        )
        speed = float(r["velocity_kmh"])
        alt_ft = float(r["altitude_feet"] if pd.notna(r["altitude_feet"]) else 25000.0)
        arr_icao = str(r["arrival_icao"] or "")
        flt_cat = weather_map.get(arr_icao, "VFR")
        ifr_flag = 1 if flt_cat in {"IFR", "LIFR", "MVFR"} else 0

        pred_min = float(model.predict(np.array([[dist, max(speed, 250.0), alt_ft, ifr_flag]]))[0])
        physics_min = (dist / max(speed, 250.0)) * 60.0 + (5.0 if ifr_flag else 2.0)
        blended_min = max(2.0, round(0.6 * physics_min + 0.4 * pred_min, 1))
        eta_utc = now_utc + timedelta(minutes=blended_min)

        rows.append(
            {
                "icao24": str(r["icao24"]),
                "callsign": r["callsign"],
                "departure_icao": r["departure_icao"],
                "arrival_icao": arr_icao or None,
                "remaining_distance_km": round(dist, 1),
                "current_speed_kmh": round(speed, 1),
                "dest_flight_category": flt_cat,
                "remaining_minutes": blended_min,
                "estimated_arrival_utc": eta_utc,
                "predicted_at_utc": now_utc,
            }
        )

    return pd.DataFrame(rows).sort_values("remaining_minutes", ascending=True).reset_index(drop=True)


def _write_ml_to_snowflake(anomalies: pd.DataFrame, etas: pd.DataFrame) -> None:
    con = get_snowflake_connection()
    try:
        cur = con.cursor()
        cur.execute("USE SCHEMA FLIGHT_TRACKER_DB.TRANSFORMED")

        cur.execute(
            """
            CREATE OR REPLACE TABLE FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ANOMALIES (
                icao24 STRING,
                callsign STRING,
                airline_name STRING,
                aircraft_model STRING,
                altitude_feet FLOAT,
                velocity_kmh FLOAT,
                vertical_rate_mps FLOAT,
                squawk STRING,
                anomaly_score FLOAT,
                is_anomaly BOOLEAN,
                anomaly_reason STRING,
                scored_at_utc TIMESTAMP_NTZ
            )
            """
        )
        if not anomalies.empty:
            anom_rows = [
                (
                    str(r.icao24),
                    None if pd.isna(r.callsign) else str(r.callsign),
                    None if pd.isna(r.airline_name) else str(r.airline_name),
                    None if pd.isna(r.aircraft_model) else str(r.aircraft_model),
                    float(r.altitude_feet),
                    float(r.velocity_kmh),
                    float(r.vertical_rate_mps),
                    None if pd.isna(r.squawk) else str(r.squawk),
                    float(r.anomaly_score),
                    bool(r.is_anomaly),
                    str(r.anomaly_reason),
                    r.scored_at_utc.strftime("%Y-%m-%d %H:%M:%S"),
                )
                for r in anomalies.itertuples(index=False)
            ]
            cur.executemany(
                """
                INSERT INTO FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ANOMALIES
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, TO_TIMESTAMP_NTZ(%s))
                """,
                anom_rows,
            )

        cur.execute(
            """
            CREATE OR REPLACE TABLE FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ETA (
                icao24 STRING,
                callsign STRING,
                departure_icao STRING,
                arrival_icao STRING,
                remaining_distance_km FLOAT,
                current_speed_kmh FLOAT,
                dest_flight_category STRING,
                remaining_minutes FLOAT,
                estimated_arrival_utc TIMESTAMP_NTZ,
                predicted_at_utc TIMESTAMP_NTZ
            )
            """
        )
        if not etas.empty:
            eta_rows = [
                (
                    str(r.icao24),
                    None if pd.isna(r.callsign) else str(r.callsign),
                    None if pd.isna(r.departure_icao) else str(r.departure_icao),
                    None if pd.isna(r.arrival_icao) else str(r.arrival_icao),
                    float(r.remaining_distance_km),
                    float(r.current_speed_kmh),
                    str(r.dest_flight_category),
                    float(r.remaining_minutes),
                    r.estimated_arrival_utc.strftime("%Y-%m-%d %H:%M:%S"),
                    r.predicted_at_utc.strftime("%Y-%m-%d %H:%M:%S"),
                )
                for r in etas.itertuples(index=False)
            ]
            cur.executemany(
                """
                INSERT INTO FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ETA
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, TO_TIMESTAMP_NTZ(%s), TO_TIMESTAMP_NTZ(%s))
                """,
                eta_rows,
            )
        logger.info("SNOWFLAKE ML: Đã ghi %d anomaly scores và %d ETA predictions.", len(anomalies), len(etas))
    finally:
        con.close()


def run_aviation_ml(duckdb_path: Path | None = None, sync_snowflake: bool = False) -> dict[str, int]:
    """Chạy đầy đủ pipeline ML trên DuckDB và đồng bộ Snowflake nếu được bật."""
    with track_stage("aviation_ml", logger) as metrics:
        db_path = duckdb_path or get_duckdb_path()
        with duckdb.connect(str(db_path)) as con:
            con.execute("SET TimeZone = 'UTC'")
            df_flights = con.execute("SELECT * FROM TRANSFORMED.flights_enriched").df()
            try:
                df_weather = con.execute("SELECT airport_icao, flight_category FROM TRANSFORMED.mart_airport_weather").df()
            except Exception:
                df_weather = pd.DataFrame(columns=["airport_icao", "flight_category"])

            anomalies = detect_flight_anomalies(df_flights)
            etas = predict_flight_eta(df_flights, df_weather)

            con.register("anom_df", anomalies)
            con.execute("CREATE OR REPLACE TABLE TRANSFORMED.ML_FLIGHT_ANOMALIES AS SELECT * FROM anom_df")
            con.unregister("anom_df")

            con.register("eta_df", etas)
            con.execute("CREATE OR REPLACE TABLE TRANSFORMED.ML_FLIGHT_ETA AS SELECT * FROM eta_df")
            con.unregister("eta_df")

        if sync_snowflake:
            _write_ml_to_snowflake(anomalies, etas)

        anom_flagged = int(anomalies["is_anomaly"].sum()) if not anomalies.empty else 0
        summary = {
            "airborne_scored": len(anomalies),
            "anomalies_flagged": anom_flagged,
            "eta_predicted": len(etas),
        }
        metrics.update(summary)
        logger.info("AVIATION ML: %s", summary)
        return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    load_env_file()
    sync_sf = os.getenv("ENABLE_SNOWFLAKE_SYNC", "").lower() in {"1", "true", "yes"}
    run_aviation_ml(sync_snowflake=sync_sf)
