"""Aviation AI / ML Engine v3.2: Phase-Stratified Anomaly Detection & Real Trajectory ETA Model.

Không sử dụng dữ liệu sinh ngẫu nhiên (zero synthetic training):
- Anomaly Detection: IsolationForest phân tầng theo pha bay (Climbing / Cruising / Descending / Airborne)
  huấn luyện từ lịch sử thực tế trong TRANSFORMED.fct_flight_states + luật an toàn hàng không.
- ETA Prediction: Xây dựng các đoạn quỹ đạo liên tiếp theo từng flight_session_id,
  chia tập bằng GroupShuffleSplit (chống group leakage), đối sánh Baseline vs Ridge vs GradientBoosting
  theo MAE/RMSE/R² và chọn mô hình tốt nhất lưu artifact bằng joblib + bảng TRANSFORMED.ML_MODEL_METRICS.
"""

from __future__ import annotations

import json
import logging
import math
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb
import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingRegressor, IsolationForest
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import GroupShuffleSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
if str(EXTRACTOR_DIR) not in sys.path:
    sys.path.insert(0, str(EXTRACTOR_DIR))

from flight_extractor import get_data_dir, load_env_file  # noqa: E402
from observability import track_stage  # noqa: E402
from warehouse_loader import get_duckdb_path, get_snowflake_connection  # noqa: E402

logger = logging.getLogger("aviation_ml")

EMERGENCY_SQUAWKS = {
    "7500": "Squawk 7500 (Hijack Alert)",
    "7600": "Squawk 7600 (Radio Communication Failure)",
    "7700": "Squawk 7700 (General Emergency)",
}

PHASE_TO_CODE = {
    "On Ground": -1,
    "Airborne": 0,
    "Climbing": 1,
    "Cruising": 2,
    "Descending": 3,
}

ETA_FEATURES = ["velocity_kmh", "altitude_feet", "vertical_rate_mps", "phase_code", "ifr_flag"]


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(a)))


def _derive_flight_phase(df: pd.DataFrame) -> pd.Series:
    if "flight_phase" in df.columns and df["flight_phase"].notna().all():
        return df["flight_phase"].astype(str)
    on_ground = df.get("on_ground", pd.Series(False, index=df.index)).fillna(False).astype(bool)
    vrate = df.get("vertical_rate_mps", pd.Series(0.0, index=df.index)).fillna(0.0).astype(float)
    alt_ft = df.get("altitude_feet", pd.Series(0.0, index=df.index)).fillna(0.0).astype(float)
    return pd.Series(
        np.select(
            [on_ground, vrate >= 2.0, vrate <= -2.0, alt_ft >= 20000.0],
            ["On Ground", "Climbing", "Descending", "Cruising"],
            default="Airborne",
        ),
        index=df.index,
    )


def _prepare_anomaly_features(df: pd.DataFrame) -> np.ndarray:
    alt = df["altitude_feet"].fillna(0.0).astype(float)
    vel = df["velocity_kmh"].fillna(0.0).astype(float)
    vrate = df["vertical_rate_mps"].fillna(0.0).astype(float)
    ratio = alt / (vel + 50.0)
    return np.column_stack([alt.to_numpy(), vel.to_numpy(), vrate.to_numpy(), ratio.to_numpy()])


def _fit_phase_anomaly_models(
    airborne_current: pd.DataFrame,
    df_history: pd.DataFrame | None = None,
) -> dict[str, Pipeline]:
    """Huấn luyện IsolationForest riêng cho từng pha bay từ dữ liệu lịch sử thực tế."""
    models: dict[str, Pipeline] = {}
    hist_air = pd.DataFrame()
    if df_history is not None and not df_history.empty:
        hist_air = df_history[~df_history["on_ground"].fillna(False)].copy()
        if not hist_air.empty:
            hist_air["flight_phase"] = _derive_flight_phase(hist_air)

    for phase in ("Climbing", "Cruising", "Descending", "Airborne"):
        ref_df = pd.DataFrame()
        if not hist_air.empty:
            phase_hist = hist_air[hist_air["flight_phase"] == phase]
            if len(phase_hist) >= 15:
                ref_df = phase_hist
        if ref_df.empty:
            phase_curr = airborne_current[airborne_current["flight_phase"] == phase]
            if len(phase_curr) >= 10:
                ref_df = phase_curr

        if not ref_df.empty:
            pipe = Pipeline(
                [
                    ("scaler", StandardScaler()),
                    ("iso", IsolationForest(contamination=0.025, random_state=42)),
                ]
            )
            pipe.fit(_prepare_anomaly_features(ref_df))
            models[phase] = pipe
    return models


def detect_flight_anomalies_with_models(
    df_flights: pd.DataFrame,
    df_history: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, dict[str, Pipeline]]:
    """Phát hiện bất thường phân tầng theo pha bay kết hợp quy tắc an toàn hàng không."""
    cols = [
        "icao24",
        "callsign",
        "airline_name",
        "aircraft_model",
        "flight_phase",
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
        return pd.DataFrame(columns=cols), {}

    airborne = df_flights[~df_flights["on_ground"].fillna(False)].copy()
    if airborne.empty:
        return pd.DataFrame(columns=cols), {}

    airborne["altitude_feet"] = airborne["altitude_feet"].fillna(0.0).astype(float)
    airborne["velocity_kmh"] = airborne["velocity_kmh"].fillna(0.0).astype(float)
    airborne["vertical_rate_mps"] = airborne["vertical_rate_mps"].fillna(0.0).astype(float)
    airborne["flight_phase"] = _derive_flight_phase(airborne)

    phase_models = _fit_phase_anomaly_models(airborne, df_history=df_history)
    ml_flags = np.zeros(len(airborne), dtype=bool)
    ml_scores = np.zeros(len(airborne), dtype=float)

    X_curr = _prepare_anomaly_features(airborne)
    for phase, pipe in phase_models.items():
        mask = (airborne["flight_phase"] == phase).to_numpy()
        if not mask.any():
            continue
        X_sub = X_curr[mask]
        preds = pipe.predict(X_sub)
        scores = -pipe.decision_function(X_sub)
        ml_flags[mask] = preds == -1
        ml_scores[mask] = np.round(scores, 4)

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
            reasons.append(f"Phase-{row['flight_phase']} IsolationForest outlier (score={ml_scores[idx]:.3f})")

        is_anom = len(reasons) > 0
        final_flags.append(is_anom)
        reasons_list.append("; ".join(reasons) if reasons else "Normal")

    out = pd.DataFrame(
        {
            "icao24": airborne["icao24"].astype(str),
            "callsign": airborne["callsign"],
            "airline_name": airborne["airline_name"],
            "aircraft_model": airborne["aircraft_model"],
            "flight_phase": airborne["flight_phase"].astype(str),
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
    return out.sort_values(by=["is_anomaly", "anomaly_score"], ascending=[False, False]).reset_index(drop=True), phase_models


def detect_flight_anomalies(
    df_flights: pd.DataFrame,
    df_history: pd.DataFrame | None = None,
) -> pd.DataFrame:
    out, _ = detect_flight_anomalies_with_models(df_flights, df_history=df_history)
    return out


def build_trajectory_training_data(
    df_history: pd.DataFrame,
    df_weather: pd.DataFrame,
) -> pd.DataFrame:
    """Dựng tập huấn luyện vận tốc thực tế từ các đoạn quỹ đạo liên tiếp trong fct_flight_states."""
    if df_history.empty:
        return pd.DataFrame(columns=["flight_session_id", *ETA_FEATURES, "realized_speed_kmh"])

    air = df_history[
        (~df_history["on_ground"].fillna(False))
        & df_history["latitude"].notna()
        & df_history["longitude"].notna()
        & df_history["velocity_kmh"].notna()
        & df_history["observation_time"].notna()
        & df_history["flight_session_id"].notna()
    ].copy()
    if air.empty:
        return pd.DataFrame(columns=["flight_session_id", *ETA_FEATURES, "realized_speed_kmh"])

    air["observation_time"] = pd.to_datetime(air["observation_time"])
    air["flight_phase"] = _derive_flight_phase(air)
    air = air.sort_values(["flight_session_id", "observation_time"]).reset_index(drop=True)

    weather_map: dict[str, str] = {}
    if df_weather is not None and not df_weather.empty:
        weather_map = dict(
            zip(df_weather["airport_icao"].astype(str), df_weather["flight_category"].fillna("VFR").astype(str))
        )

    rows: list[dict[str, Any]] = []
    for sess_id, grp in air.groupby("flight_session_id", sort=False):
        if len(grp) < 2:
            continue
        recs = grp.to_dict("records")
        for i in range(len(recs) - 1):
            cur, nxt = recs[i], recs[i + 1]
            dt_min = (nxt["observation_time"] - cur["observation_time"]).total_seconds() / 60.0
            if dt_min < 0.25 or dt_min > 60.0:
                continue
            dist_km = haversine_km(float(cur["latitude"]), float(cur["longitude"]), float(nxt["latitude"]), float(nxt["longitude"]))
            if dist_km < 0.5:
                continue
            realized_speed = dist_km / (dt_min / 60.0)
            if not (120.0 <= realized_speed <= 1250.0):
                continue

            arr_icao = str(cur.get("arrival_airport_icao") or cur.get("arrival_icao") or "")
            flt_cat = weather_map.get(arr_icao, "VFR")
            ifr_flag = 1 if flt_cat in {"IFR", "LIFR", "MVFR"} else 0
            alt_ft = float(cur["altitude_feet"]) if pd.notna(cur.get("altitude_feet")) else 25000.0
            vrate = float(cur["vertical_rate_mps"]) if pd.notna(cur.get("vertical_rate_mps")) else 0.0
            vel = float(cur["velocity_kmh"])
            if vel < 80.0:
                continue

            rows.append(
                {
                    "flight_session_id": str(sess_id),
                    "velocity_kmh": vel,
                    "altitude_feet": alt_ft,
                    "vertical_rate_mps": vrate,
                    "phase_code": float(PHASE_TO_CODE.get(str(cur["flight_phase"]), 0)),
                    "ifr_flag": float(ifr_flag),
                    "realized_speed_kmh": round(realized_speed, 2),
                }
            )

    return pd.DataFrame(rows)


def train_and_select_eta_model(
    train_df: pd.DataFrame,
    data_source: str = "DUCKDB.TRANSFORMED.fct_flight_states",
) -> tuple[Any, str, pd.DataFrame]:
    """Đánh giá Baseline vs Ridge vs GradientBoosting theo GroupShuffleSplit (flight_session_id)."""
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    metric_cols = [
        "model_task",
        "model_name",
        "is_selected",
        "train_rows",
        "val_rows",
        "val_mae_kmh",
        "val_rmse_kmh",
        "val_r2",
        "data_source",
        "trained_at_utc",
    ]
    if train_df.empty or len(train_df) < 15 or train_df["flight_session_id"].nunique() < 3:
        fallback_metrics = pd.DataFrame(
            [
                {
                    "model_task": "eta_effective_speed",
                    "model_name": "physics_fallback",
                    "is_selected": True,
                    "train_rows": int(len(train_df)),
                    "val_rows": 0,
                    "val_mae_kmh": None,
                    "val_rmse_kmh": None,
                    "val_r2": None,
                    "data_source": "insufficient_history_physics_only",
                    "trained_at_utc": now_utc,
                }
            ],
            columns=metric_cols,
        )
        return None, "physics_fallback", fallback_metrics

    X = train_df[ETA_FEATURES].to_numpy(dtype=float)
    y = train_df["realized_speed_kmh"].to_numpy(dtype=float)
    groups = train_df["flight_session_id"].to_numpy()

    splitter = GroupShuffleSplit(n_splits=1, test_size=0.2, random_state=42)
    train_idx, val_idx = next(splitter.split(X, y, groups))
    X_tr, X_val = X[train_idx], X[val_idx]
    y_tr, y_val = y[train_idx], y[val_idx]

    candidates: dict[str, Any] = {
        "physics_baseline": None,
        "ridge_regression": Pipeline([("scaler", StandardScaler()), ("model", Ridge(alpha=1.0))]),
        "gradient_boosting": GradientBoostingRegressor(
            n_estimators=80, max_depth=3, learning_rate=0.08, random_state=42
        ),
    }

    records: list[dict[str, Any]] = []
    for name, est in candidates.items():
        if est is None:
            preds = X_val[:, 0]
        else:
            est.fit(X_tr, y_tr)
            preds = est.predict(X_val)

        mae = float(mean_absolute_error(y_val, preds))
        rmse = float(np.sqrt(mean_squared_error(y_val, preds)))
        r2 = float(r2_score(y_val, preds)) if len(y_val) >= 2 else 0.0
        records.append(
            {
                "model_task": "eta_effective_speed",
                "model_name": name,
                "is_selected": False,
                "train_rows": int(len(train_idx)),
                "val_rows": int(len(val_idx)),
                "val_mae_kmh": round(mae, 3),
                "val_rmse_kmh": round(rmse, 3),
                "val_r2": round(r2, 4),
                "data_source": data_source,
                "trained_at_utc": now_utc,
            }
        )

    best_idx = min(range(len(records)), key=lambda i: records[i]["val_mae_kmh"])
    best_name = str(records[best_idx]["model_name"])
    records[best_idx]["is_selected"] = True

    selected_model = candidates[best_name]
    if selected_model is not None:
        selected_model.fit(X, y)

    return selected_model, best_name, pd.DataFrame(records, columns=metric_cols)


def predict_flight_eta_with_metrics(
    df_flights: pd.DataFrame,
    df_weather: pd.DataFrame,
    df_history: pd.DataFrame | None = None,
    data_source: str = "DUCKDB.TRANSFORMED.fct_flight_states",
) -> tuple[pd.DataFrame, Any, pd.DataFrame]:
    """Dự đoán khoảng cách còn lại và ETA (UTC) bằng mô hình vận tốc học từ dữ liệu thật."""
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
        "model_used",
    ]
    train_df = (
        build_trajectory_training_data(df_history, df_weather)
        if df_history is not None and not df_history.empty
        else pd.DataFrame()
    )
    model, model_name, metrics_df = train_and_select_eta_model(train_df, data_source=data_source)

    if df_flights.empty:
        return pd.DataFrame(columns=cols), model, metrics_df

    routed = df_flights[
        (~df_flights["on_ground"].fillna(False))
        & df_flights["arrival_lat"].notna()
        & df_flights["arrival_lon"].notna()
        & (df_flights["velocity_kmh"].fillna(0) > 80.0)
    ].copy()
    if routed.empty:
        return pd.DataFrame(columns=cols), model, metrics_df

    routed["flight_phase"] = _derive_flight_phase(routed)

    weather_map: dict[str, str] = {}
    if df_weather is not None and not df_weather.empty:
        weather_map = dict(
            zip(df_weather["airport_icao"].astype(str), df_weather["flight_category"].fillna("VFR").astype(str))
        )

    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    rows: list[dict[str, Any]] = []
    for _, r in routed.iterrows():
        dist = haversine_km(
            float(r["latitude"]),
            float(r["longitude"]),
            float(r["arrival_lat"]),
            float(r["arrival_lon"]),
        )
        vel = float(r["velocity_kmh"])
        alt_ft = float(r["altitude_feet"] if pd.notna(r.get("altitude_feet")) else 25000.0)
        vrate = float(r["vertical_rate_mps"] if pd.notna(r.get("vertical_rate_mps")) else 0.0)
        phase_code = float(PHASE_TO_CODE.get(str(r["flight_phase"]), 0))
        arr_icao = str(r.get("arrival_icao") or "")
        flt_cat = weather_map.get(arr_icao, "VFR")
        ifr_flag = 1.0 if flt_cat in {"IFR", "LIFR", "MVFR"} else 0.0

        if model is not None:
            feat = np.array([[vel, alt_ft, vrate, phase_code, ifr_flag]], dtype=float)
            eff_speed = float(np.clip(model.predict(feat)[0], 220.0, 1100.0))
        else:
            eff_speed = float(np.clip(vel, 220.0, 1100.0))

        approach_buffer_min = 3.5 + (max(alt_ft, 0.0) / 8000.0) + (6.0 if ifr_flag else 0.0)
        eta_minutes = max(2.0, round((dist / eff_speed) * 60.0 + approach_buffer_min, 1))
        eta_utc = now_utc + timedelta(minutes=eta_minutes)

        rows.append(
            {
                "icao24": str(r["icao24"]),
                "callsign": r.get("callsign"),
                "departure_icao": r.get("departure_icao"),
                "arrival_icao": arr_icao or None,
                "remaining_distance_km": round(dist, 1),
                "current_speed_kmh": round(vel, 1),
                "dest_flight_category": flt_cat,
                "remaining_minutes": eta_minutes,
                "estimated_arrival_utc": eta_utc,
                "predicted_at_utc": now_utc,
                "model_used": model_name,
            }
        )

    return pd.DataFrame(rows).sort_values("remaining_minutes", ascending=True).reset_index(drop=True), model, metrics_df


def predict_flight_eta(
    df_flights: pd.DataFrame,
    df_weather: pd.DataFrame,
    df_history: pd.DataFrame | None = None,
) -> pd.DataFrame:
    etas, _, _ = predict_flight_eta_with_metrics(df_flights, df_weather, df_history=df_history)
    return etas


def _save_ml_artifacts(
    eta_model: Any,
    phase_models: dict[str, Pipeline],
    metrics_df: pd.DataFrame,
    anomalies_count: int,
    flagged_count: int,
) -> Path:
    models_dir = get_data_dir() / "models"
    models_dir.mkdir(parents=True, exist_ok=True)
    if eta_model is not None:
        joblib.dump(eta_model, models_dir / "eta_speed_model.joblib")
    joblib.dump(phase_models, models_dir / "anomaly_phase_models.joblib")

    registry = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "airborne_scored": anomalies_count,
        "anomalies_flagged": flagged_count,
        "phase_models": sorted(phase_models.keys()),
        "eta_metrics": metrics_df.assign(
            trained_at_utc=metrics_df["trained_at_utc"].astype(str)
        ).to_dict(orient="records"),
    }
    registry_path = models_dir / "ml_model_registry.json"
    registry_path.write_text(json.dumps(registry, indent=2, ensure_ascii=False), encoding="utf-8")
    return registry_path


def _write_ml_to_snowflake(
    anomalies: pd.DataFrame,
    etas: pd.DataFrame,
    metrics_df: pd.DataFrame,
) -> None:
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
                flight_phase STRING,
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
                    str(r.flight_phase),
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
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, TO_TIMESTAMP_NTZ(%s))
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
                predicted_at_utc TIMESTAMP_NTZ,
                model_used STRING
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
                    str(r.model_used),
                )
                for r in etas.itertuples(index=False)
            ]
            cur.executemany(
                """
                INSERT INTO FLIGHT_TRACKER_DB.TRANSFORMED.ML_FLIGHT_ETA
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, TO_TIMESTAMP_NTZ(%s), TO_TIMESTAMP_NTZ(%s), %s)
                """,
                eta_rows,
            )

        cur.execute(
            """
            CREATE OR REPLACE TABLE FLIGHT_TRACKER_DB.TRANSFORMED.ML_MODEL_METRICS (
                model_task STRING,
                model_name STRING,
                is_selected BOOLEAN,
                train_rows BIGINT,
                val_rows BIGINT,
                val_mae_kmh FLOAT,
                val_rmse_kmh FLOAT,
                val_r2 FLOAT,
                data_source STRING,
                trained_at_utc TIMESTAMP_NTZ
            )
            """
        )
        if not metrics_df.empty:
            m_rows = [
                (
                    str(r.model_task),
                    str(r.model_name),
                    bool(r.is_selected),
                    int(r.train_rows),
                    int(r.val_rows),
                    None if pd.isna(r.val_mae_kmh) else float(r.val_mae_kmh),
                    None if pd.isna(r.val_rmse_kmh) else float(r.val_rmse_kmh),
                    None if pd.isna(r.val_r2) else float(r.val_r2),
                    str(r.data_source),
                    r.trained_at_utc.strftime("%Y-%m-%d %H:%M:%S"),
                )
                for r in metrics_df.itertuples(index=False)
            ]
            cur.executemany(
                """
                INSERT INTO FLIGHT_TRACKER_DB.TRANSFORMED.ML_MODEL_METRICS
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, TO_TIMESTAMP_NTZ(%s))
                """,
                m_rows,
            )
        logger.info("SNOWFLAKE ML: Đã ghi %d anomaly scores, %d ETA predictions và %d model metrics.", len(anomalies), len(etas), len(metrics_df))
    finally:
        con.close()


def _load_snowflake_ml_history(limit_rows: int = 100000) -> pd.DataFrame:
    """Nạp lịch sử quỹ đạo đa ngày trực tiếp từ Real Cloud Snowflake (hữu ích cho CI/GitHub Actions)."""
    con = get_snowflake_connection()
    try:
        cur = con.cursor()
        cur.execute(
            f"""
            SELECT
                icao24, flight_session_id, arrival_airport_icao, observation_time,
                latitude, longitude, altitude_feet, velocity_kmh, vertical_rate_mps, on_ground
            FROM (
                SELECT
                    icao24, flight_session_id, arrival_airport_icao, observation_time,
                    latitude, longitude, altitude_feet, velocity_kmh, vertical_rate_mps, on_ground
                FROM FLIGHT_TRACKER_DB.TRANSFORMED.FCT_FLIGHT_STATES
                ORDER BY observation_time DESC
                LIMIT {int(limit_rows)}
            )
            ORDER BY flight_session_id, observation_time
            """
        )
        cols = [desc[0].lower() for desc in cur.description]
        rows = cur.fetchall()
        return pd.DataFrame(rows, columns=cols)
    finally:
        con.close()


def run_aviation_ml(duckdb_path: Path | None = None, sync_snowflake: bool = False) -> dict[str, Any]:
    """Chạy đầy đủ pipeline ML trên lịch sử thực tế và đồng bộ Snowflake nếu được bật."""
    with track_stage("aviation_ml", logger) as metrics:
        db_path = duckdb_path or get_duckdb_path()
        with duckdb.connect(str(db_path)) as con:
            con.execute("SET TimeZone = 'UTC'")
            df_flights = con.execute("SELECT * FROM TRANSFORMED.flights_enriched").df()
            try:
                df_history = con.execute(
                    """
                    SELECT
                        icao24, flight_session_id, arrival_airport_icao, observation_time,
                        latitude, longitude, altitude_feet, velocity_kmh, vertical_rate_mps, on_ground
                    FROM TRANSFORMED.fct_flight_states
                    ORDER BY flight_session_id, observation_time
                    """
                ).df()
            except Exception:
                df_history = pd.DataFrame()
            try:
                df_weather = con.execute("SELECT airport_icao, flight_category FROM TRANSFORMED.mart_airport_weather").df()
            except Exception:
                df_weather = pd.DataFrame(columns=["airport_icao", "flight_category"])

            data_source = "DUCKDB.TRANSFORMED.fct_flight_states"
            if sync_snowflake:
                try:
                    sf_history = _load_snowflake_ml_history()
                    if len(sf_history) >= len(df_history) and not sf_history.empty:
                        df_history = sf_history
                        data_source = "SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES"
                        logger.info("ML HISTORY: Sử dụng %d bản ghi lịch sử tích lũy từ Snowflake Cloud.", len(df_history))
                except Exception as exc:
                    logger.warning("Không đọc được lịch sử ML từ Snowflake (%s), dùng DuckDB.", exc)

            anomalies, phase_models = detect_flight_anomalies_with_models(df_flights, df_history=df_history)
            etas, eta_model, metrics_df = predict_flight_eta_with_metrics(
                df_flights, df_weather, df_history=df_history, data_source=data_source
            )

            for table_name, df_val in (
                ("ML_FLIGHT_ANOMALIES", anomalies),
                ("ML_FLIGHT_ETA", etas),
                ("ML_MODEL_METRICS", metrics_df),
            ):
                con.register("tmp_df", df_val)
                con.execute(f"CREATE OR REPLACE TABLE TRANSFORMED.{table_name} AS SELECT * FROM tmp_df")
                con.unregister("tmp_df")

        if sync_snowflake:
            _write_ml_to_snowflake(anomalies, etas, metrics_df)

        anom_flagged = int(anomalies["is_anomaly"].sum()) if not anomalies.empty else 0
        _save_ml_artifacts(eta_model, phase_models, metrics_df, len(anomalies), anom_flagged)
        selected_model = str(metrics_df.loc[metrics_df["is_selected"], "model_name"].iloc[0]) if not metrics_df.empty else "physics_fallback"
        summary = {
            "airborne_scored": len(anomalies),
            "anomalies_flagged": anom_flagged,
            "eta_predicted": len(etas),
            "selected_eta_model": selected_model,
        }
        metrics.update(summary)
        logger.info("AVIATION ML: %s", summary)
        return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    load_env_file()
    sync_sf = os.getenv("ENABLE_SNOWFLAKE_SYNC", "").lower() in {"1", "true", "yes"}
    run_aviation_ml(sync_snowflake=sync_sf)
