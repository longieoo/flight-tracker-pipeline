"""Aviation Command Center v3.0 — Dual-Warehouse (Local DuckDB ⇄ Real Cloud Snowflake)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pydeck as pdk
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXTRACTOR_DIR = PROJECT_ROOT / "extractor"
if str(EXTRACTOR_DIR) not in sys.path:
    sys.path.insert(0, str(EXTRACTOR_DIR))

from flight_extractor import get_data_dir, is_localstack_healthy, load_env_file  # noqa: E402
from warehouse_loader import get_duckdb_path, get_snowflake_connection  # noqa: E402

load_env_file()


def _hydrate_env_from_streamlit_secrets() -> None:
    """Nạp secrets từ Streamlit Community Cloud vào os.environ nếu chưa được cấu hình."""
    try:
        items = list(st.secrets.items())
    except Exception:
        return
    for key, val in items:
        if isinstance(val, str) and val.strip():
            os.environ.setdefault(str(key), val.strip())


_hydrate_env_from_streamlit_secrets()


def _has_snowflake_config() -> bool:
    return bool(
        os.getenv("DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT", "").strip()
        and (
            os.getenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY_PATH", "").strip()
            or os.getenv("DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY", "").strip()
        )
    )


@st.cache_data(ttl=30, show_spinner=False)
def query_warehouse(source_mode: str, sql: str) -> pd.DataFrame:
    """Thực thi truy vấn an toàn (kết nối ngắn hạn) trên DuckDB hoặc Snowflake, chuẩn hóa tên cột lowercase."""
    if source_mode.startswith("Snowflake"):
        con = get_snowflake_connection()
        try:
            cur = con.cursor()
            cur.execute(sql)
            cols = [desc[0].lower() for desc in cur.description]
            rows = cur.fetchall()
            return pd.DataFrame(rows, columns=cols)
        finally:
            con.close()
    else:
        db_path = get_duckdb_path()
        with duckdb.connect(str(db_path), read_only=True) as con:
            con.execute("SET TimeZone = 'UTC'")
            df = con.execute(sql).df()
            df.columns = [c.lower() for c in df.columns]
            return df


def _safe_query(source_mode: str, sql: str) -> pd.DataFrame:
    try:
        return query_warehouse(source_mode, sql)
    except Exception:
        return pd.DataFrame()


def _severity_rgba(severity: str) -> list[int]:
    return {
        "CRITICAL": [220, 38, 38, 105],
        "HIGH": [249, 115, 22, 90],
        "MEDIUM": [234, 179, 8, 70],
        "LOW": [59, 130, 246, 55],
    }.get(str(severity).upper(), [234, 179, 8, 70])


def _metar_rgba(flt_cat: str) -> list[int]:
    return {
        "VFR": [16, 185, 129, 210],
        "MVFR": [59, 130, 246, 220],
        "IFR": [249, 115, 22, 230],
        "LIFR": [220, 38, 38, 240],
    }.get(str(flt_cat).upper(), [148, 163, 184, 200])


def _flight_rgba(row: pd.Series, alert_icaos: set[str], anom_icaos: set[str]) -> list[int]:
    icao = str(row["icao24"])
    if icao in anom_icaos:
        return [217, 70, 239, 250]  # Tím nổi bật cho ML Anomaly
    if icao in alert_icaos:
        return [239, 68, 68, 245]  # Đỏ cho giao cắt thời tiết SIGMET
    if bool(row["on_ground"]):
        return [16, 185, 129, 190]
    alt = float(row["altitude_feet"] or 0.0)
    if alt >= 30000:
        return [56, 189, 248, 220]
    if alt >= 15000:
        return [99, 102, 241, 220]
    return [245, 158, 11, 220]


def _allow_ui_pipeline_trigger(db_path: Path) -> bool:
    """Chặn nút chạy subprocess trên Streamlit Cloud công khai; chỉ bật khi chạy local hoặc set ENABLE_UI_PIPELINE_TRIGGER=true."""
    override = os.getenv("ENABLE_UI_PIPELINE_TRIGGER", "").strip().lower()
    if override in {"1", "true", "yes"}:
        return True
    if override in {"0", "false", "no"}:
        return False
    if os.getenv("STREAMLIT_SHARING_MODE") or str(PROJECT_ROOT).startswith("/mount/src"):
        return False
    return db_path.is_file()


def main() -> None:
    st.set_page_config(
        page_title="Aviation Command Center - Modern Data Stack v4.0",
        page_icon="✈️",
        layout="wide",
    )

    st.title("✈️ Aviation Geospatial Lakehouse & AI Command Center")
    st.caption(
        "OpenSky + AviationWeather (Live ISIGMET & METAR) + ADSBdb → LocalStack S3/SQS → DuckDB & Snowflake Cloud → dbt (Contracts + Incremental + SCD2 + H3) → Real Historical AI/ML"
    )

    db_path = get_duckdb_path()
    sf_available = _has_snowflake_config()
    mode_options = ["Local DuckDB (UTC)"]
    if sf_available:
        mode_options.append(f"Snowflake Cloud ({os.getenv('DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT')})")

    default_idx = 1 if (not db_path.is_file() and sf_available) else 0

    with st.sidebar:
        st.header("🗄️ Kho Dữ liệu Đang Kết nối")
        source_mode = st.radio("Chọn Warehouse phục vụ UI:", mode_options, index=default_idx)

        st.divider()
        st.header("⚡ Điều phối Pipeline")
        if _allow_ui_pipeline_trigger(db_path):
            sync_sf_btn = st.checkbox("Đồng bộ lên Snowflake Cloud khi cập nhật", value=False, disabled=not sf_available)
            if st.button("🔄 Cập nhật Pipeline Live ngay", use_container_width=True, type="primary"):
                cmd = [sys.executable, str(PROJECT_ROOT / "run_pipeline.py"), "--snapshots", "1", "--skip-dbt-test"]
                if sync_sf_btn:
                    cmd.append("--sync-snowflake")
                else:
                    cmd.append("--no-snowflake")
                with st.spinner("Đang thu thập dữ liệu live, chạy dbt & Aviation AI..."):
                    proc = subprocess.run(cmd, cwd=str(PROJECT_ROOT), capture_output=True, text=True)
                if proc.returncode == 0:
                    query_warehouse.clear()
                    st.success("Cập nhật thành công!")
                    st.rerun()
                else:
                    st.error(f"Lỗi pipeline:\n{proc.stderr[-800:]}")
        else:
            st.info(
                "Chế độ Read-Only Cloud Serving: dữ liệu được GitHub Actions Scheduled ELT tự động cập nhật mỗi 3 giờ lên Snowflake Cloud."
            )

        st.divider()
        st.header("🗺️ Lớp Bản đồ Không gian")
        show_weather = st.checkbox("Vùng Thời tiết Live SIGMET (Polygon)", value=True)
        show_metar = st.checkbox("Thời tiết Sân bay Live METAR", value=True)
        show_flights = st.checkbox("Vị trí Máy bay & Cảnh báo AI/SIGMET", value=True)
        show_paths = st.checkbox("Đường bay theo Chuyến (Sessionized)", value=True)
        show_arcs = st.checkbox("Chặng bay Đi → Đến (Verified Arc)", value=False)
        show_heatmap = st.checkbox("Bản đồ Mật độ Không lưu (Heatmap)", value=False)

    if source_mode.startswith("Local") and not db_path.is_file():
        st.warning("Chưa tìm thấy DuckDB warehouse. Hãy chạy `python run_pipeline.py --snapshots 2`.")
        return

    flights_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.flights_enriched")
    paths_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.flight_paths")
    alerts_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.fct_weather_alerts")
    sigmet_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.stg_weather_sigmet")
    metar_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.mart_airport_weather")
    anom_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.ML_FLIGHT_ANOMALIES")
    eta_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.ML_FLIGHT_ETA")
    hex_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.mart_airspace_hexgrid")

    if flights_df.empty:
        st.info("Chưa có dữ liệu trong kho đã chọn. Hãy bấm **Cập nhật Pipeline Live ngay**.")
        return

    alert_map = (
        alerts_df.groupby("icao24")["zone_name"].apply(lambda s: " | ".join(s)).to_dict()
        if not alerts_df.empty
        else {}
    )
    alert_icaos = set(alert_map.keys())
    anom_flagged_df = anom_df[anom_df["is_anomaly"] == True] if not anom_df.empty else pd.DataFrame()  # noqa: E712
    anom_map = (
        dict(zip(anom_flagged_df["icao24"], anom_flagged_df["anomaly_reason"]))
        if not anom_flagged_df.empty
        else {}
    )
    anom_icaos = set(anom_map.keys())

    with st.sidebar:
        st.divider()
        st.header("🔎 Bộ lọc Radar")
        countries = ["Tất cả"] + sorted(flights_df["origin_country"].dropna().unique().tolist())
        selected_country = st.selectbox("Quốc gia đăng ký", countries)
        phases = ["Tất cả"] + sorted(flights_df["flight_phase"].dropna().unique().tolist())
        selected_phase = st.selectbox("Giai đoạn bay", phases)
        min_alt = st.slider("Độ cao tối thiểu (ft)", 0, 45000, 0, step=1000)
        only_flagged = st.checkbox("Chỉ hiện máy bay cảnh báo (SIGMET / AI Anomaly)", value=False)

    filtered = flights_df.copy()
    if selected_country != "Tất cả":
        filtered = filtered[filtered["origin_country"] == selected_country]
    if selected_phase != "Tất cả":
        filtered = filtered[filtered["flight_phase"] == selected_phase]
    if min_alt > 0:
        filtered = filtered[filtered["altitude_feet"].fillna(0) >= min_alt]
    if only_flagged:
        filtered = filtered[filtered["icao24"].isin(alert_icaos | anom_icaos)]

    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Chuyến bay", f"{len(filtered):,}")
    c2.metric("Đang bay", f"{int((~filtered['on_ground'].fillna(False)).sum()):,}")
    c3.metric("Đường bay phiên", f"{len(paths_df):,}")
    c4.metric("SIGMET Alerts", f"{len(alerts_df):,}")
    c5.metric("AI Anomalies", f"{len(anom_flagged_df):,}")
    c6.metric("ETA Dự báo", f"{len(eta_df):,}")

    tab_map, tab_ai, tab_olap, tab_ops = st.tabs(
        [
            "🗺️ Radar Live & Thời tiết SIGMET",
            "🤖 Aviation AI/ML (Anomaly & ETA)",
            "📊 Star Schema OLAP & METAR",
            "⚙️ Modern Data Stack Control Plane",
        ]
    )

    with tab_map:
        layers: list[pdk.Layer] = []

        if show_weather and not sigmet_df.empty:
            poly_records = []
            for _, z in sigmet_df.iterrows():
                try:
                    geom = json.loads(z["polygon_geojson"])
                    coords = geom.get("coordinates") or []
                    if not coords:
                        continue
                    poly_records.append(
                        {
                            "callsign_disp": f"SIGMET {z['fir_id']}",
                            "icao24": z["sigmet_id"],
                            "airline_disp": f"Loại nguy hiểm: {z['hazard']} ({z['severity']})",
                            "model_disp": z.get("qualifier") or "N/A",
                            "route_disp": f"Độ cao: {int(z['base_ft']):,} - {int(z['top_ft']):,} ft",
                            "alt_disp": f"{int(z['base_ft']):,} ft",
                            "vel_disp": f"{int(z['top_ft']):,} ft",
                            "weather_alert": f"Hiệu lực tới {z.get('valid_to', '')}",
                            "polygon": coords[0],
                            "fill_color": _severity_rgba(z["severity"]),
                        }
                    )
                except Exception:
                    continue
            if poly_records:
                layers.append(
                    pdk.Layer(
                        "PolygonLayer",
                        data=poly_records,
                        get_polygon="polygon",
                        get_fill_color="fill_color",
                        get_line_color=[220, 38, 38, 200],
                        line_width_min_pixels=2,
                        stroked=True,
                        filled=True,
                        pickable=True,
                    )
                )

        if show_heatmap and not filtered.empty:
            layers.append(
                pdk.Layer(
                    "HeatmapLayer",
                    data=filtered[["longitude", "latitude", "velocity_kmh"]].fillna(1),
                    get_position="[longitude, latitude]",
                    get_weight="velocity_kmh",
                    radius_pixels=45,
                )
            )

        if show_paths and not paths_df.empty:
            active_icaos = set(filtered["icao24"].tolist())
            sub_paths = paths_df[paths_df["icao24"].isin(active_icaos)]
            path_records = [
                {
                    "icao24": r["icao24"],
                    "callsign": r["callsign"] or r["icao24"],
                    "path": json.loads(r["coordinates_json"]),
                }
                for _, r in sub_paths.iterrows()
                if r.get("coordinates_json")
            ]
            if path_records:
                layers.append(
                    pdk.Layer(
                        "PathLayer",
                        data=path_records,
                        get_path="path",
                        get_color=[14, 165, 233, 210],
                        width_scale=20,
                        width_min_pixels=2,
                    )
                )

        if show_arcs and not filtered.empty:
            arc_df = filtered[filtered["route_status"] == "verified_route"].dropna(
                subset=["departure_lon", "departure_lat", "arrival_lon", "arrival_lat"]
            )
            if not arc_df.empty:
                layers.append(
                    pdk.Layer(
                        "ArcLayer",
                        data=arc_df,
                        get_source_position="[departure_lon, departure_lat]",
                        get_target_position="[arrival_lon, arrival_lat]",
                        get_source_color=[16, 185, 129, 150],
                        get_target_color=[249, 115, 22, 170],
                        get_width=2,
                    )
                )

        if show_metar and not metar_df.empty:
            m_pts = metar_df.dropna(subset=["latitude_deg", "longitude_deg"]).copy()
            if not m_pts.empty:
                m_pts["fill_color"] = m_pts["flight_category"].map(_metar_rgba)
                m_pts["callsign_disp"] = "METAR " + m_pts["airport_icao"].astype(str)
                m_pts["icao24"] = m_pts["airport_name"].fillna("")
                m_pts["airline_disp"] = "Flight Cat: " + m_pts["flight_category"].fillna("N/A")
                m_pts["model_disp"] = "Nhiệt độ: " + m_pts["temp_c"].fillna(0).round(1).astype(str) + "°C"
                m_pts["route_disp"] = "Gió: " + m_pts["wind_speed_kt"].fillna(0).astype(int).astype(str) + " kt"
                m_pts["alt_disp"] = "Tầm nhìn: " + m_pts["visibility_raw"].fillna("N/A").astype(str)
                m_pts["vel_disp"] = "Traffic: " + m_pts["total_tracked_traffic"].fillna(0).astype(int).astype(str)
                m_pts["weather_alert"] = m_pts["raw_metar"].fillna("")
                layers.append(
                    pdk.Layer(
                        "ScatterplotLayer",
                        data=m_pts,
                        get_position="[longitude_deg, latitude_deg]",
                        get_fill_color="fill_color",
                        get_line_color=[15, 23, 42, 240],
                        line_width_min_pixels=2,
                        stroked=True,
                        get_radius=18000,
                        radius_min_pixels=6,
                        radius_max_pixels=12,
                        pickable=True,
                    )
                )

        if show_flights and not filtered.empty:
            pts = filtered.copy()
            pts["fill_color"] = pts.apply(lambda r: _flight_rgba(r, alert_icaos, anom_icaos), axis=1)
            pts["callsign_disp"] = pts["callsign"].fillna("(N/A)")
            pts["airline_disp"] = pts["airline_name"].fillna(pts["airline_icao_code"].fillna("Chưa rõ"))
            pts["model_disp"] = pts["aircraft_model"].fillna("Chưa rõ")
            pts["route_disp"] = pts.apply(
                lambda r: (
                    f"{r['departure_icao']} → {r['arrival_icao']}"
                    if pd.notna(r.get("departure_icao")) and pd.notna(r.get("arrival_icao"))
                    else "Chưa gán chặng"
                ),
                axis=1,
            )
            pts["alt_disp"] = pts["altitude_feet"].fillna(0).round(0).astype(int).astype(str) + " ft"
            pts["vel_disp"] = pts["velocity_kmh"].fillna(0).round(0).astype(int).astype(str) + " km/h"
            pts["weather_alert"] = pts["icao24"].map(
                lambda x: " | ".join(filter(None, [alert_map.get(x), anom_map.get(x)])) or "Bình thường"
            )
            layers.append(
                pdk.Layer(
                    "ScatterplotLayer",
                    data=pts,
                    get_position="[longitude, latitude]",
                    get_fill_color="fill_color",
                    get_line_color=[255, 255, 255, 220],
                    line_width_min_pixels=1,
                    stroked=True,
                    get_radius=12000,
                    radius_min_pixels=4,
                    radius_max_pixels=14,
                    pickable=True,
                )
            )

        center_lat = float(filtered["latitude"].median()) if not filtered.empty else 16.0
        center_lon = float(filtered["longitude"].median()) if not filtered.empty else 107.0

        deck = pdk.Deck(
            map_style=None,
            initial_view_state=pdk.ViewState(latitude=center_lat, longitude=center_lon, zoom=4.3, pitch=20),
            layers=layers,
            tooltip={
                "html": (
                    "<b>{callsign_disp}</b> ({icao24})<br/>"
                    "<b>Thông tin:</b> {airline_disp}<br/>"
                    "<b>Chi tiết:</b> {model_disp}<br/>"
                    "<b>Chặng / Phạm vi:</b> {route_disp}<br/>"
                    "<b>Chỉ số:</b> {alt_disp} | {vel_disp}<br/>"
                    "<b>Cảnh báo / METAR:</b> {weather_alert}"
                ),
                "style": {"backgroundColor": "#0f172a", "color": "#f8fafc", "fontSize": "12px", "maxWidth": "380px"},
            },
        )
        st.pydeck_chart(deck, use_container_width=True)

        st.subheader("⚠️ Chuyến bay Giao cắt Vùng Thời tiết Nguy hiểm Thực tế (3D SIGMET)")
        if alerts_df.empty:
            st.success("Hiện không có chuyến bay nào trong vùng lọc cắt qua vùng thời tiết SIGMET.")
        else:
            st.dataframe(alerts_df, use_container_width=True, hide_index=True)

    with tab_ai:
        col_ai1, col_ai2 = st.columns(2)
        with col_ai1:
            st.subheader("🚨 Phát hiện Bất thường theo Pha Bay (IsolationForest + Safety Rules)")
            if anom_df.empty:
                st.info("Chưa có dữ liệu anomaly.")
            else:
                st.caption(f"Đã chấm điểm {len(anom_df):,} chuyến bay trên không; phát hiện {len(anom_flagged_df):,} bất thường.")
                st.dataframe(anom_df.head(50), use_container_width=True, hide_index=True)

        with col_ai2:
            st.subheader("⏱️ Dự đoán ETA từ Lịch sử Quỹ đạo & METAR")
            if eta_df.empty:
                st.info("Chưa có chuyến bay nào có sân bay đích thực tế để dự báo ETA.")
            else:
                st.dataframe(eta_df.head(50), use_container_width=True, hide_index=True)

        st.subheader("🧪 Model Registry & Grouped Validation Benchmark (`TRANSFORMED.ML_MODEL_METRICS`)")
        ml_metrics_df = _safe_query(
            source_mode,
            """
            SELECT model_task, model_name, is_selected, train_rows, val_rows,
                   val_mae_kmh, val_rmse_kmh, val_r2, data_source, trained_at_utc
            FROM TRANSFORMED.ML_MODEL_METRICS
            ORDER BY is_selected DESC, val_mae_kmh ASC
            """,
        )
        if not ml_metrics_df.empty:
            st.dataframe(ml_metrics_df, use_container_width=True, hide_index=True)
        else:
            st.info("Chưa có bảng ML_MODEL_METRICS — bấm 'Cập nhật Pipeline Live ngay' hoặc chạy `python ml/aviation_intelligence.py`.")

    with tab_olap:
        col_a, col_b = st.columns(2)
        with col_a:
            st.subheader("Top Hãng hàng không theo số chuyến bay")
            airline_stats = _safe_query(
                source_mode,
                """
                SELECT
                    COALESCE(al.airline_name, fe.airline_icao_code, 'Không xác định') AS hang_bay,
                    COUNT(*) AS so_chuyen_bay
                FROM TRANSFORMED.flights_enriched fe
                LEFT JOIN TRANSFORMED.dim_airline al ON fe.airline_icao_code = al.icao_code
                GROUP BY 1
                ORDER BY 2 DESC
                LIMIT 12
                """,
            )
            if not airline_stats.empty:
                st.bar_chart(airline_stats.set_index("hang_bay")["so_chuyen_bay"])

        with col_b:
            st.subheader("Mật độ Không lưu theo Lưới Không gian (H3 / Grid)")
            if not hex_df.empty:
                st.dataframe(hex_df.sort_values("flight_count", ascending=False).head(15), use_container_width=True, hide_index=True)

        st.subheader("🌦️ Thời tiết Sân bay Hub Thực tế (METAR) & Lưu lượng Khai thác")
        if not metar_df.empty:
            st.dataframe(metar_df.sort_values("total_tracked_traffic", ascending=False), use_container_width=True, hide_index=True)

    with tab_ops:
        c_infra1, c_infra2, c_infra3 = st.columns(3)
        c_infra1.metric("LocalStack (:4566)", "Online" if is_localstack_healthy() else "Fallback Local")
        c_infra2.metric("Snowflake Cloud", os.getenv("DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT", "Chưa cấu hình") if sf_available else "Chưa cấu hình")
        c_infra3.metric("dbt Lineage Docs", "Sẵn sàng" if (PROJECT_ROOT / "flight_dbt" / "target" / "index.html").is_file() else "Chưa build")

        st.subheader("🩺 Data Observability (`TRANSFORMED.mart_pipeline_health`)")
        health_df = _safe_query(source_mode, "SELECT * FROM TRANSFORMED.mart_pipeline_health LIMIT 1")
        if not health_df.empty:
            st.dataframe(health_df, use_container_width=True, hide_index=True)

        st.subheader("📈 Telemetry các Giai đoạn Pipeline (`data/metrics/pipeline_runs.jsonl`)")
        metrics_file = get_data_dir() / "metrics" / "pipeline_runs.jsonl"
        if metrics_file.is_file():
            records = [json.loads(ln) for ln in metrics_file.read_text(encoding="utf-8").splitlines() if ln.strip()]
            st.dataframe(pd.DataFrame(records[-30:][::-1]), use_container_width=True, hide_index=True)

        st.subheader("🧾 Lịch sử Nạp Tăng trưởng (`RAW._INGESTION_MANIFEST`)")
        manifest_df = _safe_query(
            source_mode,
            "SELECT file_key, target_table, record_count, ingested_at FROM RAW._INGESTION_MANIFEST ORDER BY ingested_at DESC LIMIT 40",
        )
        if not manifest_df.empty:
            st.dataframe(manifest_df, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()
