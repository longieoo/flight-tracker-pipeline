# ✈️ Flight Tracker — Modern Data Stack (Geospatial Lakehouse & Aviation AI)

[![CI Quality, Coverage & dbt Validation](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml)
[![Publish dbt Docs & Data Observability](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml)
[![Scheduled Aviation ELT & Observability Snapshot](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/scheduled-elt.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/scheduled-elt.yml)

Hệ thống thu thập, lưu trữ, mô hình hóa **Star Schema + Incremental + SCD Type 2 + dbt Model Contracts**, phân tích giao cắt không gian 3D với thời tiết hàng không thực tế và dự báo AI/ML theo kiến trúc **Modern Data Stack (ELT)**.

Dự án được thiết kế theo nguyên tắc **Zero Vendor Lock-in ($0 bền vững)**:
* **Lõi mã nguồn mở chạy trọn đời ($0/tháng):** Python Extractor → Local / LocalStack S3 Parquet Lake → **DuckDB (UTC)** → **dbt Core** → **Aviation AI/ML** → **Streamlit Command Center** + **GitHub Actions & GitHub Pages**.
* **Cloud Data Warehouse mở rộng (Optional Dual-Sync):** Hỗ trợ đồng bộ trực tiếp lên **Snowflake Cloud** (`RSA Key-Pair Auth`, `PUT/COPY INTO`, `GEOGRAPHY` / `ST_INTERSECTS`, **Uber H3**) khi bật `ENABLE_SNOWFLAKE_SYNC=true`. Khi tắt hoặc hết trial, chỉ cần `ENABLE_SNOWFLAKE_SYNC=false` (hoặc `--no-snowflake`), toàn bộ pipeline, test, ML và dashboard vẫn hoạt động 100% trên DuckDB.

🌐 **Demo & Giám sát trực tuyến ($0 Cloud Hosting):**
* **Live Aviation Command Center (Streamlit Cloud):** https://flight-tracker-pipeline.streamlit.app
* **dbt Docs & Lineage Graph (GitHub Pages):** https://longieoo.github.io/flight-tracker-pipeline/
* **Data Observability Report (GitHub Pages):** https://longieoo.github.io/flight-tracker-pipeline/observability.html

---

## 1. Kiến trúc Tổng thể

```text
[Live Public Feeds]
  ├── OpenSky Network (ADS-B states/all, UTC, gắn cờ is_synthetic minh bạch)
  ├── AviationWeather.gov (Live International SIGMET GeoJSON + Live Airport METAR JSON)
  ├── ADSBdb API (Tàu bay & Chặng bay thật, persistent cache)
  └── OurAirports & OpenFlights (Dữ liệu tham chiếu tĩnh)
           │
           ▼
[1. Bronze Data Lake & Event Bus]
  ├── LocalStack Community AWS Emulator (:4566): S3 (Hive Parquet/JSON) -> S3 Event -> SQS (+ DLQ)
  └── Local Bronze Lake Fallback (./data/raw/bronze/dt=YYYY-MM-DD/hour=HH/)
           │
           ▼
[2. Idempotent Dual-Warehouse Loader] (extractor/warehouse_loader.py)
  ├── Local DuckDB (UTC chuẩn, SHA-256 _INGESTION_MANIFEST)
  └── Optional Cloud Snowflake (RSA Key-Pair Auth, FLIGHT_TRACKER_ROLE, PUT + COPY INTO)
           │
           ▼
[3. Cross-DB dbt Lakehouse] (flight_dbt/: local DuckDB | dev / dev_inline Snowflake)
  ├── Staging + Freshness: stg_flight_positions, stg_weather_sigmet, stg_weather_metar, ...
  ├── Intermediate:        int_flight_sessions (tách chuyến bay theo flight_session_id)
  ├── SCD Type 2 Snapshot: snap_aircraft (lịch sử thay đổi tàu bay)
  ├── Star Schema:         dim_aircraft, dim_airline, dim_airport, dim_date (Enforced Contract),
  │                        fct_flight_states (Incremental merge / delete+insert)
  └── Geospatial & Health: flights_enriched, flight_paths (theo session + ST_LENGTH),
                           fct_weather_alerts (3D Live SIGMET: Snowflake ST_INTERSECTS / DuckDB Ray-Casting),
                           mart_airport_weather (METAR + traffic),
                           mart_airspace_hexgrid (Snowflake Uber H3 / DuckDB Grid, Enforced Contract),
                           mart_pipeline_health (Data Observability, Enforced Contract)
           │
           ▼
[4. Aviation AI/ML Engine] (ml/aviation_intelligence.py)
  ├── ML_FLIGHT_ANOMALIES (IsolationForest + Aviation Safety Rules / Emergency Squawk)
  └── ML_FLIGHT_ETA       (Haversine + GradientBoostingRegressor + METAR destination adjustment)
           │
           ▼
[5. Serving, CI/CD & Observability]
  ├── Aviation Command Center (dashboard/app.py: chuyển đổi nóng DuckDB ⇄ Snowflake Cloud, hỗ trợ Streamlit Community Cloud)
  ├── GitHub Actions CI (.github/workflows/ci.yml): ruff + pytest --cov (85%) + dbt parse
  ├── GitHub Pages (.github/workflows/dbt-docs-pages.yml): dbt Docs Catalog + Observability HTML
  ├── Scheduled ELT (.github/workflows/scheduled-elt.yml): chạy mỗi 3 giờ (3 snapshots × 25s) & tự xuất bản Observability HTML lên GitHub Pages
  └── GitHub Codespaces (.devcontainer/devcontainer.json): mở & chạy ngay trên trình duyệt
```

---

## 2. Chạy Nhanh Toàn bộ Hệ thống

### A. Chạy Pure Open-Source (Local DuckDB — $0/tháng)
```powershell
python -m pip install -r requirements.txt
python run_pipeline.py --snapshots 2 --snapshot-delay 12 --no-snowflake
streamlit run dashboard/app.py
```

### B. Chạy với LocalStack Community S3/SQS & Đồng bộ Snowflake Cloud (Tùy chọn)
```powershell
# 1. (Tùy chọn) Bật LocalStack Community nếu Docker Desktop đang chạy
docker compose -f docker-compose.lakehouse.yaml up -d
python infra/provision_localstack.py

# 2. Chạy toàn bộ ELT + dbt + Aviation AI/ML & đồng bộ Snowflake Cloud
python run_pipeline.py --snapshots 3 --snapshot-delay 25 --sync-snowflake

# 3. Xem dbt Docs & Data Observability cục bộ
python scripts/bootstrap_ci_docs.py --out-dir _site
```

### C. Kiểm thử & Chất lượng Mã nguồn
```powershell
ruff check extractor ml dashboard infra scripts tests run_pipeline.py
pytest -v --cov=extractor --cov=ml --cov-report=term-missing
```

### D. Triển khai Public Dashboard miễn phí (Streamlit Community Cloud)
1. Chọn repository `longieoo/flight-tracker-pipeline`, branch `main`, main file `dashboard/app.py` (giao diện tự chọn `Snowflake Cloud` khi không có DuckDB local nhờ `st.secrets`).
2. Thêm các khóa Snowflake (`DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT`, `DBT_ENV_SECRET_SNOWFLAKE_USER`, `DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY`, `DBT_ENV_SECRET_SNOWFLAKE_ROLE`, `DBT_ENV_SECRET_SNOWFLAKE_WAREHOUSE`, `DBT_ENV_SECRET_SNOWFLAKE_DATABASE`, `DBT_ENV_SECRET_SNOWFLAKE_SCHEMA`) vào **App Settings → Secrets**.

---

## 3. Năng lực Nâng cao v3.5 (Cloud-History AI/ML, Auto-Published Observability, Enterprise Snowflake & Terraform)

* **Cloud-History Aviation AI/ML ([ml/aviation_intelligence.py](ml/aviation_intelligence.py)):**
  * Không sử dụng dữ liệu sinh giả lập: khi `--sync-snowflake` được bật, hệ thống nạp lịch sử tích lũy đa ngày trực tiếp từ `SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES` (đạt **3,538 đoạn quỹ đạo**, `R² > 0.90` với `GradientBoosting` & `Ridge`), chia tập chống rò rỉ nhóm bằng `GroupShuffleSplit(flight_session_id)`, đối sánh `physics_baseline` vs `ridge_regression` vs `gradient_boosting` (MAE/RMSE/R²), lưu artifact qua `joblib` và xuất bảng `TRANSFORMED.ML_MODEL_METRICS`.
  * Phát hiện bất thường **phân tầng theo pha bay** (`Climbing`, `Cruising`, `Descending`, `Airborne`) bằng `IsolationForest` kết hợp quy tắc an toàn hàng không.
* **Snowflake Enterprise FinOps, Governance & Dynamic Tables ([sql/snowflake_enterprise.sql](sql/snowflake_enterprise.sql)):**
  * **FinOps Resource Monitor (`FLIGHT_TRACKER_MONITOR`):** Giới hạn `20 credits/tháng`, cảnh báo tại `75%`, tự ngắt Warehouse tại `95%`/`100%`.
  * **Data Governance (`GOVERNANCE.DATA_DOMAIN`, `GOVERNANCE.DATA_TIER`):** Gắn Object Tags phân tầng Bronze/Gold trên các bảng nguồn & marts.
  * **Dynamic Table (`TRANSFORMED.DT_AIRSPACE_HOURLY_KPI`):** Tổng hợp lưu lượng không phận theo giờ UTC & quốc gia.
* **Auto-Published Observability & GitHub Pages:**
  * Mỗi lần chạy `scheduled-elt.yml` (mỗi 3 giờ) tự động đóng gói `dbt Docs` + `observability.html` (kèm bảng `ML_MODEL_METRICS`) và triển khai trực tiếp lên GitHub Pages.
* **Infrastructure as Code (Terraform):**
  * [infra/terraform/localstack/](infra/terraform/localstack/) — S3 Bucket, SQS + DLQ, S3 Event Notification & Secrets Manager trên LocalStack Community.
  * [infra/terraform/snowflake/](infra/terraform/snowflake/) — Warehouse, Resource Monitor, Database, Schemas, RBAC Role & Object Tags trên Snowflake Cloud.
* **Benchmark, Kiểm thử & Kiến trúc chi tiết:**
  * [docs/BENCHMARK_REPORT.md](docs/BENCHMARK_REPORT.md) — Benchmark định lượng DuckDB vs Snowflake (`python scripts/benchmark_warehouses.py`).
  * [docs/ARCHITECTURE_AND_DATA_DICTIONARY.md](docs/ARCHITECTURE_AND_DATA_DICTIONARY.md) — Sơ đồ Mermaid end-to-end & Data Dictionary đầy đủ.
  * **18 pytest unit/integration tests (~85% coverage)** + **55/55 dbt data & unit tests** ([unit_tests.yml](flight_dbt/models/intermediate/unit_tests.yml)) trên cả DuckDB & Snowflake.
  * Cụm Docker (`LocalStack Community 3.8.1 + Apache Airflow 2.10.5 Celery UI :8081`): `docker compose -f airflow/docker-compose.yaml up -d --build`.

---

## 4. Giao diện & Báo cáo Thực tế

### Radar Live, Đường bay Verified Arc & Cảnh báo Thời tiết 3D SIGMET
![Radar Live & Live SIGMET Map](docs/assets/radar_sigmet.jpg)

### Data Observability Report, Enforced Contracts & Aviation ML Comparison
![Data Observability & ML Metrics](docs/assets/observability_report.png)
