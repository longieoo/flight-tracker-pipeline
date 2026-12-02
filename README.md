# ✈️ Flight Tracker — Modern Data Stack (Geospatial Lakehouse & Aviation AI)

[![CI Quality, Coverage & dbt Validation](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml)
[![Publish dbt Docs & Data Observability](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml)

Hệ thống thu thập, lưu trữ, mô hình hóa **Star Schema + Incremental + SCD Type 2 + dbt Model Contracts**, phân tích giao cắt không gian 3D với thời tiết hàng không thực tế và dự báo AI/ML theo kiến trúc **Modern Data Stack (ELT)**.

Dự án được thiết kế theo nguyên tắc **Zero Vendor Lock-in ($0 bền vững)**:
* **Lõi mã nguồn mở chạy trọn đời ($0/tháng):** Python Extractor → Local / LocalStack S3 Parquet Lake → **DuckDB (UTC)** → **dbt Core** → **Aviation AI/ML** → **Streamlit Command Center** + **GitHub Actions & GitHub Pages**.
* **Cloud Data Warehouse mở rộng (Optional Dual-Sync):** Hỗ trợ đồng bộ trực tiếp lên **Snowflake Cloud** (`RSA Key-Pair Auth`, `PUT/COPY INTO`, `GEOGRAPHY` / `ST_INTERSECTS`, **Uber H3**) khi bật `ENABLE_SNOWFLAKE_SYNC=true`. Khi tắt hoặc hết trial, chỉ cần `ENABLE_SNOWFLAKE_SYNC=false` (hoặc `--no-snowflake`), toàn bộ pipeline, test, ML và dashboard vẫn hoạt động 100% trên DuckDB.

🌐 **Tài liệu & Giám sát trực tuyến (GitHub Pages):**
* **dbt Docs & Lineage Graph:** https://longieoo.github.io/flight-tracker-pipeline/
* **Data Observability Report:** https://longieoo.github.io/flight-tracker-pipeline/observability.html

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
  ├── Aviation Command Center (dashboard/app.py: chuyển đổi nóng DuckDB ⇄ Snowflake Cloud)
  ├── GitHub Actions CI (.github/workflows/ci.yml): ruff + pytest --cov + dbt parse
  ├── GitHub Pages (.github/workflows/dbt-docs-pages.yml): dbt Docs Catalog + Observability HTML
  ├── Scheduled ELT (.github/workflows/scheduled-elt.yml): chạy định kỳ mỗi 6 giờ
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
python run_pipeline.py --snapshots 2 --snapshot-delay 12 --sync-snowflake

# 3. Xem dbt Docs & Data Observability cục bộ
python scripts/bootstrap_ci_docs.py --out-dir _site
```

### C. Kiểm thử & Chất lượng Mã nguồn
```powershell
ruff check extractor ml dashboard infra scripts tests run_pipeline.py
pytest -v --cov=extractor --cov=ml --cov-report=term-missing
```

---

## 3. Năng lực Nâng cao v3.2 (AI/ML Lịch sử Thật, Enterprise Snowflake, Terraform & Benchmark)

* **Aviation AI/ML trên Dữ liệu Lịch sử Thật ([ml/aviation_intelligence.py](ml/aviation_intelligence.py)):**
  * Không sử dụng dữ liệu sinh giả lập: trích xuất trực tiếp các đoạn quỹ đạo liên tiếp từ `TRANSFORMED.fct_flight_states`, chia tập chống rò rỉ nhóm bằng `GroupShuffleSplit(flight_session_id)`, đối sánh `physics_baseline` vs `ridge_regression` vs `gradient_boosting` (MAE/RMSE/R²), lưu artifact qua `joblib` và xuất bảng `TRANSFORMED.ML_MODEL_METRICS`.
  * Phát hiện bất thường **phân tầng theo pha bay** (`Climbing`, `Cruising`, `Descending`, `Airborne`) bằng `IsolationForest` kết hợp quy tắc an toàn hàng không.
* **Snowflake Enterprise FinOps, Governance & Dynamic Tables ([sql/snowflake_enterprise.sql](sql/snowflake_enterprise.sql)):**
  * **FinOps Resource Monitor (`FLIGHT_TRACKER_MONITOR`):** Giới hạn `20 credits/tháng`, cảnh báo tại `75%`, tự ngắt Warehouse tại `95%`/`100%`.
  * **Data Governance (`GOVERNANCE.DATA_DOMAIN`, `GOVERNANCE.DATA_TIER`):** Gắn Object Tags phân tầng Bronze/Gold trên các bảng nguồn & marts.
  * **Dynamic Table (`TRANSFORMED.DT_AIRSPACE_HOURLY_KPI`):** Tổng hợp lưu lượng không phận theo giờ UTC & quốc gia.
* **Infrastructure as Code (Terraform):**
  * [infra/terraform/localstack/](infra/terraform/localstack/) — S3 Bucket, SQS + DLQ, S3 Event Notification & Secrets Manager trên LocalStack Community.
  * [infra/terraform/snowflake/](infra/terraform/snowflake/) — Warehouse, Resource Monitor, Database, Schemas, RBAC Role & Object Tags trên Snowflake Cloud.
* **Benchmark & Kiến trúc chi tiết:**
  * [docs/BENCHMARK_REPORT.md](docs/BENCHMARK_REPORT.md) — Benchmark định lượng DuckDB vs Snowflake (`python scripts/benchmark_warehouses.py`).
  * [docs/ARCHITECTURE_AND_DATA_DICTIONARY.md](docs/ARCHITECTURE_AND_DATA_DICTIONARY.md) — Sơ đồ Mermaid end-to-end, Data Dictionary đầy đủ & bảng tiến hóa `v1.0 → v3.3`.
* **Kiểm thử & Chạy Docker Orchestration:**
  * Bao gồm **dbt Unit Tests** ([unit_tests.yml](flight_dbt/models/intermediate/unit_tests.yml)) kiểm thử logic `int_flight_sessions` trên cả DuckDB & Snowflake.
  * Cụm Docker (`LocalStack Community 3.8.1 + Apache Airflow 2.10.5 Celery UI :8081`): `docker compose -f airflow/docker-compose.yaml up -d --build`.
