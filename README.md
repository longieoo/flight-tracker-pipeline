# Flight Tracker — Geospatial Aviation Lakehouse & AI Platform

[![CI Quality, Coverage & dbt Validation](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml)
[![Publish dbt Docs & Data Observability](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml)
[![Scheduled Aviation ELT & Observability Snapshot](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/scheduled-elt.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/scheduled-elt.yml)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end **Modern Data Stack (ELT)** pipeline that ingests live ADS-B flight telemetry, 3D hazardous weather polygons (**ISIGMET**), airport **METAR**, and aircraft/route metadata into an idempotent **Dual-Warehouse Lakehouse (DuckDB + Optional Snowflake Cloud)**—governed by **dbt Core** model contracts, source freshness checks, incremental fact tables, SCD Type 2 snapshots, spatial intersections, 30-day data retention, and historical trajectory ML models.

Designed around **Zero Vendor Lock-in (`$0/month` core)**: every layer runs locally forever on open-source DuckDB + LocalStack Community, while optionally dual-syncing to Snowflake Cloud Enterprise (`RSA Key-Pair`, Dynamic Tables, Object Tags, Resource Monitor, Uber H3).

### Live Deployments
- **Interactive 3D Dashboard (Streamlit Cloud — Read-Only):** https://flight-tracker-pipeline.streamlit.app
- **dbt Docs & Lineage Graph (GitHub Pages):** https://longieoo.github.io/flight-tracker-pipeline/
- **Live Data Observability Report (GitHub Pages):** https://longieoo.github.io/flight-tracker-pipeline/observability.html

---

## Architecture

```mermaid
flowchart LR
    SRC[("Live Feeds & Refs<br/>OpenSky + SIGMET/METAR + ADSBdb")] --> EXT["Python Extractor &<br/>SHA-256 Manifest"]
    EXT --> LAKE[("Bronze Lake<br/>LocalStack S3/SQS + Parquet")]
    EXT --> DK[("Local DuckDB<br/>30d Retention + UTC")]
    LAKE --> DK
    LAKE --> SF[("Snowflake Cloud<br/>Optional PUT + COPY")]
    DK --> DBT["dbt Core Transform<br/>Staging + SCD2 + Star"]
    SF --> DBT
    DBT --> GATE{"55-Check dbt &<br/>Freshness Gate"}
    GATE -->|pass| GOLD[("Gold Star Schema<br/>3D SIGMET + Uber H3")]
    GATE -->|fail| RETAIN["Retain Last Healthy<br/>& Fail CI / Alert"]
    GOLD --> ML["Aviation AI/ML<br/>IsolationForest + ETA"]
    GOLD --> UI["Streamlit Cloud<br/>Read-Only 3D UI"]
    ML --> UI
    GOLD --> OBS["GitHub Pages<br/>dbt Docs + Observability"]
```

| Layer | Location | Purpose |
| :--- | :--- | :--- |
| **Ingestion** | [`extractor/flight_extractor.py`](extractor/flight_extractor.py) | Fetches OpenSky OAuth2 ADS-B vectors, AviationWeather live ISIGMET GeoJSON & METAR JSON, ADSBdb aircraft/routes (cached), and OurAirports/OpenFlights reference data. |
| **Bronze Lake & Events** | [`infra/provision_localstack.py`](infra/provision_localstack.py), [`docker-compose.lakehouse.yaml`](docker-compose.lakehouse.yaml) | Provisions LocalStack S3 (`s3:ObjectCreated:*` -> SQS + DLQ) and stores UTC Hive-partitioned Parquet/JSON (`dt=YYYY-MM-DD/hour=HH`). |
| **Dual-Warehouse & Retention** | [`extractor/warehouse_loader.py`](extractor/warehouse_loader.py), [`run_pipeline.py`](run_pipeline.py) | Idempotent loading via SHA-256 `_INGESTION_MANIFEST` into DuckDB (`$0` local) & optional Snowflake Cloud (`PUT` + `COPY INTO` via RSA key-pair), plus `prune_old_data()` enforcing a rolling 30-day retention window. |
| **Transform & Contracts** | [`flight_dbt/`](flight_dbt/) | 23 cross-DB dbt models (`local` DuckDB & `dev`/`dev_inline` Snowflake), `snap_aircraft` SCD Type 2, `fct_flight_states` incremental table, 3 enforced contracts, `dbt source freshness`, and 55 data + unit tests. |
| **Snowflake Governance** | [`sql/snowflake_setup.sql`](sql/snowflake_setup.sql), [`sql/snowflake_enterprise.sql`](sql/snowflake_enterprise.sql) | Least-privilege RBAC (`FLIGHT_TRACKER_ROLE`), FinOps `FLIGHT_TRACKER_MONITOR` (`20 credits/mo`), `GOVERNANCE` Object Tags, and `DT_AIRSPACE_HOURLY_KPI` Dynamic Table. |
| **Aviation AI/ML** | [`ml/aviation_intelligence.py`](ml/aviation_intelligence.py) | Trains phase-stratified `IsolationForest` anomaly detectors and compares `physics_baseline` vs `ridge_regression` vs `gradient_boosting` ETA models via `GroupShuffleSplit(flight_session_id)` on real accumulated trajectory history (`zero synthetic training`). |
| **Orchestration & CI/CD** | [`.github/workflows/`](.github/workflows/) | `ci.yml` (`ruff` + `pytest --cov` + `dbt parse`), `scheduled-elt.yml` (24/7 cron every 3h ingesting 3 snapshots, updating Snowflake/ML, publishing `dbt Docs` + live `observability.html` to Pages). |
| **Serving & Observability** | [`dashboard/app.py`](dashboard/app.py), [`scripts/generate_observability_report.py`](scripts/generate_observability_report.py) | Hot-switchable Streamlit + PyDeck 3D Command Center (Read-Only Cloud guard on public hosting) and static Observability HTML reporting `sources.json` freshness, dbt test health, and `ML_MODEL_METRICS`. |
| **Testing & Benchmark** | [`tests/test_pipeline.py`](tests/test_pipeline.py), [`scripts/benchmark_warehouses.py`](scripts/benchmark_warehouses.py) | 17 unit/integration tests (`86%` coverage across `extractor` + `ml`) and automated DuckDB vs Snowflake SQL latency benchmarking. |

---

## Engineering Highlights

- **Focused, Right-Sized Architecture:** Every component maps directly to an active runtime stage — 100% live AviationWeather ISIGMET 3D polygons, single-command ELT orchestration, and automated 24/7 Cloud execution (`37,819` accumulated flight states, `76.38%` verified routes, `1,074` hourly Dynamic Table KPIs).
- **Zero Vendor Lock-in (`$0/month` Core):** Runs end-to-end on DuckDB + LocalStack Community if cloud trials expire; Snowflake sync toggles cleanly via `ENABLE_SNOWFLAKE_SYNC=true|false` or `--sync-snowflake` / `--no-snowflake`.
- **Enforced Data Quality & Freshness:** `55/55` dbt tests PASS (3 Model Contracts `dim_date`, `mart_airspace_hexgrid`, `mart_pipeline_health`, fan-out checks, dbt unit test `test_flight_sessionization_boundaries`) plus `4/4` live `dbt source freshness` checks surfaced in `observability.html`.
- **Safe Public Serving & Bounded Storage:** Streamlit Cloud runs in Read-Only mode (`_allow_ui_pipeline_trigger` disables public subprocess triggers unless locally overridden), while `prune_old_data(DATA_RETENTION_DAYS=30)` prevents unbounded growth on `RAW.*` and `FCT_FLIGHT_STATES`.
- **Cloud-History ML on Real Trajectories:** `_load_snowflake_ml_history()` reads accumulated multi-day `SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES` history (`19,669` real trajectory segments), pushing validation `R²` to **`0.9665`**.

---

## Benchmark & Model Performance

### Warehouse Query Latency (Measured via [`benchmark_warehouses.py`](scripts/benchmark_warehouses.py))

| Query ID | Workload | DuckDB Cold / Warm (ms) | Snowflake Cloud Cold / Warm (ms) |
| :--- | :--- | :---: | :---: |
| `Q1_Airspace_Overview` | Live airspace KPIs (`flights_enriched`) | `9.27` / `0.51` | `855.44` / `380.14` |
| `Q2_Star_Schema_Airline_OLAP` | Star Schema join (`fct_flight_states` + dims) | `13.85` / `4.81` | `731.09` / `484.73` |
| `Q3_Spatial_3D_Weather_Alerts` | 3D SIGMET intersections (`fct_weather_alerts`) | `7.68` / `5.38` | `318.94` / `195.62` |
| `Q4_Airspace_Hexgrid_Density` | Spatial density (`mart_airspace_hexgrid` / H3) | `8.07` / `1.94` | `272.50` / `228.23` |
| `Q5_ML_Anomalies_ETA_Join` | AI/ML join (`ML_FLIGHT_ANOMALIES` + `ML_FLIGHT_ETA`) | `6.62` / `4.15` | `378.48` / `228.24` |

### Aviation ETA Model Comparison (Live Production `SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES`, `19,669` Segments)

| Model | Selected | Train / Val Segments | Val MAE (km/h) | Val RMSE (km/h) | Val R² |
| :--- | :---: | :---: | ---: | ---: | ---: |
| `physics_baseline` | Yes | `15,656` / `4,013` | `15.907` | `36.185` | `0.9645` |
| `ridge_regression` | Benchmark | `15,656` / `4,013` | `16.054` | `35.456` | `0.9659` |
| `gradient_boosting` | Benchmark | `15,656` / `4,013` | `16.161` | `35.153` | `0.9665` |

---

## Visual Previews

### Live Radar, Verified Route Arcs & 3D SIGMET Polygons
![Live Radar & 3D SIGMET Map](docs/assets/radar_sigmet.jpg)

### Data Observability Report, dbt Contracts & ML Metrics
![Data Observability & ML Metrics](docs/assets/observability_report.png)

---

## Quickstart

### 1. Local Open-Source Mode (`$0/month` DuckDB)
```powershell
python -m pip install -r requirements.txt
Copy-Item .env.example .env
python run_pipeline.py --snapshots 2 --snapshot-delay 12 --no-snowflake
streamlit run dashboard/app.py
```

### 2. Dual-Warehouse Mode (LocalStack S3/SQS + Optional Snowflake Cloud)
```powershell
docker compose -f docker-compose.lakehouse.yaml up -d
python infra/provision_localstack.py
python run_pipeline.py --snapshots 3 --snapshot-delay 25 --sync-snowflake
```

### 3. Quality Gates, Coverage & Static Site Verification
```powershell
ruff check extractor ml dashboard infra scripts tests run_pipeline.py
pytest -v --cov=extractor --cov=ml --cov-report=term-missing
python scripts/bootstrap_ci_docs.py --out-dir _site
```

---

## Further Documentation

- [Architecture Details & Full Data Dictionary](docs/ARCHITECTURE_AND_DATA_DICTIONARY.md)
- [DuckDB vs Snowflake Benchmark Report](docs/BENCHMARK_REPORT.md)
- [Snowflake Base & Enterprise SQL](sql/snowflake_enterprise.sql)
