# Flight Tracker — Geospatial Aviation Lakehouse & AI Platform

[![CI Quality, Coverage & dbt Validation](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/ci.yml)
[![Publish dbt Docs & Data Observability](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/dbt-docs-pages.yml)
[![Scheduled Aviation ELT & Observability Snapshot](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/scheduled-elt.yml/badge.svg)](https://github.com/longieoo/flight-tracker-pipeline/actions/workflows/scheduled-elt.yml)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end **Modern Data Stack (ELT)** pipeline that ingests live ADS-B flight telemetry, 3D hazardous weather polygons (**ISIGMET**), airport **METAR**, and aircraft/route metadata into an idempotent **Dual-Warehouse Lakehouse (DuckDB + Optional Snowflake Cloud)**—governed by **dbt Core** model contracts, incremental fact tables, SCD Type 2 snapshots, spatial intersections, and historical trajectory ML models.

Designed around **Zero Vendor Lock-in (`$0/month` core)**: everything runs locally forever on open-source DuckDB + LocalStack Community, while optionally dual-syncing to Snowflake Cloud Enterprise features (`RSA Key-Pair`, Dynamic Tables, Object Tags, Resource Monitor, Uber H3).

### Live Deployments
- **Interactive 3D Dashboard (Streamlit Cloud):** https://flight-tracker-pipeline.streamlit.app
- **dbt Docs & Lineage Graph (GitHub Pages):** https://longieoo.github.io/flight-tracker-pipeline/
- **Live Data Observability Report (GitHub Pages):** https://longieoo.github.io/flight-tracker-pipeline/observability.html

---

## Architecture

```mermaid
flowchart LR
    SRC[("Live Feeds & Refs<br/>OpenSky + SIGMET/METAR + ADSBdb")] --> EXT["Python Extractor &<br/>SHA-256 Manifest"]
    EXT --> LAKE[("Bronze Lake<br/>LocalStack S3/SQS + Parquet")]
    EXT --> DK[("Local DuckDB<br/>RAW -> TRANSFORMED")]
    LAKE --> DK
    LAKE --> SF[("Snowflake Cloud<br/>Optional PUT + COPY")]
    DK --> DBT["dbt Core Transform<br/>Staging + SCD2 + Star"]
    SF --> DBT
    DBT --> GATE{"55-Check dbt &<br/>Contract Gate"}
    GATE -->|pass| GOLD[("Gold Star Schema<br/>3D SIGMET + Uber H3")]
    GATE -->|fail| RETAIN["Retain Last Healthy<br/>& Fail CI / Alert"]
    GOLD --> ML["Aviation AI/ML<br/>IsolationForest + ETA"]
    GOLD --> UI["Streamlit Cloud<br/>3D Command Center"]
    ML --> UI
    GOLD --> OBS["GitHub Pages<br/>dbt Docs + Observability"]
```

| Layer | Location | Purpose |
| :--- | :--- | :--- |
| **Ingestion** | [`extractor/flight_extractor.py`](extractor/flight_extractor.py) | Fetches OpenSky OAuth2 ADS-B vectors, AviationWeather live ISIGMET GeoJSON & METAR JSON, ADSBdb aircraft/routes (cached), and OurAirports/OpenFlights reference data. |
| **Bronze Lake & Events** | [`extractor/warehouse_loader.py`](extractor/warehouse_loader.py), [`docker-compose.lakehouse.yaml`](docker-compose.lakehouse.yaml) | Writes UTC Hive-partitioned Parquet/JSON (`dt=YYYY-MM-DD/hour=HH`) to local lake + LocalStack Community S3 (`s3:ObjectCreated:*` -> SQS + DLQ). |
| **Dual-Warehouse Loader** | [`extractor/warehouse_loader.py`](extractor/warehouse_loader.py) | Idempotent loading via SHA-256 `_INGESTION_MANIFEST` into DuckDB (`$0` local) and optional Snowflake Cloud (`PUT` + `COPY INTO` via RSA key-pair). |
| **Transform & Contracts** | [`flight_dbt/`](flight_dbt/) | 23 cross-DB dbt models (`local` DuckDB & `dev`/`dev_inline` Snowflake), `snap_aircraft` SCD Type 2, `fct_flight_states` incremental table, 3 enforced contracts, and 55 dbt data + unit tests. |
| **Enterprise & IaC** | [`sql/snowflake_enterprise.sql`](sql/snowflake_enterprise.sql), [`infra/terraform/`](infra/terraform/) | FinOps `FLIGHT_TRACKER_MONITOR` (`20 credits/mo`), `GOVERNANCE` Object Tags, `DT_AIRSPACE_HOURLY_KPI` Dynamic Table, plus Terraform modules for LocalStack and Snowflake. |
| **Aviation AI/ML** | [`ml/aviation_intelligence.py`](ml/aviation_intelligence.py) | Trains phase-stratified `IsolationForest` anomaly detectors and compares `physics_baseline` vs `ridge_regression` vs `gradient_boosting` ETA models via `GroupShuffleSplit(flight_session_id)` on real Snowflake history (`zero synthetic training`). |
| **Orchestration & CI/CD** | [`airflow/dags/`](airflow/dags/), [`.github/workflows/`](.github/workflows/) | Apache Airflow 2.10.5 Celery cluster (`:8081`), GitHub Actions CI (`ruff` + `pytest --cov` + `dbt parse`), and 24/7 cron ELT (`every 3h`) auto-publishing to GitHub Pages. |
| **Serving & Observability** | [`dashboard/app.py`](dashboard/app.py), [`scripts/generate_observability_report.py`](scripts/generate_observability_report.py) | Hot-switchable Streamlit + PyDeck 3D Command Center (`DuckDB <-> Snowflake Cloud`) and static Data Observability HTML with live ML & dbt test telemetry. |
| **Testing & Benchmark** | [`tests/test_pipeline.py`](tests/test_pipeline.py), [`scripts/benchmark_warehouses.py`](scripts/benchmark_warehouses.py) | 18 unit/integration tests (`85%` coverage across `extractor` + `ml`) and automated DuckDB vs Snowflake SQL latency benchmarking. |

---

## Engineering Highlights

- **Zero Vendor Lock-in (`$0/month` Sustainable Core):** Runs end-to-end on DuckDB + LocalStack Community if cloud trials expire; Snowflake sync toggles cleanly via `ENABLE_SNOWFLAKE_SYNC=true|false` or `--sync-snowflake` / `--no-snowflake`.
- **Enforced Data Quality (`55/55` dbt Tests):** Includes dbt Model Contracts (`dim_date`, `mart_airspace_hexgrid`, `mart_pipeline_health`), custom `assert_no_fanout_flights_enriched`, dbt unit test `test_flight_sessionization_boundaries`, and strict `UTC` normalization.
- **Geospatial 3D & Uber H3 Analytics:** Detects 3D aircraft intersections with active **ISIGMET** storm polygons (`ST_INTERSECTS` on Snowflake `GEOGRAPHY` / ray-casting + altitude bounds on DuckDB) and aggregates airspace traffic grids (`H3` on Snowflake / spatial grid on DuckDB).
- **Cloud-History ML on Real Trajectories:** `_load_snowflake_ml_history()` reads accumulated multi-day `SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES` history so stateless GitHub Actions cron runs continuously improve model validation metrics without synthetic data leakage.
- **Automated 24/7 Cloud Publishing:** Every 3 hours, [`scheduled-elt.yml`](.github/workflows/scheduled-elt.yml) ingests 3 live OpenSky snapshots (`--snapshot-delay 25`), updates Snowflake + ML models, rebuilds `dbt Docs` + `observability.html`, and deploys straight to GitHub Pages.

---

## Benchmark & Model Performance

### Warehouse Query Latency (Measured via [`benchmark_warehouses.py`](scripts/benchmark_warehouses.py))

| Query ID | Workload | DuckDB Cold / Warm (ms) | Snowflake Cloud Cold / Warm (ms) |
| :--- | :--- | :---: | :---: |
| `Q1_Airspace_Overview` | Live airspace KPIs (`flights_enriched`) | `2.24` / `0.49` | `87.02` / `86.11` |
| `Q2_Star_Schema_Airline_OLAP` | Star Schema join (`fct_flight_states` + dims) | `11.27` / `8.43` | `229.50` / `167.22` |
| `Q3_Spatial_3D_Weather_Alerts` | 3D SIGMET intersections (`fct_weather_alerts`) | `6.71` / `6.38` | `102.12` / `88.45` |
| `Q4_Airspace_Hexgrid_Density` | Spatial density (`mart_airspace_hexgrid` / H3) | `1.76` / `1.70` | `73.79` / `75.31` |
| `Q5_ML_Anomalies_ETA_Join` | AI/ML join (`ML_FLIGHT_ANOMALIES` + `ML_FLIGHT_ETA`) | `7.98` / `4.40` | `187.83` / `113.56` |

### Aviation ETA Model Comparison (Live `SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES`, `4,346` Segments)

| Model | Selected | Train / Val Segments | Val MAE (km/h) | Val RMSE (km/h) | Val R² |
| :--- | :---: | :---: | ---: | ---: | ---: |
| `physics_baseline` | Yes | `3,424` / `922` | `27.223` | `70.693` | `0.8530` |
| `ridge_regression` | Benchmark | `3,424` / `922` | `30.589` | `66.902` | `0.8684` |
| `gradient_boosting` | Benchmark | `3,424` / `922` | `32.118` | `68.371` | `0.8625` |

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

### 3. Quality Gates, Coverage & Orchestration
```powershell
ruff check extractor ml dashboard infra scripts tests run_pipeline.py
pytest -v --cov=extractor --cov=ml --cov-report=term-missing
# Full Docker Airflow Celery cluster (Web UI :8081)
docker compose -f airflow/docker-compose.yaml up -d --build
```

---

## Further Documentation

- [Architecture Details & Full Data Dictionary](docs/ARCHITECTURE_AND_DATA_DICTIONARY.md)
- [DuckDB vs Snowflake Benchmark Report](docs/BENCHMARK_REPORT.md)
- [Snowflake Enterprise FinOps, Governance & Dynamic Tables](sql/snowflake_enterprise.sql)
- [Terraform IaC (LocalStack & Snowflake)](infra/terraform/)
