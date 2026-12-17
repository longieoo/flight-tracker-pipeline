# 📐 Kiến trúc Hệ thống & Data Dictionary (v4.0)

Tài liệu tổng hợp kiến trúc end-to-end, Data Dictionary cho toàn bộ tầng **Bronze / Staging / Intermediate / Star Schema / Geospatial Marts / ML / Governance**, và bảng đối chiếu nâng cấp phục vụ bảo vệ đồ án / phỏng vấn Data Engineer.

---

## 1. Sơ đồ Kiến trúc End-to-End (Zero Vendor Lock-in)

```mermaid
flowchart LR
    subgraph SRC["Live Aviation & Reference Sources"]
        OS["OpenSky Network<br/>(ADS-B states/all UTC)"]
        AW1["AviationWeather.gov<br/>(Live ISIGMET GeoJSON)"]
        AW2["AviationWeather.gov<br/>(Live Airport METAR)"]
        ADSB["ADSBdb API<br/>(Aircraft & Real Routes)"]
        REF["OurAirports & OpenFlights<br/>(Airports/Airlines/Runways)"]
    end

    subgraph LAKE["Bronze Lake & Event Bus (:4566)"]
        S3["LocalStack Community S3<br/>Hive Parquet & JSON"]
        SQS["LocalStack SQS + DLQ<br/>(s3:ObjectCreated:*)"]
        LOC["Local Bronze Lake<br/>(./data/raw/bronze/)"]
        S3 --> SQS
    end

    subgraph DWH["Dual-Warehouse (UTC Idempotent Manifest)"]
        DK["Local DuckDB ($0/mo)<br/>RAW -> TRANSFORMED -> SNAPSHOTS"]
        SF["Real Cloud Snowflake (Optional)<br/>PUT + COPY INTO + Dynamic Table + Tags"]
    end

    subgraph DBT["dbt Core Lakehouse (Contracts + 55 Tests)"]
        STG["Staging Views (9)<br/>+ Source Freshness"]
        INT["Intermediate<br/>int_flight_sessions<br/>(+ dbt Unit Test)"]
        SNAP["SCD Type 2 Snapshot<br/>snap_aircraft"]
        STAR["Star Schema & Spatial Marts<br/>fct_flight_states, flights_enriched,<br/>flight_paths, fct_weather_alerts,<br/>mart_airspace_hexgrid (Uber H3),<br/>mart_pipeline_health"]
        STG --> INT --> STAR
        STG --> SNAP
    end

    subgraph SERVE["AI/ML, Serving & Automation"]
        ML["Aviation AI/ML<br/>Phase IsolationForest +<br/>GroupShuffleSplit ETA"]
        UI["Streamlit Cloud / Local<br/>Read-Only Cloud Guard"]
        GH["GitHub Actions (Every 3h)<br/>Live ELT + 30d Retention + Pages"]
    end

    SRC --> S3
    SRC --> LOC
    SQS --> DK
    LOC --> DK
    LOC --> SF
    DK --> DBT
    SF --> DBT
    DBT --> ML --> UI
    DK --> UI
    SF --> UI
    GH -. schedules & publishes .-> SRC
    GH -. updates .-> SF
```

---

## 2. Data Dictionary (Tầng TRANSFORMED & SNAPSHOTS)

### A. Star Schema Dimensions & Fact
| Bảng | Loại | Khóa chính / Hạt (Grain) | Mô tả & Đặc điểm Kỹ thuật |
| :--- | :--- | :--- | :--- |
| `dim_aircraft` | Dimension (`table`) | `icao24` | Metadata tàu bay (`registration`, `manufacturer`, `model`, `operator_icao`) |
| `dim_airline` | Dimension (`table`) | `icao_code` | Thông tin hãng hàng không từ OpenFlights (`airline_name`, `country`, `is_active`) |
| `dim_airport` | Dimension (`table`) | `icao_code` | Thông tin sân bay & số lượng đường băng (`airport_name`, `city`, `country_name`, `runway_count`) |
| `dim_date` | Dimension (`table`, **Contract**) | `date_key` | Lịch chuẩn UTC (`date`, `year`, `quarter`, `month`, `dow_abbr`, `is_weekend`) |
| `fct_flight_states` | Fact (`incremental`) | `(icao24, observation_time)` | Lịch sử trạng thái bay tăng trưởng; `merge` trên Snowflake, `delete+insert` trên DuckDB |
| `snap_aircraft` | SCD Type 2 (`snapshot`) | `dbt_scd_id` | Lưu lịch sử thay đổi `operator_icao`, `owner`, `registration` theo thời gian |

### B. Geospatial, Weather, AI/ML & Observability Marts
| Bảng | Engine & Tính năng Đặc thù | Mô tả Cột Chính |
| :--- | :--- | :--- |
| `flights_enriched` | Latest flight state per aircraft | `icao24`, `flight_session_id`, `flight_phase`, `route_status` (`verified_route` / `unassigned`), `departure_*`, `arrival_*` |
| `flight_paths` | Sessionized GeoJSON / `GEOGRAPHY` | `flight_session_id`, `point_count`, `coordinates_json`, `path_length_km` (`ST_LENGTH` trên Snowflake) |
| `fct_weather_alerts` | 3D Intersection (Alt base/top + Polygon) | Giao cắt 3D giữa máy bay đang bay và vùng bão **ISIGMET** (`ST_INTERSECTS` trên Snowflake / Ray-Casting trên DuckDB) |
| `mart_airport_weather` | Live METAR + Hub Traffic | `airport_icao`, `flight_category` (`VFR`/`MVFR`/`IFR`/`LIFR`), `temp_c`, `wind_speed_kt`, `total_tracked_traffic` |
| `mart_airspace_hexgrid` | **Contract** + **Uber H3** (`res=4`) | Mật độ không phận (`cell_id`, `flight_count`, `airborne_count`, `unique_airlines`, `avg_altitude_feet`) |
| `mart_pipeline_health` | **Contract** + Data Observability | `total_flights`, `verified_route_pct`, `synthetic_flights`, `freshness_minutes`, `health_status` (`HEALTHY`/`WARN`/`DEGRADED`) |
| `ML_FLIGHT_ANOMALIES` | Phase-Stratified `IsolationForest` | `icao24`, `flight_phase`, `anomaly_score`, `is_anomaly`, `anomaly_reason` (Safety rules + ML) |
| `ML_FLIGHT_ETA` | Real Trajectory `GroupShuffleSplit` | `remaining_distance_km`, `current_speed_kmh`, `dest_flight_category`, `remaining_minutes`, `model_used` |
| `ML_MODEL_METRICS` | Model Registry & Validation Metrics | So sánh `physics_baseline`, `ridge_regression`, `gradient_boosting` (`val_mae_kmh`, `val_rmse_kmh`, `val_r2`) |
| `DT_AIRSPACE_HOURLY_KPI` | **Snowflake Dynamic Table** (`24h lag`) | Tổng hợp lưu lượng không phận theo giờ UTC & quốc gia (`STATE_OBSERVATIONS`, `UNIQUE_AIRCRAFT`, `ACTIVE_SESSIONS`) |

---

## 3. So sánh Tiến hóa Hệ thống (`v1.0` Tiểu luận gốc → `v4.0`)

| Trục Đánh giá | Phiên bản gốc (`v1.0`) | Phiên bản Hoàn chỉnh (`v4.0`) |
| :--- | :--- | :--- |
| **Bảo mật & Secrets** | Hardcode AWS/Snowflake credentials trong source & Git history | Sạch 100% secrets, RSA Key-Pair Auth (`FLIGHT_TRACKER_ROLE`), Read-Only Cloud UI guard, `.gitignore` + pytest quét tự động |
| **Lake & Retention** | Lưu JSON rời rạc, nạp lại trùng lặp, phình bảng không giới hạn | Hive Parquet/JSON, **LocalStack Community S3 → SQS**, SHA-256 `_INGESTION_MANIFEST`, chuẩn **UTC**, **Retention 30 ngày** (`prune_old_data`) |
| **dbt Architecture** | View phẳng đơn lẻ, seed thời tiết giả & demo fallback | **23 models** (Staging + Intermediate + Star Schema + Spatial 100% Live SIGMET + Observability), **SCD2**, **3 Contracts**, **55 tests (kèm dbt Unit Test)** + **Source Freshness (`sources.json`)** |
| **Cloud & Zero Lock-in** | Phụ thuộc AWS/Snowflake dễ hết hạn, nhồi Terraform/Docker thừa | **Zero Vendor Lock-in ($0 forever trên DuckDB)** + **Snowflake Enterprise** (`Resource Monitor`, `Governance Tags`, `Dynamic Table`, `Uber H3`); loại bỏ toàn bộ stack thừa |
| **AI/ML, Serving & CI/CD** | Chưa có ML; phải chạy thủ công | **Cloud-History ML** trên `SNOWFLAKE.TRANSFORMED.FCT_FLIGHT_STATES` (`19,669` đoạn quỹ đạo, `R² 0.9665`); **17 pytest (`86%` coverage)**; **Scheduled ELT 3h + Auto-Published GitHub Pages + Live Streamlit Cloud** (`https://flight-tracker-pipeline.streamlit.app`) |
