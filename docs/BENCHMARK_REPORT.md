# 📊 Báo cáo Benchmark: Local DuckDB vs Real Cloud Snowflake & Aviation ML

- **Thời điểm đo:** `2026-12-02 12:40:38 UTC`
- **Local Engine:** DuckDB (nhúng in-process, `UTC` timezone)
- **Cloud Engine:** Snowflake Cloud (`LOGRBIS-FF02421`, `FLIGHT_WH XSMALL`, `USE_CACHED_RESULT = FALSE`)
- **Data Observability (`mart_pipeline_health`):** `status=HEALTHY` | `flights=1,506` | `airborne=1,362` | `verified_routes=21.12%` | `fact_states=2,781` | `sigmet_alerts=57`
- **Snowflake Enterprise Dynamic Table (`DT_AIRSPACE_HOURLY_KPI`):** `73` giờ/quốc gia đã tổng hợp tự động

## 1. Benchmark Hiệu năng Truy vấn SQL (Cold vs Warm Latency)

| Query ID | Mục đích | DuckDB Cold (ms) | DuckDB Warm (ms) | Snowflake Cold (ms) | Snowflake Warm (ms) | Kết quả Rows (DuckDB / Snowflake) |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: |
| `Q1_Airspace_Overview` | Tổng quan không lưu (`flights_enriched`) | 1.33 | 0.89 | 102.39 | 93.49 | `1` / `1` |
| `Q2_Star_Schema_Airline_OLAP` | OLAP Star Schema (`fct_flight_states` JOIN `dim_airline` JOIN `dim_date`) | 7.65 | 5.82 | 233.13 | 125.50 | `15` / `15` |
| `Q3_Spatial_3D_Weather_Alerts` | Cảnh báo 3D SIGMET (`fct_weather_alerts`) | 7.19 | 6.00 | 92.86 | 90.71 | `1` / `1` |
| `Q4_Airspace_Hexgrid_Density` | Mật độ ô không phận (`mart_airspace_hexgrid` - DuckDB Grid vs Snowflake Uber H3) | 2.82 | 1.20 | 85.56 | 109.74 | `20` / `20` |
| `Q5_ML_Anomalies_ETA_Join` | Liên kết bảng AI/ML (`ML_FLIGHT_ANOMALIES` JOIN `ML_FLIGHT_ETA`) | 7.77 | 4.69 | 118.66 | 182.89 | `4` / `4` |

## 2. Kết quả Đối sánh Mô hình AI/ML trên Quỹ đạo Lịch sử Thật (`GroupShuffleSplit`)

| Model | Selected | Train Segments | Val Segments | Val MAE (km/h) | Val RMSE (km/h) | Val R² |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| `physics_baseline` | ✅ | 687 | 168 | 35.290 | 84.723 | 0.8246 |
| `gradient_boosting` |  | 687 | 168 | 44.556 | 79.183 | 0.8468 |
| `ridge_regression` |  | 687 | 168 | 46.133 | 79.178 | 0.8468 |

## 3. Nhận xét Kiến trúc (Zero Vendor Lock-in)

- **Local DuckDB** đạt độ trễ mili-giây (`< 20 ms`) cho tác vụ tương tác dashboard, chi phí `$0/tháng` và giữ cho dự án hoạt động vĩnh viễn sau khi hết Snowflake trial.
- **Real Cloud Snowflake** đảm nhận lưu trữ lịch sử tập trung, tính toán không gian chuẩn **Uber H3** (`MART_AIRSPACE_HEXGRID`), `ST_INTERSECTS`, **Dynamic Tables (`DT_AIRSPACE_HOURLY_KPI`)**, **Object Tagging (`DATA_DOMAIN`, `DATA_TIER`)** và **FinOps Resource Monitor (`FLIGHT_TRACKER_MONITOR`)**.
