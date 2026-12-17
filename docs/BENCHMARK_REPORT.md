# 📊 Báo cáo Benchmark: Local DuckDB vs Real Cloud Snowflake & Aviation ML

- **Thời điểm đo:** `2026-12-17 16:33:28 UTC`
- **Local Engine:** DuckDB (nhúng in-process, `UTC` timezone)
- **Cloud Engine:** Snowflake Cloud (`LOGRBIS-FF02421`, `FLIGHT_WH XSMALL`, `USE_CACHED_RESULT = FALSE`)
- **Data Observability (`mart_pipeline_health`):** `status=WARN` | `flights=5,503` | `airborne=4,939` | `verified_routes=76.38%` | `fact_states=37,819` | `sigmet_alerts=1,448`
- **Snowflake Enterprise Dynamic Table (`DT_AIRSPACE_HOURLY_KPI`):** `1074` giờ/quốc gia đã tổng hợp tự động

## 1. Benchmark Hiệu năng Truy vấn SQL (Cold vs Warm Latency)

| Query ID | Mục đích | DuckDB Cold (ms) | DuckDB Warm (ms) | Snowflake Cold (ms) | Snowflake Warm (ms) | Kết quả Rows (DuckDB / Snowflake) |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: |
| `Q1_Airspace_Overview` | Tổng quan không lưu (`flights_enriched`) | 9.27 | 0.51 | 855.44 | 380.14 | `1` / `1` |
| `Q2_Star_Schema_Airline_OLAP` | OLAP Star Schema (`fct_flight_states` JOIN `dim_airline` JOIN `dim_date`) | 13.85 | 4.81 | 731.09 | 484.73 | `15` / `15` |
| `Q3_Spatial_3D_Weather_Alerts` | Cảnh báo 3D SIGMET (`fct_weather_alerts`) | 7.68 | 5.38 | 318.94 | 195.62 | `1` / `1` |
| `Q4_Airspace_Hexgrid_Density` | Mật độ ô không phận (`mart_airspace_hexgrid` - DuckDB Grid vs Snowflake Uber H3) | 8.07 | 1.94 | 272.50 | 228.23 | `20` / `20` |
| `Q5_ML_Anomalies_ETA_Join` | Liên kết bảng AI/ML (`ML_FLIGHT_ANOMALIES` JOIN `ML_FLIGHT_ETA`) | 6.62 | 4.15 | 378.48 | 228.24 | `4` / `4` |

## 2. Kết quả Đối sánh Mô hình AI/ML trên Quỹ đạo Lịch sử Thật (`GroupShuffleSplit`)

| Model | Selected | Train Segments | Val Segments | Val MAE (km/h) | Val RMSE (km/h) | Val R² |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| `physics_baseline` | ✅ | 15656 | 4013 | 15.907 | 36.185 | 0.9645 |
| `ridge_regression` |  | 15656 | 4013 | 16.054 | 35.456 | 0.9659 |
| `gradient_boosting` |  | 15656 | 4013 | 16.161 | 35.153 | 0.9665 |

## 3. Nhận xét Kiến trúc (Zero Vendor Lock-in)

- **Local DuckDB** đạt độ trễ mili-giây (`< 20 ms`) cho tác vụ tương tác dashboard, chi phí `$0/tháng` và giữ cho dự án hoạt động vĩnh viễn sau khi hết Snowflake trial.
- **Real Cloud Snowflake** đảm nhận lưu trữ lịch sử tập trung, tính toán không gian chuẩn **Uber H3** (`MART_AIRSPACE_HEXGRID`), `ST_INTERSECTS`, **Dynamic Tables (`DT_AIRSPACE_HOURLY_KPI`)**, **Object Tagging (`DATA_DOMAIN`, `DATA_TIER`)** và **FinOps Resource Monitor (`FLIGHT_TRACKER_MONITOR`)**.
