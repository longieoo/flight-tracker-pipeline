# 📊 Báo cáo Benchmark: Local DuckDB vs Real Cloud Snowflake & Aviation ML

- **Thời điểm đo:** `2026-12-02 11:55:58 UTC`
- **Local Engine:** DuckDB (nhúng in-process, `UTC` timezone)
- **Cloud Engine:** Snowflake Cloud (`LOGRBIS-FF02421`, `FLIGHT_WH XSMALL`, `USE_CACHED_RESULT = FALSE`)
- **Data Observability (`mart_pipeline_health`):** `status=HEALTHY` | `flights=1,193` | `airborne=1,079` | `verified_routes=19.2%` | `fact_states=2,305` | `sigmet_alerts=50`
- **Snowflake Enterprise Dynamic Table (`DT_AIRSPACE_HOURLY_KPI`):** `73` giờ/quốc gia đã tổng hợp tự động

## 1. Benchmark Hiệu năng Truy vấn SQL (Cold vs Warm Latency)

| Query ID | Mục đích | DuckDB Cold (ms) | DuckDB Warm (ms) | Snowflake Cold (ms) | Snowflake Warm (ms) | Kết quả Rows (DuckDB / Snowflake) |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: |
| `Q1_Airspace_Overview` | Tổng quan không lưu (`flights_enriched`) | 8.42 | 0.85 | 194.90 | 234.99 | `1` / `1` |
| `Q2_Star_Schema_Airline_OLAP` | OLAP Star Schema (`fct_flight_states` JOIN `dim_airline` JOIN `dim_date`) | 12.57 | 6.73 | 296.14 | 163.36 | `15` / `15` |
| `Q3_Spatial_3D_Weather_Alerts` | Cảnh báo 3D SIGMET (`fct_weather_alerts`) | 9.96 | 8.82 | 213.98 | 105.87 | `1` / `1` |
| `Q4_Airspace_Hexgrid_Density` | Mật độ ô không phận (`mart_airspace_hexgrid` - DuckDB Grid vs Snowflake Uber H3) | 6.91 | 1.22 | 163.46 | 90.70 | `20` / `20` |
| `Q5_ML_Anomalies_ETA_Join` | Liên kết bảng AI/ML (`ML_FLIGHT_ANOMALIES` JOIN `ML_FLIGHT_ETA`) | 15.61 | 7.24 | 298.02 | 190.07 | `4` / `4` |

## 2. Kết quả Đối sánh Mô hình AI/ML trên Quỹ đạo Lịch sử Thật (`GroupShuffleSplit`)

| Model | Selected | Train Segments | Val Segments | Val MAE (km/h) | Val RMSE (km/h) | Val R² |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| `physics_baseline` | ✅ | 687 | 168 | 35.290 | 84.723 | 0.8246 |
| `gradient_boosting` |  | 687 | 168 | 44.556 | 79.183 | 0.8468 |
| `ridge_regression` |  | 687 | 168 | 46.132 | 79.095 | 0.8471 |

## 3. Nhận xét Kiến trúc (Zero Vendor Lock-in)

- **Local DuckDB** đạt độ trễ mili-giây (`< 20 ms`) cho tác vụ tương tác dashboard, chi phí `$0/tháng` và giữ cho dự án hoạt động vĩnh viễn sau khi hết Snowflake trial.
- **Real Cloud Snowflake** đảm nhận lưu trữ lịch sử tập trung, tính toán không gian chuẩn **Uber H3** (`MART_AIRSPACE_HEXGRID`), `ST_INTERSECTS`, **Dynamic Tables (`DT_AIRSPACE_HOURLY_KPI`)**, **Object Tagging (`DATA_DOMAIN`, `DATA_TIER`)** và **FinOps Resource Monitor (`FLIGHT_TRACKER_MONITOR`)**.
