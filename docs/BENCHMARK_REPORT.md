# 📊 Báo cáo Benchmark: Local DuckDB vs Real Cloud Snowflake & Aviation ML

- **Thời điểm đo:** `2026-12-02 13:32:11 UTC`
- **Local Engine:** DuckDB (nhúng in-process, `UTC` timezone)
- **Cloud Engine:** Snowflake Cloud (`LOGRBIS-FF02421`, `FLIGHT_WH XSMALL`, `USE_CACHED_RESULT = FALSE`)
- **Data Observability (`mart_pipeline_health`):** `status=HEALTHY` | `flights=1,804` | `airborne=1,632` | `verified_routes=27.88%` | `fact_states=5,205` | `sigmet_alerts=34`
- **Snowflake Enterprise Dynamic Table (`DT_AIRSPACE_HOURLY_KPI`):** `73` giờ/quốc gia đã tổng hợp tự động

## 1. Benchmark Hiệu năng Truy vấn SQL (Cold vs Warm Latency)

| Query ID | Mục đích | DuckDB Cold (ms) | DuckDB Warm (ms) | Snowflake Cold (ms) | Snowflake Warm (ms) | Kết quả Rows (DuckDB / Snowflake) |
| :--- | :--- | ---: | ---: | ---: | ---: | :---: |
| `Q1_Airspace_Overview` | Tổng quan không lưu (`flights_enriched`) | 2.24 | 0.49 | 87.02 | 86.11 | `1` / `1` |
| `Q2_Star_Schema_Airline_OLAP` | OLAP Star Schema (`fct_flight_states` JOIN `dim_airline` JOIN `dim_date`) | 11.27 | 8.43 | 229.50 | 167.22 | `15` / `15` |
| `Q3_Spatial_3D_Weather_Alerts` | Cảnh báo 3D SIGMET (`fct_weather_alerts`) | 6.71 | 6.38 | 102.12 | 88.45 | `1` / `1` |
| `Q4_Airspace_Hexgrid_Density` | Mật độ ô không phận (`mart_airspace_hexgrid` - DuckDB Grid vs Snowflake Uber H3) | 1.76 | 1.70 | 73.79 | 75.31 | `20` / `20` |
| `Q5_ML_Anomalies_ETA_Join` | Liên kết bảng AI/ML (`ML_FLIGHT_ANOMALIES` JOIN `ML_FLIGHT_ETA`) | 7.98 | 4.40 | 187.83 | 113.56 | `4` / `4` |

## 2. Kết quả Đối sánh Mô hình AI/ML trên Quỹ đạo Lịch sử Thật (`GroupShuffleSplit`)

| Model | Selected | Train Segments | Val Segments | Val MAE (km/h) | Val RMSE (km/h) | Val R² |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| `physics_baseline` | ✅ | 2064 | 478 | 25.252 | 71.664 | 0.8726 |
| `ridge_regression` |  | 2064 | 478 | 27.024 | 68.779 | 0.8827 |
| `gradient_boosting` |  | 2064 | 478 | 28.022 | 69.013 | 0.8819 |

## 3. Nhận xét Kiến trúc (Zero Vendor Lock-in)

- **Local DuckDB** đạt độ trễ mili-giây (`< 20 ms`) cho tác vụ tương tác dashboard, chi phí `$0/tháng` và giữ cho dự án hoạt động vĩnh viễn sau khi hết Snowflake trial.
- **Real Cloud Snowflake** đảm nhận lưu trữ lịch sử tập trung, tính toán không gian chuẩn **Uber H3** (`MART_AIRSPACE_HEXGRID`), `ST_INTERSECTS`, **Dynamic Tables (`DT_AIRSPACE_HOURLY_KPI`)**, **Object Tagging (`DATA_DOMAIN`, `DATA_TIER`)** và **FinOps Resource Monitor (`FLIGHT_TRACKER_MONITOR`)**.
