# Pipeline dữ liệu cháy rừng và PM2.5

Cập nhật 30/10/2026 từ mã nguồn và tệp dữ liệu local. Tài liệu này hợp nhất `INGESTION.md`, `SILVER.md`, `HISTORICAL_DATA.md`, `GOLD.md`, `MONTHLY_HISTORY.md`, `EXPANDED_HISTORY.md`. Các mốc thử nghiệm cũ nằm trong báo cáo chi tiết; không xem chúng là trạng thái mới nhất.

## 1 Phạm vi đã kiểm chứng

Ngày 30/10 đã đọc Parquet Gold và kiểm tra SHA-256 với report: run `cce44436-084d-4777-bb3c-ef8961b210b6`, 5.672 dòng, 5.613 nhãn t+3 giờ, 5.088 dòng đủ lịch sử và nhãn; cửa sổ 13/07–10/10/2026 UTC. Đây là dữ liệu hồi cứu, không phải dự báo trực tiếp.

| Trạm | Dòng Gold trên 2.160 giờ | Ghi chú |
|---|---:|---|
| CMT8 `openaq:3276359` | 2.156 | AirGradient; chưa đối chứng hiệu chuẩn |
| OceanPark `openaq:6123215` | 2.156 | AirGradient; chưa đối chứng hiệu chuẩn |
| Prabadang `openaq:135` | 1.360 | Air4Thai; đợt tháng đầu không đạt tiêu chí chọn |

Giờ thiếu trong Gold bao gồm giờ bị loại bởi điều kiện chọn trạm/đợt; không đồng nhất với cảm biến không đo. Hai trạm Việt Nam đạt điều kiện độ phủ toàn kỳ; Prabadang không đạt. Không suy rộng ba trạm thành mẫu đại diện Đông Nam Á.

## 2 Điều kiện chạy

Docker Engine hoạt động; Python trong `D:\PTDLL\.venv`; PostgreSQL và S3 sẵn sàng. Các collector cần `FIRMS_MAP_KEY`, `OPENAQ_API_KEY` trong `.env`. Xem [môi trường Python](../PYTHON_SETUP.md) và [hướng dẫn vận hành](../HUONG_DAN_CHAY_DU_AN.md).

Các lệnh dưới đây mô tả thao tác khi cần tạo dữ liệu mới; đợt rà soát tài liệu này không thực thi ingestion, training, nạp DB hoặc restore.

## 3 Bronze

`ingest.py` có lớp `Batch` để lưu CSV/JSON nguyên bản, tham số request, endpoint đã che khóa, timestamp, số dòng, SHA-256 và trạng thái. Local và S3 cùng giữ bản dữ liệu. PostgreSQL `ingestion_batch` theo dõi `running/succeeded/partial/failed`.

```text
data/bronze/<source>/year=YYYY/month=MM/day=DD/<batch_id>/
  <response.csv hoặc response.json>
  manifest.json
```

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe ingest.py --stations 3 --days 7 --max-pages 3
.\.venv\Scripts\python.exe verify_bronze.py
```

Lô thử lấy hai sản phẩm FIRMS trong một ngày, PM2.5 tối đa bảy ngày mặc định và thời tiết model output. Đây không phải bộ dữ liệu lịch sử đã căn chỉnh. Giới hạn CLI: 1–20 trạm, 1–30 ngày PM2.5, 1–10 trang; vượt giới hạn phân trang số đo phải báo lỗi. `fetch()` thử tối đa ba lần cho lỗi mạng/timeout và một số HTTP 429/5xx. `bounded_download.py` dùng curl với timeout hữu hạn và truyền URL chứa khóa qua stdin. Collector OpenAQ lịch sử có chính sách riêng, thường chỉ một lần thử để hạn chế gọi dồn.

CSV chỉ có header là response rỗng hợp lệ; request lỗi là thiếu nguồn. Hai trạng thái không được cùng chuyển thành số điểm nóng bằng 0. Bản sao S3 không thay thế backup toàn hệ thống; xem [sao lưu](../BACKUP_RESTORE.md).

## 4 Silver và chất lượng

`silver.load_payloads()` chỉ đọc batch `succeeded`, kiểm tra checksum; `transform()` chuẩn hóa UTC, đơn vị và miền giá trị; `write_outputs()` tạo run mới local/S3 và kiểm tra đọc lại.

```powershell
.\.venv\Scripts\python.exe silver.py
```

| Dataset | Khóa loại trùng | Dữ liệu chính |
|---|---|---|
| `stations.parquet` | station_id | Tọa độ, quốc gia, nguồn |
| `air_quality.parquet` | sensor_id, observed_at | PM2.5 µg/m³, period_end, coverage, flags |
| `weather.parquet` | station_id, observed_at, weather_kind, weather_model | °C, %, mm, m/s, hướng gió |
| `fire.parquet` | satellite, instrument, latitude, longitude, observed_at | FRP, confidence, thời gian phát hiện |

Đầu ra tại `data/silver/<run_id>` kèm `quarantine.parquet`, `quality_report.json`, `report.html`. Provenance gồm batch, file, thời gian ingest và `is_synthetic`. Ưu tiên bản ingest mới hơn; batch/file làm thứ tự phụ khi bằng timestamp. Không nối các snapshot Silver thành một dataset.

PM2.5 âm, đơn vị không hỗ trợ, timestamp thiếu múi giờ, tọa độ hoặc giá trị không hữu hạn bị từ chối. Không tự nội suy PM2.5, không cắt ngưỡng giá trị cao, không sửa coverage bất thường thành 100%. Weather forecast và ERA5 được giữ riêng bằng kind/model. Báo cáo DQ trong PostgreSQL có scope toàn run dù tham chiếu từng batch; không cộng các dòng đó để đếm tổng lỗi.

`quality_mask()` trong `prepare_common_window.py` yêu cầu: không synthetic/flag; coverage 0–100%; completeness 75–100%; expected/observed interval một giờ. Đây là tiêu chí kỹ thuật của dự án, không phải chứng nhận của nhà cung cấp. Báo cáo nguồn từng ghi coverage 2400%; giữ nguyên nguồn và loại khỏi cohort nghiêm ngặt.

## 5 Chọn cửa sổ lịch sử

`expand_history.py` khám phá tối đa ba trang metadata mỗi quốc gia VN/TH/ID, thử tối đa ba trạm mỗi quốc gia, một cảm biến PM2.5 mỗi địa điểm. Bộ chọn kiểm tra quốc gia/tọa độ bằng polygon và yêu cầu ít nhất 80% giờ hợp lệ trên toàn khoảng yêu cầu. Đây là khảo sát có giới hạn.

`backfill_history.py` tái sử dụng cohort từ history run trước, tối đa 31 ngày mỗi đợt. Cache OpenAQ phải khớp endpoint, tham số và checksum. `collect_month_context.py` lấy ERA5 và FIRMS có thêm ngày trước đầu cửa sổ để tính 24 giờ quá khứ. Phải kiểm tra availability trước khi tải; không giả định API hiện còn cung cấp mọi ngày lịch sử.

Luồng khuyến nghị khi đã có cohort:

```powershell
.\.venv\Scripts\python.exe backfill_history.py --start 2026-07-13 --end 2026-08-11
# Sao chép HISTORY_RUN vừa xuất; chạy từng lệnh và dừng khi có lỗi.
.\.venv\Scripts\python.exe process_history.py --history-run <history_uuid>
```

`process_history.py` lần lượt chạy context → Silver → `prepare_month_window.py` → Gold; ghim history, quality và fire batch. Một số bước vẫn chọn Silver/boundary theo mtime nên chưa đảm bảo chạy đồng thời an toàn. Không chạy nhiều pipeline chung thư mục trước khi bổ sung cơ chế khóa và manifest đầu vào đầy đủ.

Cửa sổ theo UTC `[ngày đầu 00:00, ngày sau ngày cuối 00:00)`. Không dùng `23:59:59` làm mốc API cuối tháng. `align_month()` ghép weather theo station/timestamp, không thu hẹp toàn bộ cửa sổ theo trạm ngắn nhất; giữ thống kê missing từng trạm.

## 6 Gold và data dictionary

`build_gold.py` đọc ứng viên nghiêm ngặt, kiểm chứng batch FIRMS và Silver tương ứng, kiểm tra đủ sản phẩm/ngày và vùng đệm trước khi tính đặc trưng bằng WGS84 geodesic.

```powershell
.\.venv\Scripts\python.exe build_gold.py --quality-run <quality_uuid> --fire-batch <fire_batch_uuid>
```

| Trường | Ngữ nghĩa |
|---|---|
| observed_at / period_end | Đầu/cuối giờ đo PM2.5, UTC |
| feature_cutoff_utc | period_end; PM2.5 trung bình cả giờ chỉ có sau cuối giờ |
| target_pm25_3h | Số đo cùng cảm biến đúng observed_at + 3h; không phải dự báo |
| target_period_end_utc | Cutoff + 3h, cuối giờ nhãn |
| fire_detections_25/50/100km_24h | Số lần phát hiện trong bán kính, cửa sổ `[cutoff−24h, cutoff)` |
| frp_sum_100km_24h | Tổng FRP các lần phát hiện; không phải tổng năng lượng cháy |
| nearest_detection_km_within_100km_24h | Khoảng cách nhỏ nhất trong 100 km; null nếu không có phát hiện |
| pm25_lag_1h / pm25_lag_3h | Đúng giờ trước đó, không dịch theo số hàng qua khoảng trống |
| pm25_mean_24h | Trung bình giờ hiện tại và 23 giờ trước, chỉ khi đủ 24 giờ |
| fire_api_window_complete | Đủ phản hồi API cho sản phẩm/ngày; không chứng minh quan sát không mây |
| complete_model_row | Đủ đặc trưng lịch sử/nhãn theo code; không chứng nhận tập ML đạt yêu cầu |
| station_eligible_full_window | Cohort đạt độ phủ toàn cửa sổ Gold ghép |
| retrospective_only | Chỉ dùng hồi cứu; chưa chứng minh feature sẵn có lúc dự báo |

Ranh giới 11 quốc gia dùng để gán quốc gia cho trạm. Giữ phát hiện xuyên biên giới trong bán kính. Đếm điểm vệ tinh không bằng đếm vụ cháy; hai sản phẩm có thể quan sát cùng vùng, các cửa sổ giờ chồng nhau.

Đầu ra: `data/gold/<run_id>/station_hour_features.parquet`, `report.json`; S3 `gold/station_hour/run_id=<run_id>/`. Chỉ dùng run có checksum khớp. Ghép các đợt không chồng, không hở và cùng định nghĩa feature/boundary:

```powershell
.\.venv\Scripts\python.exe combine_history_gold.py --gold-run <gold_1> --gold-run <gold_2> --gold-run <gold_3> --start 2026-07-13 --end 2026-10-10
```

`combine()` tính lại lag, rolling và target qua biên đợt; chặn khóa trùng và thay đổi metadata trạm. Không nội suy giờ thiếu. Các UUID trong ví dụ phải thay bằng run thực tế.

## 7 Serving và ML

```powershell
.\.venv\Scripts\python.exe load_gold_postgres.py --gold-run cce44436-084d-4777-bb3c-ef8961b210b6
.\.venv\Scripts\python.exe grafana_dashboard.py
```

Loader xác minh hash, nạp trong transaction, khóa `(run_id,sensor_id,observed_at)`, chặn cùng run khác hash và đọc lại cả payload/cột có kiểu. `analytics.latest_station_hour` là phiên bản tạo mới nhất đã được nạp, không phải dữ liệu live. Bảng này là bảng PostgreSQL thường; hypertable trong SQL init chưa phải đích loader.

```sql
SELECT observed_at AS time, station_id, pm25_ugm3
FROM analytics.latest_station_hour
ORDER BY time, station_id;
```

Mô hình hiện có dùng Gold 30 ngày `fed99f53-6a42-4754-8aaa-72820075f344`; báo cáo `data/evaluation/3b73d464-3447-4faf-bb95-4188b33c9b89/report.json`. Chưa có thí nghiệm mới trên Gold 90 ngày. `train_evaluate.py` chặn Gold ghép, vì quy tắc chia tập còn cố định 18/6/6 ngày. Không bỏ chặn trước khi thiết kế giao thức mới. Xem [đánh giá ML](../MODEL_EVALUATION.md).

## 8 Giới hạn và nguồn

ERA5 là hồi cứu, không dùng làm bằng chứng dự báo online. Dữ liệu test tháng 10 đã được xem; thêm tháng cũ không làm test này trở lại độc lập. Quy mô hiện tại chưa đạt mục tiêu khoảng 100.000 station-hour thật trong đề xuất CSDL. Bản ghi synthetic chỉ được phép dùng benchmark riêng.

Nguồn API và quyền sử dụng cần kiểm tra lại trước đợt thu thập: [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/api/area/), [OpenAQ](https://docs.openaq.org/api), [Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api), [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/). Giữ provider/license từng trạm trong report khi mở rộng.
