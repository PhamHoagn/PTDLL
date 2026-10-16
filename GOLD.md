# Gold thử nghiệm: PM2.5, khí tượng và điểm nóng vệ tinh

**Đã mở rộng lên 30 ngày:** Gold mới có 2.135 dòng tại ba trạm và đã nạp PostgreSQL.
Xem [MONTHLY_HISTORY.md](MONTHLY_HISTORY.md) để chạy luồng hiện tại. Các lệnh và số
liệu lô 44 giờ bên dưới được giữ làm tài liệu của bước thử ban đầu.

Chạy từ PowerShell sau khi Docker sẵn sàng:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe collect_gold_sources.py
.\.venv\Scripts\python.exe silver.py
.\.venv\Scripts\python.exe build_gold.py
New-Item -ItemType Directory -Path .pytest_tmp -Force | Out-Null
$goldTestTemp = Join-Path (Join-Path (Get-Location) '.pytest_tmp') ([guid]::NewGuid().ToString())
.\.venv\Scripts\python.exe -m pytest test_bounded_download.py test_gold_sources.py test_gold.py test_common_window.py test_silver.py test_ingestion.py -q --basetemp $goldTestTemp
```

Dừng chuỗi nếu một lệnh báo lỗi. Chạy lại collector có thể dùng lại các tệp FIRMS
đã tải và kiểm chứng SHA-256 trong batch trước, tạo batch mới có liên kết nguồn.
Batch bị gián đoạn vẫn được giữ nguyên để truy vết. Chỉ batch thành công mới vào Silver.

Tải HTTPS dùng `curl.exe` có sẵn trên Windows, mỗi lượt tối đa 60 giây và tối đa
hai lần thử. URL chứa khóa được truyền qua stdin, không in ra log hoặc đặt vào dòng
lệnh tiến trình. Nếu chỉ cần lấy ranh giới, chạy `collect_boundaries.py` độc lập.

Kết quả ngày 16/10/2026: 81.401 điểm nóng, 11 quốc gia; Gold run
`b052d9d4-1b2e-4a1e-b958-ab91c3fcb655` có 44 dòng, 41 target đúng giờ. Số điểm
phát hiện 100 km/24 giờ trong mẫu này là 0–7; trong 25 và 50 km đều bằng 0.
17 kiểm thử đạt; 39 tệp Bronze khớp SHA-256 giữa máy và S3. Bản sao lưu sau đợt
này: `backups/s3-20261016T100203Z`, gồm 90 object trong bốn bucket. Thư mục tạm
kiểm thử được đặt riêng trong dự án vì thư mục Temp mặc định gặp lỗi quyền truy cập.

`build_gold.py` sử dụng tập ứng viên chất lượng gần nhất trong `data/quality`, Silver
gần nhất chứa batch FIRMS lịch sử, và ranh giới của một batch thành công. Không tự
thay đổi lựa chọn trạm hoặc nới lỏng tiêu chí chất lượng. Luồng tháng dùng
`prepare_month_window.py` sau Silver để tạo tập ứng viên tương ứng.

## Định nghĩa thời gian và không gian

- `observed_at`: đầu giờ đo PM2.5; `period_end`: cuối giờ đo.
- `feature_cutoff_utc = period_end`: mốc tham chiếu cuối giờ. Không coi trung bình
  PM2.5 của một giờ là đã biết ngay đầu giờ đó. Chưa mô hình hóa độ trễ công bố thực tế.
- Cửa sổ điểm nóng: `[feature_cutoff_utc - 24 giờ, feature_cutoff_utc)`.
  Điểm đúng đầu cửa sổ được tính, điểm tại cuối cửa sổ hoặc sau đó bị loại.
- `target_pm25_3h`: PM2.5 của giờ có mốc bắt đầu đúng `observed_at + 3 giờ`, cùng
  cảm biến. `target_period_end_utc` ghi cuối giờ mục tiêu tương ứng.
- Khoảng cách là trắc địa WGS84 bằng `pyproj.Geod`, đơn vị km.
- `fire_detections_25km_24h`, `50km`, `100km`: số lần phát hiện NOAA-20/NOAA-21,
  tất cả mức confidence. Không diễn giải là số vụ cháy; chưa gộp điểm giữa hai vệ tinh.
- `frp_sum_100km_24h`: tổng FRP của các lần phát hiện trong 100 km (MW), không phải
  năng lượng đám cháy hay một ước lượng công suất đồng thời.
- `nearest_detection_km_within_100km_24h`: khoảng cách gần nhất trong vùng 100 km;
  để null nếu không có điểm, không diễn giải là khoảng cách gần nhất trên toàn cầu.

Collector lấy ngày rõ ràng theo tài liệu [FIRMS Area API](https://firms.modaps.eosdis.nasa.gov/api/area/).
Gold yêu cầu cả hai sản phẩm có response cho mọi ngày chạm cửa sổ 24 giờ; vùng truy
vấn phải chứa vùng đệm của trạm. `fire_api_window_complete` chỉ nói việc tải API đầy
đủ, không nói quan sát vệ tinh liên tục. Thiếu nguồn không được thay bằng số 0.

Ranh giới Natural Earth là dữ liệu public domain theo
[điều khoản nguồn](https://www.naturalearthdata.com/about/terms-of-use/), dùng gán quốc
gia cho trạm. Điểm nóng xuyên biên giới vẫn được tính theo bán kính.

## Đầu ra

`data/gold/<run_id>/station_hour_features.parquet` và `report.json`, đồng thời lưu
vào bucket `gold/station_hour/run_id=<run_id>/`. Parquet được đọc lại kiểm tra và
đối chiếu nội dung S3. Báo cáo chứa mã các run/batch đầu vào và checksum đầu ra.

`feature_row_complete` cho biết đủ đặc trưng tích hợp; `has_exact_3h_target` cho biết
có nhãn đúng giờ. `eligible_for_fire_ml` vẫn false vì mẫu ngắn và dữ liệu hồi cứu
chưa đáp ứng đánh giá mô hình. Không có bước huấn luyện, nạp bảng serving hay tạo
dashboard nghiệp vụ trong script này.
