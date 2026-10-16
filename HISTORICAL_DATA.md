# Kiểm tra chất lượng và khoảng dữ liệu lịch sử

## Kết quả ngày 14/10/2026

Hai cảm biến OpenAQ `1304255` và `1304268` có 333 số đo với coverage 2400%.
Response `/hours` có period một giờ nhưng coverage interval 24 giờ. Kiểm tra
thêm endpoint `/measurements` cho một ngày mẫu cho thấy coverage bất thường
cũng có trong dữ liệu gốc; đây không phải lỗi do Silver tự tính coverage.

Chưa đủ căn cứ kết luận PM2.5 của hai cảm biến sai. Giữ toàn bộ dữ liệu trong
Silver, giữ cảnh báo và tạm không chọn chúng vào tập có tiêu chí nghiêm ngặt.
Không đổi coverage thành 100% hoặc giả định đây là số đo độc lập theo ngày.

Cảm biến `5077838`, trạm `openaq:135`, có 157 số đo trong 167 giờ từ đầu tới
cuối dữ liệu, thiếu 10 giờ. Coverage là 100%, interval một giờ, không có flag.
Số giờ thiếu này chỉ tính bên trong cửa sổ quan sát, chưa tính phần biên của
khoảng API đã yêu cầu. Chọn trạm này để kiểm thử ghép trước Gold.

## ERA5 và khoảng chung

Đã tải ERA5 tại tọa độ ba trạm cho ngày 07–09/10/2026 (UTC), 216 mốc giờ.
Ngày 09/10 trả giá trị thiếu: 72 mốc cho ba trạm được đưa vào quarantine.
144 mốc ERA5 ngày 07–08/10 hợp lệ. ERA5 là tái phân tích khí tượng hồi cứu,
không phải dự báo thời gian thực hoặc số đo tại trạm.

Khoảng chung của cả ba trạm và ERA5 hợp lệ:

```text
2026-10-07 04:00 UTC → 2026-10-08 23:00 UTC
```

- 44 giờ mỗi trạm, tổng 132 dòng ghép PM2.5/ERA5.
- 44 dòng của `openaq:135` đạt bộ tiêu chí nghiêm ngặt.
- 41 dòng có target PM2.5 ở đúng t+3 giờ trong cùng cửa sổ.

Target được ghép theo cảm biến và timestamp chính xác, không dịch ba dòng
qua giờ bị thiếu. Không nội suy giá trị PM2.5 trong bước này.

ERA5 công bố trễ khoảng năm ngày; script thêm một ngày dự phòng cho lần tải
sau để tránh ngày mới nhất chưa đầy đủ. Không sử dụng ERA5 hồi cứu làm bằng
chứng rằng hệ thống dự báo online có các feature này sẵn tại thời điểm t.

## Các lệnh chạy

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe audit_sources.py
.\.venv\Scripts\python.exe audit_openaq_api.py
.\.venv\Scripts\python.exe historical_weather.py
.\.venv\Scripts\python.exe silver.py
.\.venv\Scripts\python.exe prepare_common_window.py
```

Hai lệnh audit dùng để kiểm tra nguồn; audit API có gọi mạng và lưu Bronze.
`historical_weather.py` tự lấy khoảng từ run Silver mới nhất, giới hạn 31
ngày và tối đa ba trạm của lô thử hiện tại. Mỗi lần chạy tạo batch mới.
`prepare_common_window.py` không gọi API; chỉ ghép dữ liệu đã có trong Silver.

Các file nằm ở `data\quality\<run_id>` và bucket S3 `silver/quality/<run_id>`:

- `pm25_era5_alignment.parquet`: tất cả dòng ghép, giữ cờ chất lượng.
- `strict_quality_candidates.parquet`: dòng đạt tiêu chí, kèm target t+3 giờ.
- `report.json` và `report.html`: số giờ thiếu, ghép được và lựa chọn cảm biến.

Tiêu chí nghiêm ngặt: không synthetic/flag, coverage 0–100%, completeness
75–100%, expected/observed interval một giờ, đủ năm biến weather. Đây là
quy tắc dự án để chọn lô thử, không phải quy định chất lượng chính thức OpenAQ.

## Phần còn cần trước Gold và ML

**Cập nhật 16/10/2026:** Đã hoàn thành lấy FIRMS ngày 06–08/10 (81.401 điểm nóng),
ranh giới 11 quốc gia và Gold thử nghiệm 44 dòng/41 target. Xem [GOLD.md](GOLD.md)
và [TIEN_DO_VA_KE_HOACH.md](TIEN_DO_VA_KE_HOACH.md). Đoạn dưới ghi lại hạn chế tại
thời điểm kiểm tra ban đầu ngày 14/10; việc thiếu FIRMS đã được xử lý, giới hạn
độ dài dữ liệu cho ML vẫn còn.

Chưa có điểm cháy và xác nhận độ phủ FIRMS cho ngày 07–08/10/2026. Response
FIRMS rỗng của lô gần hiện tại không được dùng để đặt fire_count=0 cho lịch sử.
Cần kiểm tra data availability, lấy FIRMS đúng ngày và tải boundary quốc gia
trước khi tính các đặc trưng không gian. Khoảng 44 giờ chỉ đủ kiểm thử phép
ghép, không đủ chia train/validation/test hoặc phân tích theo mùa.

## Tài liệu nguồn

- OpenAQ hourly: https://docs.openaq.org/api/operations/sensor_hourly_measurements_get_v3_sensors__sensors_id__hours_get
- ERA5 qua Open-Meteo: https://open-meteo.com/en/docs/historical-weather-api
