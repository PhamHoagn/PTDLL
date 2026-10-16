# Hướng dẫn thu thập dữ liệu Bronze

Mở Docker Desktop, chờ Engine running rồi mở PowerShell trong `D:\PTDLL`.
Hai khóa FIRMS/OpenAQ phải có trong `.env`.

## Chạy lô thử

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe ingest.py
```

Mặc định lấy hai nguồn FIRMS NOAA-20/NOAA-21 trong một ngày, khám phá tối đa
ba trang metadata OpenAQ (100 trạm/trang), chọn ba trạm Đông Nam Á có PM2.5
và lấy số đo theo giờ trong bảy ngày gần nhất. Mỗi cảm biến giới hạn ba trang
(1.000 số đo/trang); nếu hết giới hạn khi vẫn còn dữ liệu, batch được đánh dấu
partial để tránh hiểu nhầm là đã thu thập đầy đủ.

Lựa chọn trạm ưu tiên thời điểm cập nhật gần nhất trong danh sách đã khám phá.
Đây là lô thử có giới hạn, chưa phải thu thập toàn bộ trạm Đông Nam Á.
Hình chữ nhật `95,-11,141,29` là bộ lọc địa lý thô; metadata OpenAQ được lọc
thêm theo mã quốc gia Đông Nam Á. Điểm cháy FIRMS vẫn có thể thuộc vùng biên
ngoài Đông Nam Á và cần lọc bằng polygon quốc gia ở bước Silver.

Open-Meteo lấy thời tiết tại các trạm đã chọn, gồm ngày trước và ngày hiện tại,
theo UTC và gió m/s. Đây là đầu ra mô hình thời tiết và có thể chứa dự báo;
không coi toàn bộ là số đo khí tượng thực hoặc đưa trực tiếp vào tập train.
Nếu không chọn được trạm, dùng tọa độ Bangkok với nhãn fallback.

## Thay đổi phạm vi

```powershell
.\.venv\Scripts\python.exe ingest.py --stations 5 --days 14 --max-pages 5
```

Phạm vi được giới hạn để kiểm soát số request: tối đa 20 trạm, 30 ngày
OpenAQ và 10 trang. FIRMS vẫn lấy một ngày cho mỗi vệ tinh.
Script có timeout, retry cho lỗi mạng/429/5xx và báo lỗi theo nguồn.

## Dữ liệu được lưu ở đâu

```text
D:\PTDLL\data\bronze\<source>\year=YYYY\month=MM\day=DD\<batch_id>\
  response.csv hoặc response.json
  manifest.json
```

S3 có bản tương ứng trong bucket `bronze`. File gốc được giữ theo từng batch
UUID; không ghi đè lô trước. Manifest ghi số bản ghi, thời điểm UTC, tham số
truy vấn, checksum SHA256 và lỗi. Manifest không chứa khóa API.

Bảng PostgreSQL `ingestion_batch` ghi `running`, `succeeded`, `partial` hoặc
`failed`. Số `record_count` bao gồm cả metadata OpenAQ; dùng báo cáo bên dưới
để xem riêng số đo PM2.5. CSV FIRMS chỉ có header vẫn là response hợp lệ với
0 bản ghi; chưa thể suy ra toàn vùng không có cháy.

## Kiểm tra dữ liệu

```powershell
.\.venv\Scripts\python.exe verify_bronze.py
.\.venv\Scripts\python.exe check_environment.py
.\.venv\Scripts\python.exe -m pytest test_ingestion.py -q
```

`verify_bronze.py` so sánh checksum của từng file local với S3 và thống kê
riêng metadata trạm, số đo PM2.5 theo giờ, mốc thời tiết.
Các dòng PASS không thay thế bước làm sạch/chuẩn hóa và đánh giá chất lượng
dữ liệu Silver.

## Sao lưu S3

```powershell
.\.venv\Scripts\python.exe storage_admin.py snapshot
```

Script tạo thư mục có timestamp trong `backups`, lưu nội dung file,
metadata và manifest. Lệnh khôi phục (có thể ghi đè object cùng tên):

```powershell
.\.venv\Scripts\python.exe storage_admin.py restore --folder D:\PTDLL\backups\s3-YYYYMMDDTHHMMSSZ
```

Chưa bật lịch tự động. Các batch hiện được chạy thủ công để chốt phạm vi
và chất lượng nguồn trước khi lên lịch định kỳ.

## Tài liệu API

- NASA FIRMS: https://firms.modaps.eosdis.nasa.gov/api/area/
- OpenAQ: https://docs.openaq.org/api
- Open-Meteo: https://open-meteo.com/en/docs
- SeaweedFS: https://github.com/seaweedfs/seaweedfs
