# Hướng dẫn xử lý dữ liệu Silver

Chạy sau khi đã thu thập Bronze và Docker Engine đang hoạt động:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe silver.py
```

Mỗi lần chạy tạo thư mục mới `data\silver\<run_id>` và xuất bốn tập Parquet:

- `stations.parquet`: metadata trạm, lọc theo mã quốc gia Đông Nam Á.
- `air_quality.parquet`: PM2.5 theo cảm biến và giờ, đơn vị µg/m³.
- `weather.parquet`: thời tiết theo vị trí và giờ, gió m/s, nhiệt độ °C.
- `fire.parquet`: điểm cháy, FRP, tọa độ và thời điểm UTC.

Cùng thư mục có `quarantine.parquet`, `quality_report.json` và `report.html`.
Mở `report.html` trong trình duyệt để xem số bản ghi, cảnh báo và mẫu PM2.5.
Các Parquet được tải lên bucket `silver` và kiểm tra nội dung đọc lại.

## Quy tắc xử lý

Chỉ đọc batch Bronze có trạng thái `succeeded`, kiểm tra checksum trước khi
parse. Batch partial/failed chưa được đưa vào Silver. File Bronze không đổi.

Chuẩn hóa UTC và đơn vị đo. Thời gian PM2.5 lấy đầu khoảng quan sát; giữ cả
thời điểm cuối để xác nhận khoảng một giờ. Số đo không phải PM2.5, giá trị âm,
NaN/vô cực, tọa độ sai hoặc đơn vị chưa hỗ trợ được đưa vào quarantine.
Không nội suy dữ liệu thiếu hoặc cắt ngưỡng PM2.5 cao ở bước này.

Khóa loại trùng: station_id cho metadata; sensor_id + observed_at cho PM2.5;
station_id + observed_at + weather_kind + weather_model cho thời tiết;
vệ tinh + instrument + tọa độ + giờ
cho điểm cháy. Bản có ingested_at mới hơn được ưu tiên; nếu bằng nhau, sắp
xếp theo batch/file để kết quả xác định. Các cảm biến khác nhau tại cùng
trạm chưa được gộp thành một số station-hour.

Flag và coverage của OpenAQ được giữ nguyên. Coverage ngoài 0–100% tạo cảnh
báo trong báo cáo, không bị tự động cắt về 100%. Metadata provenance gồm
source_batch_id, source_file, ingested_at và is_synthetic.

Tọa độ yêu cầu thời tiết và tọa độ ô lưới Open-Meteo được lưu riêng.
Response Forecast được gắn `weather_kind=model_output`; response Archive ERA5
được gắn `weather_kind=reanalysis`, `weather_model=era5`.
Hai loại không được loại trùng với nhau. `valid_at_or_after_ingestion`
cho biết giờ dữ liệu nằm ở hoặc sau thời điểm thu thập. Dữ liệu trước thời
điểm thu thập vẫn là đầu ra mô hình, không trở thành quan sát trạm chỉ vì
cờ này bằng false. ERA5 hồi cứu có độ trễ công bố, cần xét khả năng có sẵn
feature tại thời điểm dự báo trước khi làm ML.

FIRMS hiện có 0 bản ghi trong batch thử, nên xuất Parquet rỗng với schema
thời gian/tọa độ đúng. Chưa lọc polygon quốc gia cho điểm cháy; cần bổ sung
boundary trước bước Gold để loại vùng nằm ngoài Đông Nam Á.

Báo cáo PostgreSQL `data_quality_result` ghi theo batch tham chiếu, với
`scope=full Silver run`. Các số tổng trong báo cáo không phải số riêng của
từng batch. Tạo version mới không làm tăng số hàng bên trong một dataset;
chỉ chọn một run khi dùng Silver, không nối tất cả run với nhau.

## Kiểm thử

```powershell
.\.venv\Scripts\python.exe -m pytest test_silver.py -q
```

Bước kế tiếp là chốt boundary và dữ liệu cháy lịch sử, rồi ghép thời gian/
không gian để tạo Gold. Hiện chưa có Gold, huấn luyện model hoặc dashboard
Grafana riêng; `report.html` là báo cáo Silver của lô thử.
Xem [HISTORICAL_DATA.md](HISTORICAL_DATA.md) để biết kết quả chọn trạm và ghép ERA5.
