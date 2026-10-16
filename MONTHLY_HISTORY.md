# Mở rộng dữ liệu lịch sử và nạp PostgreSQL

Đã chạy ngày 16/10/2026 cho cửa sổ **11/09–10/10/2026 UTC**, 30 ngày, 720 giờ/trạm.
Đây là dữ liệu hồi cứu để phát triển và đánh giá pipeline, chưa có dự báo mô hình.

## Kết quả

| Trạm | Nguồn qua OpenAQ | Giờ PM2.5 đạt tiêu chí trong Gold | Thiếu trên 720 giờ | Nhãn đúng t+3 giờ |
|---|---|---:|---:|---:|
| CMT8, Việt Nam (`3276359`) | AirGradient | 720 | 0 | 717 |
| OceanPark, Việt Nam (`6123215`) | AirGradient | 720 | 0 | 717 |
| Prabadang, Thái Lan (`135`) | Air4Thai | 695 | 25 | 681 |

- Gold: **2.135 dòng**, **2.115 nhãn** đúng t+3 giờ; **1.931 dòng** có thêm đủ độ
  trễ PM2.5 và trung bình 24 giờ. Không tự bù giờ thiếu.
- Đã tải 2.160 mốc ERA5 (720 giờ × ba trạm) và 7.594 điểm phát hiện FIRMS trong
  hộp `98,8,109,23`, từ 10/09 đến 10/10, gồm lịch sử 24 giờ trước đầu cửa sổ.
  Số điểm trong 100 km/24 giờ ở các trạm dao động 0–62. Đây là vùng nhỏ hơn đợt
  trước nên không so sánh tổng 7.594 với 81.401 như một xu hướng cháy theo thời gian.
- Đã nạp PostgreSQL và đọc lại đối chiếu toàn bộ dòng, cả cột có kiểu và payload.
  Chạy nạp lần hai vẫn giữ đúng 2.135 dòng, không nhân bản.
- Run Gold: `fed99f53-6a42-4754-8aaa-72820075f344`.
- Báo cáo ghép: `data/quality/fc4266f6-1eb4-499d-a57a-2551be63ecf3/report.html`.
- Báo cáo khảo sát: `data/history/40093359-b264-4c5d-bc07-f9ef212bbc62/report.json`.

Kiểm tra API ở biên cuối tháng cho thấy dùng `datetime_to=23:59:59` bỏ sót giờ
23:00–00:00. Đã sửa thành 00:00 ngày kế tiếp, rồi lọc `observed_at` trong cửa sổ
nửa kín `[ngày đầu 00:00, ngày sau ngày cuối 00:00)`. `check_month_edges.py` đã
lấy bổ sung và lưu bằng chứng cho cả ba trạm. Vì vậy khảo sát ban đầu ghi 719 giờ
ở hai trạm Việt Nam, nhưng Gold cuối có đủ 720 giờ. Trạm 135 có 695 giờ sau hợp nhất,
thiếu thực tế 25 giờ trong cửa sổ. Mỗi dòng vẫn mang batch nguồn.

## Chọn trạm và giới hạn chất lượng

Đã lấy 452 bản ghi metadata trong khảo sát Việt Nam, Thái Lan, Indonesia và thử
lịch sử của chín trạm. Thái Lan dừng ở ba trang × 100 trạm, chưa khảo sát hết.
Lựa chọn có giới hạn, ưu tiên trạm có metadata bao trùm tháng và phân bố khác nhau;
không phải mẫu đại diện toàn quốc hay toàn Đông Nam Á. Mỗi địa điểm chỉ thử một
cảm biến PM2.5; việc cảm biến được thử thiếu dữ liệu không chứng minh mọi cảm biến
khác tại địa điểm đó đều thiếu dữ liệu.

Điều kiện chọn lô mở rộng: ít nhất 80% của **toàn bộ 720 giờ** đạt tiêu chí PM2.5
đã định nghĩa trong `HISTORICAL_DATA.md`. Đây là ngưỡng kỹ thuật dự án, không phải
chứng nhận chất lượng đo chính thức. Hai trạm AirGradient có độ đầy đủ tốt nhưng
chưa được đối chứng hiệu chuẩn trong dự án; khi đánh giá mô hình cần báo cáo theo
trạm/nguồn, không mặc định tương đương trạm quan trắc tham chiếu.

Phát hiện bản ghi `openaq:6315887` có mã quốc gia Indonesia nhưng tọa độ khoảng
43,6°B/25,4°Đ. Dữ liệu nguồn được giữ để truy vết; kiểm tra ranh giới đánh dấu sai
khớp và không đưa trạm vào tập tháng/Gold. Bộ chọn trạm đã được bổ sung kiểm tra
ranh giới trước khi tải cho lần khảo sát tiếp theo. Silver vẫn giữ metadata nguồn;
không tự đổi quốc gia hoặc chỉnh tọa độ.

Hai trạm Thái Lan mới khảo sát có coverage bất thường nên không được chọn; những
trạm khác chưa đủ độ đầy đủ cũng được ghi rõ trong báo cáo. Không sửa coverage về
100% và không lấp giá trị PM2.5 để làm đẹp tỷ lệ.

## Đặc trưng quá khứ

- `pm25_lag_1h`, `pm25_lag_3h`: đúng timestamp trước 1/3 giờ, cùng cảm biến.
- `pm25_mean_24h`: trung bình 24 giờ đo đã hoàn tất, gồm giờ hiện tại và 23 giờ
  trước đó. Chỉ có giá trị khi đủ 24 giờ hợp lệ; thiếu giờ để null.
- `pm25_valid_hours_24h`: số giờ hợp lệ trong cửa sổ trên.
- `complete_model_row`: đủ đặc trưng cơ sở, độ trễ/trung bình và target; không có
  nghĩa mô hình đã được huấn luyện hay tập dữ liệu đã đại diện theo mùa.

Mốc tham chiếu vẫn là **cuối giờ PM2.5**. ERA5 và NRT lịch sử là dữ liệu hồi cứu;
chưa kiểm chứng chúng đã sẵn có tại đúng thời điểm dự báo thực tế.

## Chạy lại

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe expand_history.py --start 2026-09-11 --end 2026-10-10
.\.venv\Scripts\python.exe collect_month_context.py
.\.venv\Scripts\python.exe silver.py
.\.venv\Scripts\python.exe prepare_month_window.py
.\.venv\Scripts\python.exe build_gold.py
.\.venv\Scripts\python.exe load_gold_postgres.py
```

Chạy từng lệnh và dừng nếu báo lỗi. `expand_history.py` gọi OpenAQ, tạo khảo sát
mới và chọn trạm theo metadata lúc chạy; có thể khác lựa chọn cũ. `collect_month_context.py`
đọc khảo sát mới nhất, chỉ tải khí tượng cho trạm đạt tiêu chí, lấy FIRMS từng đoạn
tối đa năm ngày và tái sử dụng tệp đã có nếu tham số/checksum khớp. Báo cáo/batch cũ
không bị thay thế. `prepare_month_window.py` giữ cửa sổ 30 ngày rõ ràng, không thu
hẹp theo trạm có chuỗi ngắn nhất như lô thử ban đầu.

Với dữ liệu đã có, chỉ cần các lệnh từ `silver.py` trở xuống để tạo phiên bản mới.
`load_gold_postgres.py` có thể chạy lại cùng run mà không nhân bản.

## Truy vấn cho Grafana

Nguồn SQL: `analytics.latest_station_hour`. Đây là **phiên bản Gold nạp gần nhất**,
không phải dữ liệu thời gian thực mới nhất. Các phiên bản đầy đủ ở
`analytics.station_hour`; thông tin phiên bản/hash/nguồn ở `analytics.gold_run`.

```sql
SELECT observed_at AS time, station_id, pm25_ugm3
FROM analytics.latest_station_hour
ORDER BY time, station_id;

SELECT station_id, count(*) AS so_gio,
       avg(pm25_ugm3) AS pm25_trung_binh,
       max(fire_detections_100km_24h) AS diem_nong_100km_24h_cao_nhat
FROM analytics.latest_station_hour
GROUP BY station_id;
```

`target_pm25_3h` là **số đo thực tế tương lai dùng làm nhãn**, không hiển thị thành
dự báo. Bảng serving mới nằm trong schema `analytics`, có khóa run/cảm biến/giờ;
bảng `environment_observation_hourly` ban đầu chưa được nạp để tránh nhầm ngữ nghĩa
các trường cháy cũ chưa ghi cửa sổ thời gian. Các tệp Gold trên S3 có thể dùng tái
nạp bảng analytics; bản sao S3 không thay thế bản sao lưu PostgreSQL đầy đủ.

## Kiểm chứng và bước tiếp

24 kiểm thử đạt: chọn trạm, ranh giới, cửa sổ đủ tháng và biên cuối, chia đoạn FIRMS, timestamp
target, khoảng cách, giờ thiếu, độ trễ không lấy tương lai, đơn vị và bảo vệ khóa.
Đã kiểm tra đọc lại Parquet/S3 và nạp PostgreSQL hai lần không nhân bản.
Toàn bộ 95 tệp Bronze khớp SHA-256 giữa ổ D và S3. Bản sao S3 cuối đợt này:
`backups/s3-20261016T102941Z`, gồm 186 object trong bốn bucket.

Bước tiếp theo là xây dashboard nghiệp vụ với dữ liệu tháng đã có. Sau đó chuẩn bị
chia train/validation/test theo thời gian và khoảng cách an toàn cho nhãn t+3 giờ,
so sánh baseline giữ nguyên PM2.5 với mô hình. Cần nhiều tháng hơn để đánh giá mùa
và khả năng khái quát; chưa có kết quả độ chính xác mô hình ở giai đoạn này.

## Ghi nguồn

- Dữ liệu PM2.5 truy cập qua [OpenAQ](https://docs.openaq.org/api), giữ provider và
  license trong báo cáo. CMT8: AirGradient / Thomas Versteeg, CC BY 4.0;
  OceanPark: AirGradient / srgillo, CC BY 4.0; Prabadang: Air4Thai qua OpenAQ.
- API OpenAQ được gọi có giãn cách; tham khảo [giới hạn API](https://docs.openaq.org/using-the-api/rate-limits).
- [ERA5 qua Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api).
- [NASA FIRMS Area API](https://firms.modaps.eosdis.nasa.gov/api/area/).
