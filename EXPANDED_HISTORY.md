# Mở rộng dữ liệu lịch sử và chuẩn bị đánh giá tiếp theo

Trạng thái chốt ngày 16/10/2026: Gold 90 ngày đã lưu local/S3, có 5.672 dòng,
5.613 nhãn t+3 giờ và 5.088 dòng đủ lịch sử/nhãn. Run:
`cce44436-084d-4777-bb3c-ef8961b210b6`. Đã nạp PostgreSQL, đọc lại đối chiếu đủ
5.672 dòng và nạp lần hai không nhân bản. Dashboard phiên bản 3 hiện phục vụ
90 ngày; 11 truy vấn toàn lô và 11 truy vấn một trạm/ngày đều đạt. 36 kiểm thử đã đạt.
144 tệp Bronze khớp checksum local/S3. Bản backup sau cập nhật có 311 object;
hai database và SQLite Grafana đã qua phục hồi thử. Trở ngại hạn mức của phiên
trước đã được giải quyết. Hướng dẫn mở dự án: [HUONG_DAN_CHAY_DU_AN.md](HUONG_DAN_CHAY_DU_AN.md).

Phạm vi đợt này: 13/07–10/10/2026, gồm 90 ngày UTC. Giữ ba trạm từ lô thử trước
để kiểm tra độ liên tục theo thời gian, chưa mở rộng số trạm và chưa đại diện toàn
Đông Nam Á. Hai trạm Việt Nam là CMT8 và OceanPark (AirGradient); trạm Thái Lan
là Prabadang (Air4Thai).

## Dữ liệu thu thập thêm

| Đợt | CMT8 đạt chất lượng | OceanPark đạt chất lượng | Prabadang đạt chất lượng |
|---|---:|---:|---:|
| 13/07–11/08 | 720/720 giờ | 720/720 giờ | 288/720 giờ |
| 12/08–10/09 | 716/720 giờ | 716/720 giờ | 665/720 giờ |
| 11/09–10/10, lô đã có | 720/720 giờ | 720/720 giờ | 695/720 giờ |

Đợt đầu của Prabadang chỉ đạt 40%, dưới ngưỡng 80% đã dùng trong lô thử. Dữ liệu
gốc và các giờ đo hợp lệ được giữ trong Bronze/Silver; đợt đó không được đưa vào
Gold. Vì vậy số giờ thiếu trong Gold gồm cả giờ bị loại bởi quy tắc chọn trạm-đợt,
không được diễn giải toàn bộ là cảm biến không đo. Không nội suy PM2.5.

Mỗi đợt thu thập ERA5 hồi cứu và NOAA-20/21, gồm thêm một ngày cháy trước đầu
đợt để đủ cửa sổ 24 giờ. Vùng FIRMS được tính theo các trạm đạt tiêu chí của đợt đó.
Response rỗng hợp lệ được phân biệt với request thất bại; tệp có checksum và batch.

## Các thay đổi để chạy lặp lại

- `backfill_history.py`: cố định các trạm đã chọn, tối đa 31 ngày mỗi lần, kiểm tra
  tọa độ/cảm biến, phân trang giới hạn và báo cáo chất lượng. Cache OpenAQ ghép
  cả endpoint lẫn tham số để không dùng nhầm số đo của cảm biến khác.
- `process_history.py`: chạy context → Silver → ghép PM2.5/ERA5 → Gold tuần tự.
  Ghim mã history, quality và batch FIRMS, không chọn nhầm đợt theo thời gian sửa tệp.
- `combine_history_gold.py`: yêu cầu các khoảng ngày nối tiếp, không chồng hoặc
  hở; kiểm chứng checksum của từng Gold; chặn thay đổi tọa độ/định nghĩa đặc trưng.
  Sau khi ghép, tính lại target đúng timestamp t+3 giờ và lag/trung bình 24 giờ qua
  biên đợt. Thiếu một giờ vẫn để thiếu, không dịch nhãn sang hàng kế tiếp.
- `load_gold_postgres.py --gold-run ...`: nạp đúng phiên bản chỉ định và đọc lại
  kiểm tra toàn bộ nội dung. Các phiên bản 30 ngày và đánh giá MLflow cũ được giữ.
- Dashboard quan sát dùng cửa sổ ngày của Gold mới; tên bảng độ phủ không còn cố
  định “30 ngày” và giữ liên kết sang trang đánh giá cũ.

Ví dụ thu thập một đợt (tạo batch mới, chỉ chạy khi cần):

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe backfill_history.py --start 2026-07-13 --end 2026-08-11
.\.venv\Scripts\python.exe process_history.py --history-run <ma-history-vua-tao>
```

Ghép cần truyền từng `--gold-run`, ngày đầu và ngày cuối rõ ràng:

```powershell
.\.venv\Scripts\python.exe combine_history_gold.py --gold-run <gold-dot-1> --gold-run <gold-dot-2> --gold-run fed99f53-6a42-4754-8aaa-72820075f344 --start 2026-07-13 --end 2026-10-10
.\.venv\Scripts\python.exe load_gold_postgres.py --gold-run <gold-90-ngay>
.\.venv\Scripts\python.exe grafana_dashboard.py
```

## Giới hạn khi huấn luyện và đánh giá

Gold mở rộng là **dữ liệu phát triển hồi cứu**, không phải tập test độc lập mới.
Kết quả 05–10/10 đã được xem trước đó; bổ sung lịch sử cũ không làm tập test này
trở lại trạng thái chưa biết. Chưa huấn luyện lại hoặc thay mô hình MLflow trong đợt này.
`train_evaluate.py` chặn Gold ghép để tránh vô tình áp dụng quy tắc chia 30 ngày
vào 90 ngày và báo kết quả gây hiểu nhầm.

Trước khi huấn luyện lại cần chọn cohort đạt độ phủ trên **toàn bộ 90 ngày**;
không chỉ kiểm tra `complete_model_row` của từng giờ. Trường
`station_eligible_full_window` ghi điều kiện này. Hai trạm Việt Nam đạt; Prabadang
có dữ liệu Gold ở 60 ngày sau nhưng không đạt 80% trên toàn cửa sổ 90 ngày.

Bước đánh giá tiếp theo cần quy định trước mốc train/validation/test, khóa lựa chọn
mô hình trước khi xem test và chờ đủ dữ liệu của một giai đoạn sau tập test cũ.
Có thể dùng các tháng cũ để đánh giá cuốn chiếu phục vụ phát triển, nhưng không
gọi đó là kiểm chứng tương lai độc lập sau khi đã dùng kết quả để sửa mô hình.
ERA5 có độ trễ khoảng 5 ngày; ghi nhận lịch công bố/khả dụng vẫn cần thiết nếu
muốn chuyển sang dự báo trực tiếp. Dữ liệu 90 ngày chưa đủ chứng minh tính ổn định
theo mùa, và dự án chưa đối chứng hiệu chuẩn cảm biến AirGradient.

Nguồn: [Open-Meteo ERA5 và độ trễ](https://open-meteo.com/en/docs/historical-weather-api),
[giới hạn API OpenAQ](https://docs.openaq.org/using-the-api/rate-limits).
