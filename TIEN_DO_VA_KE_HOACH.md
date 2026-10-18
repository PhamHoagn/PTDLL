# Nhận xét hướng đi và kế hoạch triển khai

Cập nhật ngày 16/10/2026. Đây là hệ thống đang phát triển, chưa phải bản hoàn thiện.

**Bổ sung mới nhất — vận hành:** `monitor_system.py` đã chạy thật, 6/6 nhóm kiểm
tra đạt; tạo HTML/JSON tiếng Việt dưới `data/operations`. Thêm 11 kiểm thử, toàn
bộ suite hiện tại 47 kiểm thử đạt. `pyproject.toml` ngăn pytest quét nhầm bản mã
nguồn trong backup. Chưa cài lịch chạy nền, chưa gửi cảnh báo hoặc thay đổi dữ
liệu/mô hình. Backup cũ chưa chứa mã giám sát mới. Xem mục 19 của báo cáo chi tiết
và mục 11 hướng dẫn chạy để sử dụng lệnh và hiểu giới hạn.

**Trạng thái mới nhất:** đã tạo Gold 90 ngày (13/07–10/10/2026), run
`cce44436-084d-4777-bb3c-ef8961b210b6`, gồm 5.672 dòng, 5.613 nhãn đúng t+3 giờ,
5.088 dòng đủ lịch sử và nhãn. Hai trạm Việt Nam đạt độ phủ toàn kỳ; Thái Lan chỉ
có hai đợt được đưa vào Gold. 36 kiểm thử đạt. Đã nạp đủ 5.672 dòng vào PostgreSQL,
đọc lại đối chiếu và nạp lại không nhân bản. Dashboard phiên bản 3 phục vụ 90 ngày,
11 truy vấn toàn lô và 11 truy vấn một trạm/ngày đều đạt. Đã kiểm chứng 144 tệp
Bronze local/S3; backup mới có 311 object, phục hồi database và SQLite Grafana đạt.
Trở ngại hạn mức của phiên trước đã được giải quyết. Dự án và tài liệu ở `D:\PTDLL`.
Báo cáo: [BAO_CAO_CHI_TIET_PTDLL_2026_10_16.md](BAO_CAO_CHI_TIET_PTDLL_2026_10_16.md).
Hướng dẫn chạy: [HUONG_DAN_CHAY_DU_AN.md](HUONG_DAN_CHAY_DU_AN.md).

## Nhận xét

Hướng đi phù hợp: kiểm chứng dữ liệu thực trước, sau đó mới xây đặc trưng, dashboard
và mô hình. Windows + Docker Desktop/WSL2 đang đủ cho lô thử; Python chạy trên Windows
trong `.venv`, các dịch vụ chạy trong Docker. Chưa cần thêm một máy ảo riêng.

Điểm tốt là dữ liệu gốc được giữ nguyên, có checksum, batch, phiên bản Silver và bản
sao S3. Những giá trị coverage bất thường và khí tượng thiếu được ghi nhận, không
tự sửa thành hợp lệ. Điểm yếu hiện tại là số trạm và độ dài chuỗi thời gian còn nhỏ;
đã có dashboard dữ liệu thật và đánh giá mô hình hồi cứu, nhưng mô hình được chọn
chưa vượt baseline trên tập test và chưa sẵn sàng dự báo chính thức.

Luồng dữ liệu thật từ thu thập đến dashboard và đánh giá đã chạy được. Cần củng cố
khả năng phục hồi, mở rộng chuỗi lịch sử và đánh giá ngoài mẫu. Chưa mở rộng
Kafka/MongoDB/Spark chỉ để tăng số công nghệ. Nếu tiêu chí chấm trong tài liệu yêu cầu
Spark/Sedona, cần bổ sung và đo hiệu năng sau khi quy tắc ghép đã được kiểm chứng trên lô nhỏ.

## Đã làm được trước đợt này

| Phần | Bằng chứng và giới hạn |
|---|---|
| Môi trường | Python 3.12, Docker, PostgreSQL/PostGIS/Timescale, S3, MLflow, Grafana đã chạy được; cần bật Docker khi làm việc |
| Bronze | Thu thập OpenAQ, FIRMS và khí tượng, lưu nội dung gốc cùng checksum, tham số và batch |
| Silver | Chuẩn hóa UTC, đơn vị, tọa độ; loại trùng; giữ quarantine và báo cáo chất lượng |
| Kiểm tra OpenAQ | 490 dòng PM2.5; 333 dòng có coverage 2400% từ API nguồn, giữ lại nhưng loại khỏi tập nghiêm ngặt |
| Ghép lịch sử | 132 dòng PM2.5–ERA5 tại ba trạm trong 44 giờ; một trạm có 44 dòng đạt tiêu chí, 41 target đúng t+3 giờ |
| Lưu trữ | Đã kiểm tra S3 giữ dữ liệu qua restart/tạo lại container và kiểm chứng SHA-256 |
| Chưa hoàn thành | Dashboard nghiệp vụ, tập huấn luyện đủ dài, mô hình thật, lịch chạy tự động và kiểm thử phục hồi toàn hệ thống |

## Đợt triển khai hiện tại

1. Kiểm tra và khởi động lại Docker khi đang tắt.
2. Lấy NOAA-20 và NOAA-21 theo từng ngày 06–08/10/2026, gồm phần lịch sử 24 giờ
   trước cửa sổ PM2.5. Lưu bằng chứng availability; kiểm tra ngày, vùng và checksum.
3. Tải ranh giới Natural Earth 1:10m của 11 quốc gia Đông Nam Á để gán vùng cho trạm.
4. Tạo Gold thử nghiệm: số điểm nóng trong bán kính 25/50/100 km, tổng FRP trong
   100 km và khoảng cách đến điểm gần nhất trong 100 km, với cửa sổ 24 giờ.
5. Kiểm tra biên thời gian, khoảng cách trắc địa, thiếu nguồn và nguồn rỗng;
   ghi kết quả chạy thực tế vào báo cáo `data/gold/<run_id>/report.json`.

Kết quả đã chạy thành công ngày 16/10/2026:

- 81.401 điểm nóng FIRMS được chuẩn hóa, không có dòng cháy bị loại hoặc trùng
  theo khóa Silver; đủ sáu cặp sản phẩm/ngày. Đây là vùng truy vấn rộng, không phải
  toàn bộ 81.401 điểm đều nằm gần trạm hoặc trong ranh giới Đông Nam Á.
- Đã lưu ranh giới 11 quốc gia và gán quốc gia cho trạm trong Gold.
- Gold có 44 dòng trạm-giờ, 41 nhãn PM2.5 đúng t+3 giờ; trong cửa sổ 24 giờ,
  số điểm phát hiện trong 100 km biến thiên từ 0 đến 7, trong 25/50 km đều bằng 0.
- Run Gold: `b052d9d4-1b2e-4a1e-b958-ab91c3fcb655`; đọc lại Parquet và kiểm tra
  nội dung S3 đều đạt. `training_ready=false` được giữ nguyên.
- Đã bổ sung tải tiếp từ tệp có checksum hợp lệ và giới hạn thời gian tải HTTPS.
  Các batch lỗi trước đó được giữ để truy vết, không dùng làm nguồn Silver.
- 17 kiểm thử đạt; 39 tệp gốc khớp SHA-256 local/S3. Đã sao lưu bốn bucket,
  90 object tại `backups/s3-20261016T100203Z`.

## Kế hoạch tiếp theo và điều kiện hoàn thành

**Tiến độ mới trong đợt tiếp tục ngày 16/10:** đã mở rộng 30 ngày, khảo sát chín trạm
và chọn ba trạm (hai Việt Nam, một Thái Lan). Gold có 2.135 dòng, 2.115 target và
1.931 dòng đủ thêm đặc trưng PM2.5 quá khứ. Đã nạp PostgreSQL vào schema `analytics`,
đọc lại đối chiếu và chạy nạp lần hai không nhân bản. 24 kiểm thử đạt. Chi tiết tại
[MONTHLY_HISTORY.md](MONTHLY_HISTORY.md). Bước trước mắt là dashboard dữ liệu thật;
đợt này là mốc lịch sử, được cập nhật bằng kết quả 90 ngày ở đầu tài liệu.

**Đã hoàn thành tiếp phần đánh giá thử nghiệm:** dashboard quan sát 13 phần đã được
tạo. Đã huấn luyện RF/XGB, so sánh bảy biến thể trên 390 mẫu test có chia thời gian
và loại nhãn vượt biên. RF có cháy được chọn bằng validation nhưng MAE test 11,120
µg/m³, kém baseline giữ nguyên PM2.5 (10,388). Đã lưu vào MLflow, kiểm chứng tải lại
mô hình và tạo trang Grafana đánh giá riêng. Chưa triển khai dự báo chính thức.
Chi tiết tại [MODEL_EVALUATION.md](MODEL_EVALUATION.md). 28 kiểm thử đạt; bản sao S3
`backups/s3-20261016T150613Z` giữ 221 object.

**Đã bổ sung và chạy kiểm thử phục hồi trước mở rộng:** hai database được nạp vào PostgreSQL
cô lập, so sánh toàn bộ bảng ứng dụng bằng số dòng và checksum: `wildfire_pm25`
có 10 bảng / 7.087 dòng; `mlflow` có 34 bảng / 367 dòng. Extension, sequence và
hypertable cũng khớp. Bản SQLite Grafana phục hồi có 84 bảng khớp, giữ cả hai
dashboard. Bản sao S3 ở đợt đó có 221 object được kiểm chứng checksum. Container thử
đã dọn, dịch vụ chính vẫn hoạt động. Hướng dẫn: [BACKUP_RESTORE.md](BACKUP_RESTORE.md).
Chưa thử dựng lại toàn bộ Grafana/S3 trên máy khác, chưa lập lịch và chưa có bản sao
ngoài ổ D; không coi việc kiểm tra riêng database là phục hồi thảm họa hoàn chỉnh.

1. **Mở rộng lịch sử và trạm đạt chất lượng.** Khảo sát nguồn theo ngày trước khi tải
   hàng loạt; thí điểm ít nhất 30 ngày, sau đó mở rộng nhiều tháng và nhiều trạm.
   Báo cáo số giờ thiếu, vùng phân bố, số ngày có/không có phát hiện cháy. Không coi
   nhiều điểm vệ tinh trong vài ngày là thay thế cho một chuỗi PM2.5 đủ dài.
2. **Hoàn thiện Gold và nạp PostgreSQL.** Thêm độ trễ PM2.5 và thống kê quá khứ nếu
   phù hợp yêu cầu. Khóa duy nhất trạm/cảm biến/giờ, kiểm tra chạy lại không nhân bản,
   lưu nguồn và phiên bản. Thống nhất mốc dự báo là cuối giờ đo PM2.5.
3. **Dashboard Grafana bằng dữ liệu thật.** Bản đồ trạm/điểm nóng, chuỗi PM2.5,
   thời tiết, đặc trưng cháy, bộ lọc thời gian/trạm và trạng thái cập nhật/chất lượng.
   Dự báo chỉ xuất hiện sau khi có mô hình được kiểm chứng.
4. **Huấn luyện và đánh giá.** Chia train/validation/test theo thời gian; so sánh
   dự báo giữ nguyên giá trị gần nhất với Random Forest/XGBoost. Đánh giá MAE/RMSE
   và lợi ích của đặc trưng cháy; ghi phiên bản dữ liệu, tham số và kết quả vào MLflow.
   Không khẳng định khả năng dự báo online dựa trên ERA5 hồi cứu.
5. **Vận hành và nghiệm thu.** Lịch chạy, retry có giới hạn, kiểm tra dữ liệu trễ,
   log, backup/restore PostgreSQL và S3; hướng dẫn tiếng Việt và đối chiếu hai tài liệu
   thiết kế với chức năng thực tế.

## Giới hạn cần giữ rõ

- Điểm nóng là lần phát hiện vệ tinh, không phải một vụ cháy độc lập; hai vệ tinh
  có thể ghi nhận cùng khu vực cháy. Chưa gộp thành sự kiện cháy.
- Tải đủ response API không chứng minh vệ tinh quan sát được toàn bộ khu vực:
  mây, thời điểm bay qua và độ nhạy ảnh hưởng phát hiện.
- Dữ liệu cháy sát biên giới vẫn được giữ để tính khoảng cách tới trạm, kể cả ở
  nước láng giềng. Ranh giới dùng để gán quốc gia cho trạm, không cắt luồng ảnh hưởng.
- ERA5 là tái phân tích hồi cứu; cả ERA5 và FIRMS NRT lịch sử chưa được chứng minh
  đã sẵn có đúng thời điểm dự báo. Gold hiện phục vụ kiểm thử tích hợp hồi cứu.

Nguồn tham khảo: [NASA FIRMS Area API](https://firms.modaps.eosdis.nasa.gov/api/area/),
[Natural Earth Terms of Use](https://www.naturalearthdata.com/about/terms-of-use/).
