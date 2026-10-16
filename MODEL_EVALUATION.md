# Đánh giá dự báo PM2.5 trước 3 giờ

Đã chạy thử nghiệm hồi cứu ngày 16/10/2026. **Mô hình được chọn bằng validation chưa
vượt baseline trên tập test; chưa triển khai dự báo trực tiếp.**

Mở [trang đánh giá Grafana](http://127.0.0.1:3000/d/ptdll-evaluation-v1),
[MLflow](http://127.0.0.1:5000/#/experiments/2/runs/be2f99456758459e881cc9800358cb95)
hoặc báo cáo HTML trong `data/evaluation/3b73d464-3447-4faf-bb95-4188b33c9b89/report.html`.
Trang dữ liệu quan sát có đường dẫn sang trang đánh giá; dữ liệu quan sát và kết quả
thử nghiệm được giữ riêng để người xem phân biệt.

## Kết quả thực tế

| Biến thể | MAE test | RMSE test | MAE test trung bình đều ba trạm |
|---|---:|---:|---:|
| Giữ nguyên PM2.5 gần nhất | 10,388 | 17,117 | 9,603 |
| RF: PM2.5 quá khứ | 11,523 | 18,494 | 10,722 |
| RF: PM2.5 + ERA5 | 11,209 | 17,665 | 10,470 |
| RF: PM2.5 + ERA5 + cháy | 11,120 | 17,890 | 10,375 |
| XGB: PM2.5 quá khứ | 11,780 | 19,226 | 10,998 |
| XGB: PM2.5 + ERA5 | 11,381 | 17,213 | 10,719 |
| XGB: PM2.5 + ERA5 + cháy | 11,417 | 17,911 | 10,714 |

Đơn vị MAE/RMSE là µg/m³; nhỏ hơn là tốt hơn. Tất cả bảy biến thể dùng **cùng 390
mẫu test**, gồm 106 tại Prabadang, 142 tại CMT8 và 142 tại OceanPark.

Validation chọn **RF + ERA5 + cháy**, cấu hình 200 cây, độ sâu tối đa 6,
ít nhất 5 mẫu/lá, seed 42. Lựa chọn được khóa trước test và không đổi sau khi xem
test. Sau lựa chọn, mô hình được fit lại trên các nhãn đã hoàn tất trước test.

Ở cùng cấu hình và cùng các dòng dữ liệu, thêm cháy giảm MAE trung bình đều theo
trạm khoảng **0,095** cho RF và **0,005** cho XGB. Tuy nhiên XGB có cháy có MAE
gộp cao hơn XGB không cháy; không thể kết luận đặc trưng cháy cải thiện đồng đều.
Các mức chênh nhỏ trong một tháng chưa chứng minh hiệu quả ổn định hay quan hệ nhân quả.

Sai số khác nhau giữa trạm. Ví dụ baseline có MAE 1,10 tại Prabadang, 9,84 tại
CMT8 và 17,87 tại OceanPark. RF có cháy cải thiện CMT8 so với baseline, nhưng kém
baseline tại hai trạm còn lại; cần đánh giá riêng nguồn/trạm khi mở rộng dữ liệu.

## Dữ liệu và cách chia

Gold đầu vào: `fed99f53-6a42-4754-8aaa-72820075f344`, SHA-256 được đối chiếu với
báo cáo trước khi đọc. Trong 2.135 dòng, 1.931 dòng có đủ đặc trưng quá khứ và target.

| Tập | Mốc dự báo UTC dự kiến | Dòng sau lọc |
|---|---|---:|
| Train | 11/09 đến trước 29/09 | 1.125 |
| Validation | 29/09 đến trước 05/10 | 398 |
| Test | 05/10 đến trước 11/10 | 390 |
| Fit lại trước test | Toàn bộ lịch sử trước 05/10, nhãn kết thúc trước 05/10 | 1.532 |

Mốc chia chung cho mọi trạm; không xáo trộn dòng. Loại các mẫu train/validation có
`target_period_end_utc` chạm hoặc vượt đầu tập kế tiếp, tạo khoảng cách ba giờ ở
ranh giới. Các mẫu bị loại ở biên train/validation có thể dùng khi fit lại trước
test nếu nhãn của chúng đã hoàn tất. Cửa sổ 24 giờ đầu không đủ lịch sử nên không
có mẫu hoàn chỉnh. Test cũng chỉ chấm các mẫu có đủ đặc trưng, chưa đại diện mọi giờ.

Mốc dự báo là cuối giờ PM2.5. Nhãn là trung bình PM2.5 của giờ có đầu mốc bằng
`observed_at + 3 giờ`; cuối giờ mục tiêu cách mốc dự báo đúng ba giờ.

## Đặc trưng và lựa chọn cấu hình

- PM2.5 hiện tại, độ trễ đúng 1/3 giờ, trung bình đủ 24 giờ; giờ/ngày trong tuần
  biểu diễn chu kỳ UTC; mã trạm one-hot được fit chỉ trên tập huấn luyện.
- Khí tượng: nhiệt độ, độ ẩm, mưa, tốc độ gió và hướng gió dạng sin/cos.
- Cháy: số phát hiện trong 25/50/100 km, FRP trong 100 km, khoảng cách gần nhất và
  cờ có phát hiện. Khi không có phát hiện trong 100 km, mã hóa khoảng cách bằng 101
  kèm cờ; không thay null PM2.5 hoặc khí tượng thành số giả.
- Danh sách đầu vào được chỉ định rõ; target, timestamp tương lai và mã batch
  không được đưa vào mô hình.
- Thử hai cấu hình RF và hai cấu hình XGB cho nhóm quá khứ/khí tượng. Hai biến
  thể khí tượng có/không cháy của mỗi họ dùng **cùng cấu hình được chọn từ validation
  không cháy**, để so sánh đóng góp cháy ở điều kiện tương đương.
- Chọn cấu hình và biến thể bằng MAE trung bình đều giữa các trạm trên validation.
  Test chỉ dùng báo cáo kết quả, không dùng chỉnh lại tham số. Các giá trị dự báo
  âm được chặn về 0 theo quy tắc định trước cho mọi mô hình học máy.

## Lưu trữ và kiểm chứng

Experiment MLflow `wildfire-pm25-retrospective-3h` có một run cha và 11 run con:
một baseline cùng 10 lượt thử cấu hình/đặc trưng. Bảy biến thể cuối được chấm test;
sáu mô hình học máy đã lưu `model.joblib`, baseline được tái lập bằng công thức.
Phiên bản thư viện, hash Gold, cấu hình, metric, chỉ số theo trạm, dự báo Parquet,
feature importance và bản sao mã thực thi đều được lưu.

Đã kiểm tra mô hình tải từ MLflow khớp checksum tệp gốc; dự báo tính lại khớp và
MAE tính lại khớp báo cáo. Biểu đồ `test_forecasts.png` đã được xem kiểm tra.
Các tệp joblib chứa mô hình do dự án này tạo, dùng cùng môi trường đã ghi phiên bản.

PostgreSQL lưu kết quả ở `analytics.evaluation_run`, `analytics.evaluation_prediction`
và view `analytics.latest_evaluation_prediction`. Một lần đánh giá có 2.730 dòng dự
báo (390 × 7); nạp lại cùng mã đánh giá không nhân bản. Các bảng quan sát không chứa
các giá trị dự báo này. Grafana có bảng bảy biến thể, biểu đồ thực đo/baseline/mô hình
và sai số theo trạm; các truy vấn đã kiểm tra qua API Grafana.

Đã chạy **28 kiểm thử đạt** cho pipeline và đánh giá; bốn kiểm thử mới kiểm tra
ranh giới nhãn giữa các tập, MAE trung bình theo trạm, loại biến tương lai và bộ
mã hóa trạm chỉ học từ train. Run cha và 11 run con MLflow đều ở trạng thái FINISHED.
Bản sao S3 sau đợt này: `backups/s3-20261016T150613Z`, 221 object trong bốn bucket.
Bản sao S3 giữ artifact và dữ liệu; chưa thay thế backup đầy đủ các database PostgreSQL.

## Chạy lại

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe train_evaluate.py --gold-run fed99f53-6a42-4754-8aaa-72820075f344
.\.venv\Scripts\python.exe finalize_evaluation.py
.\.venv\Scripts\python.exe publish_evaluation.py
.\.venv\Scripts\python.exe -m pytest test_evaluation.py -q
```

Mỗi lần huấn luyện tạo mã đánh giá mới và các run MLflow mới. Tập test hiện tại đã
được xem kết quả; nếu dùng kết quả này để thay đổi cách chọn mô hình, cần một giai
đoạn tương lai chưa xem để đánh giá cuối cùng. Không lặp chỉnh tham số trên cùng
tập test rồi báo như kiểm tra độc lập.

## Phần còn cần làm

Đây là đánh giá hồi cứu một tháng trên ba trạm đã biết. Gold vẫn giữ trạng thái
chưa sẵn sàng triển khai; không sửa `training_ready` thành true sau thử nghiệm này.
ERA5 và FIRMS NRT lịch sử chưa được xác minh sẵn có đúng mốc dự báo. Hai trạm
AirGradient chưa được đối chứng hiệu chuẩn; chưa kiểm tra khả năng theo mùa hay ở
trạm chưa thấy khi huấn luyện.

Ưu tiên tiếp theo: thêm nhiều tháng và trạm đạt chất lượng; đánh giá cuốn chiếu
theo thời gian, dự báo tăng/giảm so với baseline và độ ổn định theo từng trạm.
Các thay đổi sau khi đã xem test phải được kiểm tra trên giai đoạn chưa dùng.
Để vận hành online cần thiết kế nguồn khí tượng có lịch phát hành phù hợp, ghi
thời điểm khả dụng của nguồn, rồi mới chạy dự báo thử song song để đối chiếu.

Tài liệu phương pháp: [scikit-learn về chia chuỗi thời gian](https://scikit-learn.org/stable/modules/generated/sklearn.model_selection.TimeSeriesSplit.html),
[XGBoost Python API](https://xgboost.readthedocs.io/en/stable/python/python_api.html).
Script dự án dùng mốc timestamp và điều kiện nhãn trực tiếp vì có nhiều trạm và giờ thiếu.
