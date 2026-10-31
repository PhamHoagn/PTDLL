# Pipeline dự báo điểm nóng cháy trong 24 giờ

> **Phạm vi tài liệu:** phần bên dưới ghi lại pilot land-only cũ (`wildfire_pipeline.py`),
> không phải mô hình forest Gold mới. Mục tiêu đã chuyển sang xác suất phát hiện
> FIRMS trên ô có lớp phủ cây trong 24 giờ; báo cáo điều phối mới ở
> [BAO_CAO_DIEU_PHOI_BIG_DATA.md](BAO_CAO_DIEU_PHOI_BIG_DATA.md). Gold rừng và
> model hồi cứu mới dùng `wildfire_risk_gold.py` / `wildfire_risk_model.py`.

Chuyển hướng đề tài ngày 30/10/2026: xây dựng hệ thống tích hợp và phân tích dữ liệu vệ tinh để dự báo **xác suất có ít nhất một phát hiện điểm nóng trong một ô lưới trong ngày UTC tiếp theo**. Bản đầu đã có pipeline chạy thật, huấn luyện và dashboard phần trăm trên dữ liệu hồi cứu.

## Ý nghĩa mục tiêu

Một giá trị 40% là xác suất do mô hình ước tính về sự kiện phát hiện FIRMS trong ô/ngày, không phải 40% diện tích rừng cháy. Nhãn dương bao gồm phát hiện mới và cháy đang tiếp diễn; chưa tách bài toán khởi phát cháy mới. Chưa có lớp phủ rừng để loại đốt nông nghiệp hoặc nguồn nhiệt khác.

NASA lưu ý điểm nóng có thể đến từ cháy, hoạt động nông nghiệp hoặc nguồn nhiệt khác và mây có thể che khuất: [FIRMS](https://firms.modaps.eosdis.nasa.gov/map2/). Vì vậy nhãn âm là **không có phát hiện trong phản hồi API hợp lệ**, không phải xác nhận không cháy. Ngày thiếu một trong hai sản phẩm vệ tinh là unknown, không được tạo nhãn 0.

## Kiến trúc đã triển khai

```mermaid
flowchart LR
    API[NASA FIRMS NOAA20 NOAA21] --> B[Bronze CSV và manifest SHA256]
    B --> V[Kiểm tra schema ngày tọa độ checksum]
    V --> G[Lưới cố định và API coverage theo ngày]
    N[Natural Earth đất liền] --> G
    G --> F[Grid day Parquet và đặc trưng quá khứ]
    F --> T[Train RF và baseline]
    T --> C[Sigmoid trên tập calibration riêng]
    C --> S[Chọn bằng validation Brier]
    S --> E[Test theo thời gian đã khóa]
    E --> M[MLflow model metric artifact]
    E --> SQL[PostgreSQL wildfire schema]
    SQL --> D[Grafana bản đồ phần trăm và bảng đánh giá]
    S --> I[Model đóng băng và inference không dùng nhãn]
    I --> J[Parquet và GeoJSON dự báo]
```

Mã chính: `wildfire_pipeline.py`. Các hàm `load_fire`, `make_grid`, `build_grid_days`, `train`, `publish`, `infer` tách trách nhiệm nguồn, dữ liệu, mô hình, công bố và dự đoán. Tái sử dụng `ingest.Batch`, `bounded_download`, client S3 và hạ tầng Docker hiện có. Không sửa nhãn hoặc mô hình PM2.5 để giả làm mô hình cháy.

## Dữ liệu và contract

Phạm vi thí điểm cố định: `103,8,109,23` theo thứ tự tây, nam, đông, bắc. Đây là phần giao của các vùng FIRMS đã thu thập đủ trong ba đợt. Chưa đại diện toàn Việt Nam hoặc Đông Nam Á. Ô 0,5 độ: chiều rộng phụ thuộc vĩ độ, không phải mọi ô có cùng diện tích. Chỉ giữ ô có tâm trên đất liền theo Natural Earth; một ô vẫn có thể cắt biển hoặc biên quốc gia.

Lưới được chọn theo địa lý trước khi nhìn vị trí phát hiện tương lai, có cả ô không có điểm nóng. Không tạo tập âm bằng cách chỉ chọn quanh những vị trí từng cháy. `cell_id` dựa trên chỉ số x/y; bbox/step luôn ghi trong report và định danh run để tránh nhầm hai lưới.

| Dataset | Khóa / định dạng | Nội dung |
|---|---|---|
| Bronze | source/batch; CSV + JSON manifest | Response gốc, request bounds, SHA256, trạng thái |
| Grid | cell_id; Parquet | ix/iy, tâm ô, quốc gia theo tâm |
| Grid-day | cell_id + origin_utc; Parquet | Feature, target, API coverage và feature_complete |
| Model | run_id; joblib + JSON | Model/hiệu chỉnh nếu được chọn, feature list, threshold, scope |
| Test prediction | run + cell + model + origin | Xác suất 0–1/0–100%, nhãn thực, model được chọn |
| Inference | prediction_id + cell + origin | Xác suất và metadata; **không có nhãn/actual** |

`load_fire()` chỉ dùng batch thành công, không synthetic, mục đích lịch sử hợp lệ; response phải phủ toàn bbox cố định. Kiểm tra hash, số dòng, schema, miền giá trị, ngày trả về và bbox trước sử dụng. Coverage được suy từ request interval và response đã kiểm chứng, kể cả response rỗng. Không nhầm coverage API với mức quan sát không mây của vệ tinh. Loại trùng theo sản phẩm, instrument, tọa độ và timestamp; không gộp hai vệ tinh thành một vụ cháy.

## Mốc thời gian và chống rò rỉ

Với origin D lúc 00:00 UTC, target là có phát hiện trong `[D, D+1 ngày)`. Feature chỉ dùng `[D−8 ngày, D−1 ngày)`: chủ động chừa một ngày trống trước origin. Ngày gần nhất dùng làm feature là D−2, không lấy dữ liệu cùng ngày target. Khoảng trễ một ngày là giả định nghiên cứu, chưa chứng minh response lịch sử đã sẵn có đúng thời điểm D.

Feature hiện có:

- Count ngày gần nhất, tổng count 3/7 ngày, số ngày có phát hiện trong 7 ngày.
- Tổng FRP 7 ngày; số phát hiện 7 ngày trong ô và tám ô kề, giới hạn vùng dữ liệu đã tải.
- Tọa độ và sin/cos mùa trong năm.

Không dùng nhãn, actual_detections, PM2.5 hoặc khí tượng ERA5 tại trạm làm feature của bản này. Chưa có khí tượng theo ô lưới. Các cửa sổ có ngày API thiếu sẽ không đủ feature; không tự bù thành 0.

Protocol mặc định được định nghĩa trước khi huấn luyện:

| Tập | Ngày origin UTC | Vai trò |
|---|---|---|
| Train | 20/07–31/08/2026 | Fit RF và tính baseline tỷ lệ dương |
| Calibration | 01–14/09 | Fit sigmoid độc lập với tập fit RF |
| Validation | 15–24/09 | Chọn model bằng Brier, threshold bằng F1 |
| Test | 25/09–10/10 | Báo cáo một lần sau khi khóa lựa chọn |

Tất cả ô cùng một ngày nằm cùng tập. Không shuffle, không random split từng hàng. Không refit sau selection để bảo toàn tập calibration độc lập. Nhãn ngày trước kết thúc đúng origin đầu tập sau thì hợp lệ. Có gate số ngày/số mẫu và tối thiểu 10 mẫu dương trong mỗi tập; thiếu lớp thì dừng thay vì sinh số liệu.

So sánh ba phương án: prior hằng từ train, RF xác suất gốc, RF + sigmoid. Hiệu chỉnh dùng tập độc lập; độ tin cậy phần trăm được đánh giá bằng reliability bins/ECE cùng Brier, log loss, Average Precision, ROC-AUC, precision/recall/F1. Brier không tự chứng minh xác suất đã hiệu chỉnh; xem thêm [scikit-learn probability calibration](https://scikit-learn.org/stable/modules/calibration.html).

## Cách chạy

Mở Docker và dịch vụ bằng `CHAY_DU_AN.cmd`. Python dùng `.venv` của dự án; thêm code mới không cần thêm dependency.

```powershell
cd D:\PTDLL
# Tạo run mới từ dữ liệu thật đã lưu, huấn luyện, đánh giá và công bố.
.\.venv\Scripts\python.exe wildfire_pipeline.py run --publish
```

Bỏ `--publish` để chỉ tạo output local, không ghi SQL/S3/MLflow/Grafana. Mỗi run là thư mục UUID riêng tại `data/wildfire`. Script ghim boundary run mặc định `035a7624-d829-40f8-b8c6-2871baa7ea20`; có thể đổi bằng `--boundary-run`. Bbox/step, ngày train/calibration/validation/test có tùy chọn CLI, nhưng không được đổi dựa trên test rồi coi test đó là độc lập.

Nếu bước công bố lỗi sau khi train đã hoàn thành:

```powershell
.\.venv\Scripts\python.exe wildfire_pipeline.py publish --run <run_uuid>
```

Lệnh này kiểm tra lại các hash và tiếp tục công bố, không huấn luyện lại hoặc đổi selection. `state.json` ghi stage/status/error type; lỗi nguồn hoặc train vẫn cần xử lý nguyên nhân rồi chạy run mới. Chưa có checkpoint từng file tải hoặc cơ chế lock cho nhiều pipeline chạy đồng thời.

Thu thập FIRMS mới, mỗi batch 1–31 ngày, chia request tối đa năm ngày và kiểm tra availability:

```powershell
.\.venv\Scripts\python.exe wildfire_pipeline.py collect --bbox 103,8,109,23 --start 2026-10-01 --end 2026-10-10
```

Đây là ví dụ gọi mạng khi cần; đợt chuyển hướng ban đầu dùng dữ liệu sẵn có, chưa tải mới. Phải kiểm tra nguồn còn cung cấp các ngày yêu cầu; không giả định lịch sử NRT luôn khả dụng. Collector dùng `.env`, không in khóa; ghi batch `partial/failed` khi lỗi, không đưa vào tập âm.

Chạy inference trên ngày sau tập test, dùng model đã khóa và chỉ lịch sử trước origin:

```powershell
.\.venv\Scripts\python.exe wildfire_pipeline.py predict --run <run_uuid> --origin 2026-10-11
```

Ngày ví dụ là bước tiến theo lịch sử dữ liệu, không phải dự báo hiện tại ngày 30/10. Nếu thiếu lịch sử phủ 7 ngày với độ trễ đã quy định thì dừng. Kết quả Parquet và GeoJSON polygon tại `data/wildfire_predictions/<prediction_uuid>`; không dùng nhãn ngày dự báo dù nhãn đã tồn tại. Hiện inference xuất local, chưa tự nạp lên dashboard. Grafana bản đầu hiển thị các dự báo ngoài mẫu trong tập test.

## Công bố và dashboard

S3: `gold/wildfire/run_id=<uuid>/`; ghi và đọc lại kiểm chứng byte cho dataset/model/report. MLflow experiment `wildfire-grid-day-retrospective` giữ parameters, metrics, model và bản mã nguồn lúc huấn luyện. SQL schema `wildfire` tách khỏi `analytics` PM2.5; transaction nạp run/prediction, khóa duy nhất và so toàn bộ payload đọc lại. Nạp lại cùng run không nhân bản; cùng UUID nhưng report khác bị chặn.

Dashboard: [Dự báo điểm nóng 24 giờ](http://127.0.0.1:3000/d/ptdll-wildfire-v1).

Sửa giao diện demo ngày 31/10/2026: Geomap dùng `options.layers` để lớp điểm
được render; bảng Top 20 đặt xác suất phần trăm ngay sau mã ô. Các ô tổng quan
hiện bắt đầu/kết thúc cửa sổ 24 giờ (UTC), xác suất cao nhất và số ô có dự báo.
Chọn điểm trên bản đồ để xem xác suất, tọa độ và thời hạn. Đây vẫn là dữ liệu
hồi cứu của mô hình thí điểm, không phải Gold Tây Nguyên 2022–2025 mới.

Để cập nhật riêng giao diện từ dữ liệu đã công bố, không huấn luyện lại:

```powershell
.\.venv\Scripts\python.exe refresh_wildfire_dashboard.py
```

Lệnh sao lưu dashboard cũ, kiểm tra SQL của tám panel dữ liệu, cập nhật Grafana
và lưu bằng chứng tại `dashboards/wildfire-demo-verification.json`.

- Bản đồ marker có tâm ô, màu theo xác suất 0–100%, dùng OpenStreetMap.
- Bản đồ và top 20 dùng **ngày gần nhất trong khoảng chọn**, không cộng xác suất nhiều ngày.
- Bảng test so baseline/RF/hiệu chỉnh, có Brier, Average Precision, precision/recall và ECE.
- Chuỗi số ô có phát hiện thực tế; không diễn giải thành số vụ cháy.
- Header nêu rõ model được chọn, phạm vi hồi cứu và trạng thái hiệu chỉnh.

Mặc định dashboard mở toàn khoảng test tháng 9–10, không phải `now`. Chọn riêng một ngày để đối chiếu dự báo/ngày đó. Không có bằng chứng hiệu chỉnh tốt trên test thì không coi phần trăm là độ tin cậy đã được xác nhận. API/query panel được kiểm tra trước publish; điều đó chưa thay thế QA giao diện trực quan.

## Kiểm thử và kết quả thí điểm

`test_wildfire_pipeline.py` kiểm tra biên feature/target, bất biến feature khi thêm sự kiện tương lai, thiếu nguồn không thành 0, chọn lưới không dựa vào nhãn tương lai, chia tập theo ngày, miền xác suất, hash sai và bbox thiếu phủ. Fixture synthetic chỉ dùng unit test, không vào dataset hoặc metric khoa học.

```powershell
$fireTestTemp = Join-Path 'D:\PTDLL\.pytest_tmp' ([guid]::NewGuid().ToString())
.\.venv\Scripts\python.exe -m pytest -q -p no:cacheprovider --basetemp $fireTestTemp
```

Run thí điểm đầu ngày 30/10: `5591e2ae-470d-46de-9c14-377d52358c44`. Có 240 ô, 19.920 ô-ngày; train 10.320, calibration 3.360, validation 2.400, test 3.840 mẫu. Test có 612 mẫu dương. **RF gốc được chọn bằng Brier validation**; không thay sang sigmoid sau khi nhìn test dù sigmoid có Brier test tốt hơn.

Run kiểm chứng đầu cuối mới nhất: `45ae3684-7a10-4035-8d6e-ca517103b233`, trạng thái `published`; giữ nguyên protocol/cấu hình và tái tạo cùng kết quả. Cả 57 kiểm thử đạt. Tải model đã công bố từ MLflow có hash khớp và tái tạo đúng toàn bộ 3.840 xác suất test; S3/SQL đọc lại khớp và bốn truy vấn panel đều có dữ liệu. `verification.json` lưu bằng chứng, `probability_evaluation.png` có reliability plot và precision–recall. Các lượt chạy tái lập không phải những tập test độc lập mới.

Đã thử inference origin 11/10/2026 bằng model run này: 240 ô, không dùng nhãn ngày dự báo. Output tại `data/wildfire_predictions/044cb738-b921-4a53-a63c-035c2f3d9b5c`. Ngày gần nhất trên bản đồ tập test là 10/10/2026, xác suất các ô khoảng 0,92–55,64%; đây không phải mức nguy cơ ngày hiện tại.

| Model | Brier test ↓ | Average Precision ↑ | ECE 10 bins ↓ |
|---|---:|---:|---:|
| Prior từ train | 0,135733 | 0,159375 | 0,041933 |
| RF gốc, được chọn | 0,112852 | 0,489652 | 0,058461 |
| RF sigmoid | 0,110096 | 0,489652 | 0,034691 |

Precision/recall của RF được chọn ở threshold chọn từ validation khoảng 47,87%/45,92%. Không gọi hai số này là “độ chính xác 49%” hoặc xác suất cháy của toàn khu vực. Chỉ là kết quả một giai đoạn, cùng miền địa lý, chưa kiểm chứng mùa khác/vùng mới. Kết quả chi tiết và reliability bins nằm ở `data/wildfire/<run>/evaluation.json`; khóa lựa chọn lưu trước test trong `selection_locked_before_test.json`.

## Việc tiếp theo theo ưu tiên

1. Thống nhất tên đề tài với giảng viên: giai đoạn hiện tại dự báo **phát hiện điểm nóng**; muốn kết luận về cháy rừng phải bổ sung forest mask có phiên bản và đánh giá nhãn phù hợp.
2. Mở rộng lịch sử ít nhất qua mùa khô/mưa, thêm vùng đối chứng; kiểm tra imbalance, spatial holdout và nguồn nhiệt tĩnh. Chưa suy rộng mô hình một miền sang vùng khác.
3. Thu thập khí tượng theo ô, lưu forecast issue time/available_at. Chỉ dùng weather sẵn có tại origin; không đưa ERA5 tương lai vào feature rồi gọi là online.
4. Thu thập coverage quan sát/mây nếu nguồn hỗ trợ; tách không quan sát được khỏi true negative, đánh giá ảnh hưởng label noise.
5. Khóa protocol mới trước test chưa xem, hiệu chỉnh và đánh giá reliability theo mùa/vùng; bootstrap theo block ngày để ước lượng bất định. Không tối ưu lại trên test này.
6. Bổ sung lịch, lock, resume collector, inference serving và freshness gate; chỉ công bố dự báo ngày hiện tại khi đủ nguồn và availability đã được kiểm chứng.
7. Benchmark dataset lớn và partition/incremental processing; bổ sung Spark theo rubric hoặc bottleneck thực tế. Dữ liệu 19.920 hàng chưa chứng minh xử lý phân tán.

Quyết định chuyển hướng: giữ hạ tầng và dữ liệu gốc; thay đơn vị phân tích, nhãn, model và dashboard bằng module mới. Giữ PM2.5 như kết quả giai đoạn trước, không xóa nguồn/dữ liệu lịch sử.
