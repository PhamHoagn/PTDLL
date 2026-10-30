# Báo cáo triển khai hệ thống phân tích cháy rừng và PM25

> Đây là báo cáo lịch sử ngày 16/10/2026. Kế hoạch hiện hành nằm ở [KE_HOACH_DU_AN.md](KE_HOACH_DU_AN.md); hướng dẫn dữ liệu đã hợp nhất tại [docs/PIPELINE_DU_LIEU.md](docs/PIPELINE_DU_LIEU.md). Những lần chạy mô tả dưới đây không phải kết quả kiểm tra live ngày 30/10/2026.

Ngày cập nhật: 16/10/2026, bổ sung kiểm tra vận hành lúc 23:56 giờ Việt Nam. Các khoảng dữ liệu và thời điểm dự báo trong hệ thống sử dụng UTC.

Người tổng hợp: trợ lý triển khai Codex. Người nhận: chủ dự án PTDLL.

## 1 Kết quả tổng thể và trạng thái bàn giao

Cập nhật vận hành mới nhất: đã thêm `monitor_system.py`, báo cáo HTML/JSON tiếng
Việt và 11 kiểm thử mới. Lần chạy thật có **6/6 nhóm kiểm tra đạt**; toàn bộ suite
hiện có **47 kiểm thử đạt**. Chi tiết và giới hạn nằm ở mục 19. Những con số 36
kiểm thử ở các mốc trước phản ánh trạng thái trước khi bổ sung chức năng này.

Hệ thống đã chạy được một luồng dữ liệu thật từ thu thập API, lưu dữ liệu gốc, chuẩn hóa, ghép không gian và thời gian, tạo đặc trưng, đến PostgreSQL, dashboard Grafana và đánh giá mô hình trong MLflow. Môi trường triển khai chính đặt tại `D:\PTDLL`, chạy Python trên Windows và các dịch vụ hạ tầng trong Docker Desktop qua WSL2.

Đợt mở rộng mới nhất đã tạo tập Gold cho cửa sổ 90 ngày từ 13/07 đến 10/10/2026: **5.672 dòng trạm giờ**, **5.613 dòng có nhãn đúng t+3 giờ** và **5.088 dòng đủ đặc trưng quá khứ cùng nhãn**. Hai trạm Việt Nam có dữ liệu ở đủ 90 ngày; trạm Thái Lan chỉ có hai đợt đạt tiêu chí để đưa vào Gold.

**Tập 90 ngày đã được lưu trên ổ D/S3, nạp đầy đủ 5.672 dòng vào PostgreSQL và xuất bản lên dashboard.** Đã đọc lại đối chiếu payload cùng các cột có kiểu; chạy nạp lần hai xác nhận không nhân bản. Trở ngại hạn mức phê duyệt của phiên trước đã được giải quyết trong lần tiếp tục này, và các bước đã được thực thi thành công.

Dashboard dữ liệu đang phục vụ lô 90 ngày có 5.672 dòng. Phiên bản 30 ngày có 2.135 dòng vẫn được giữ để truy vết thí nghiệm. Dashboard đánh giá riêng vẫn trình bày kết quả của bảy biến thể trên 390 mẫu test của lô 30 ngày; chưa huấn luyện lại trên 90 ngày. Mô hình Random Forest được chọn bằng validation chưa vượt baseline giữ nguyên PM2.5 trên test, vì vậy chưa đưa vào dự báo chính thức.

| Hạng mục | Trạng thái thực tế | Bằng chứng chính |
|---|---|---|
| Môi trường Windows và Docker | Đã vận hành | Python 3.12 trong venv, PostgreSQL, S3, MLflow, Grafana đã qua kiểm tra |
| Thu thập và lưu Bronze | Đã vận hành | Batch, tệp JSON/CSV gốc, checksum, đối chiếu local và S3 |
| Silver và kiểm tra chất lượng | Đã vận hành | Parquet theo phiên bản, loại trùng, giữ quarantine và cảnh báo |
| Gold 30 ngày | Đã nạp và phục vụ | 2.135 dòng, ba trạm, dashboard dữ liệu |
| Mô hình hồi cứu 30 ngày | Đã huấn luyện và đánh giá | Bảy biến thể, 390 mẫu test, MLflow và dashboard đánh giá |
| Gold 90 ngày | Đã nạp và phục vụ | 5.672 dòng; đọc lại khớp, nạp lại không nhân bản, dashboard phiên bản 3 |
| Sao lưu và phục hồi thử | Đã kiểm chứng sau đợt mở rộng | Hai database, SQLite Grafana, checksum 311 object S3 |
| Kiểm thử tự động | Đã chạy | 36 kiểm thử đạt trong đợt mở rộng |
| Dự báo trực tiếp và vận hành tự động | Chưa hoàn thành | Chưa có lịch chạy, API dự báo hay mô hình production |
| PySpark và Apache Sedona | Chưa triển khai | Xử lý hiện tại bằng Python, Pandas và thư viện không gian |

Ngoài 36 kiểm thử tự động, đã kiểm chứng tích hợp dashboard 90 ngày qua 11 truy vấn cho toàn lô và 11 truy vấn cho một trạm trong một ngày. Bản sửa cuối đã được sao chép sang dự án D sau khi kiểm tra checksum, rồi được thực thi. 144 tệp Bronze khớp SHA-256 giữa local và S3.

Kiểm tra chỉ đọc sau khi backup khởi động lại dịch vụ cũng đạt: view phục vụ đúng 5.672 dòng, dashboard lịch sử phiên bản 3 và liên kết sang đánh giá còn nguyên, 2.730 dòng dự báo thử được giữ, trang đánh giá vẫn có năm panel và parent run MLflow vẫn ở trạng thái `FINISHED`. Biên bản nằm trong `dashboards/release90-verification.json`.

## 2 Mục tiêu bài toán và cách diễn giải dữ liệu

Mục tiêu là tích hợp PM2.5 từ trạm quan trắc, khí tượng và phát hiện điểm nóng vệ tinh để phân tích quan hệ theo không gian và thời gian, đồng thời thử dự báo PM2.5 trước ba giờ. Một dòng Gold ứng với một cảm biến tại một giờ đo, kèm đặc trưng khí tượng, cháy và lịch sử PM2.5.

Điểm nóng FIRMS là **lần phát hiện của vệ tinh**, không phải một vụ cháy độc lập. Hai vệ tinh có thể phát hiện cùng một khu vực, và các cửa sổ 24 giờ liên tiếp có thể cùng chứa một phát hiện. Không được cộng các giá trị đếm theo giờ để suy ra tổng số vụ cháy trong tháng.

PM2.5 của hai trạm Việt Nam đến từ mạng AirGradient qua OpenAQ. Dự án chưa đối chứng hiệu chuẩn cảm biến; độ đầy đủ theo giờ không chứng minh độ chính xác đo. Các biểu đồ PM2.5 không được gắn nhãn AQI hay mức nguy cơ sức khỏe khi chưa có bước tính chỉ số và quy chuẩn tương ứng.

ERA5 là dữ liệu tái phân tích hồi cứu. Kết quả dùng ERA5 và FIRMS lịch sử chưa chứng minh các đầu vào này đã có sẵn đúng thời điểm dự báo. Vì vậy, các bộ dữ liệu và mô hình hiện tại được ghi là hồi cứu, không phải một hệ thống cảnh báo thời gian thực.

## 3 Đối chiếu hai tài liệu thiết kế ban đầu

Hai tài liệu đưa ra hai mức triển khai khác nhau. Tài liệu thiết kế cơ sở dữ liệu đề xuất Data Lake làm nguồn chuẩn, MongoDB phục vụ raw/debug, PySpark và Sedona cho xử lý không gian theo lô, PostgreSQL/PostGIS/TimescaleDB cho phục vụ truy vấn. Tài liệu thiết kế pipeline ưu tiên batch bằng Python/Pandas/SQL ở quy mô nhóm nhỏ, sử dụng object storage, PostgreSQL, MLflow và Grafana, đồng thời cho phép bổ sung Spark khi cần.

Phần đã làm phù hợp với hướng triển khai một máy trong tài liệu pipeline. Nó chưa đáp ứng đầy đủ mọi thành phần của tài liệu cơ sở dữ liệu. Báo cáo không coi các dịch vụ có tên trong Compose hoặc thư viện được cài là bằng chứng rằng toàn bộ nghiệp vụ tương ứng đã được triển khai.

| Yêu cầu hoặc hướng thiết kế | Cách thực hiện hiện nay | Phần còn thiếu hoặc khác biệt |
|---|---|---|
| Bronze, Silver và Gold | Raw bất biến theo batch; Silver/Gold Parquet có phiên bản | Chưa có catalog dữ liệu tập trung và chính sách vòng đời đầy đủ |
| Nguồn dữ liệu thật | NASA FIRMS, OpenAQ, ERA5, Natural Earth | Mới ba trạm được lựa chọn, chưa đạt độ phủ khu vực |
| Object storage tương thích S3 | SeaweedFS 4.48, bốn bucket | Tên service vẫn là `minio`; backend thực tế không phải MinIO |
| PostgreSQL phục vụ báo cáo | Schema `analytics`, bảng phiên bản Gold và dự báo; đã nạp 90 ngày | Chưa có API nghiệp vụ riêng cho ứng dụng bên ngoài |
| PostGIS | Đã cài extension và tạo cấu trúc không gian | Chưa có API tương tác tìm hotspot quanh trạm bằng PostGIS |
| TimescaleDB | Đã cài extension và tạo hypertable mẫu | Dữ liệu Gold hiện nằm trong bảng `analytics.station_hour`, chưa dùng hypertable này để phục vụ |
| PySpark và Sedona | Chưa sử dụng | Chưa có ETL phân tán, spatial join bằng Sedona hoặc benchmark Spark |
| MongoDB raw/debug | Có service tùy chọn trong profile `full` | Chưa chạy luồng lưu hoặc truy vấn raw bằng MongoDB |
| Đặc trưng cháy | Đếm 25/50/100 km, tổng FRP 100 km, khoảng cách gần nhất trong 100 km | Khác các trường avg/max FRP 50 km trong đề xuất; cần thống nhất schema nghiệm thu |
| Đặc trưng PM2.5 | Lag 1 giờ, 3 giờ và trung bình 24 giờ | Chưa có lag 6 giờ và toàn bộ biến lịch như bản đề xuất |
| Random Forest, XGBoost, MLflow | Đã huấn luyện, ghi tham số, metric và artifact | Chưa có mô hình được duyệt production hoặc lịch retrain |
| Grafana | Trang dữ liệu thật và trang đánh giá riêng | Chưa có dashboard vận hành đầy đủ, cảnh báo dữ liệu trễ hoặc dự báo online |
| Khoảng 100.000 station hour thật | Gold mới nhất có 5.672 dòng | Chỉ khoảng 5,67% mục tiêu số dòng; chưa đạt quy mô đề xuất |
| Backup ngoài máy và chạy định kỳ | Có snapshot và phục hồi thử local | Chưa lập lịch, chưa có bản sao ngoài ổ D |

Tài liệu cơ sở dữ liệu còn nêu kiểm thử tải nhiều người dùng và các chỉ số p50/p95, request mỗi giây, tỷ lệ lỗi. Chưa thực hiện các phép đo này, nên chưa có căn cứ khẳng định hiệu năng phục vụ nhiều người dùng hoặc khả năng mở rộng phân tán.

## 4 Môi trường triển khai

### 4.1 Windows và WSL

Đã xử lý trở ngại Docker Desktop báo chưa có Windows Subsystem for Linux. Máy đã cài WSL, được khởi động lại và vận hành Docker. Python dùng môi trường ảo của dự án trên Windows, tránh phụ thuộc vào phiên bản Python mặc định của máy. Không cần mở một máy ảo riêng để chạy luồng thử hiện tại.

Các phiên bản được ghi nhận trong quá trình triển khai gồm Windows AMD64, WSL 3.0.1, Ubuntu 24.04 trong WSL2, Docker Desktop 4.93.0 và Docker Engine 29.8.1. Dự án sử dụng Python 3.12.10 tại `D:\PTDLL\.venv\Scripts\python.exe`.

Các vị trí đã được tổ chức gồm `D:\PTDLL` cho dự án, `D:\DockerData` cho dữ liệu Docker và `D:\WSL\Ubuntu-24.04` cho môi trường WSL. Cấu hình này giúp đưa phần lưu trữ lớn sang ổ D. Dữ liệu nằm cùng một ổ vẫn có chung rủi ro nếu ổ đó hỏng.

### 4.2 Các dịch vụ trong Docker

| Dịch vụ | Công nghệ thực tế | Địa chỉ local | Vai trò |
|---|---|---|---|
| `db` | PostgreSQL 17, TimescaleDB 2.30.2, PostGIS 3.6.4 | `127.0.0.1:55432` | Dữ liệu phục vụ, trạng thái batch, chất lượng và backend MLflow |
| `minio` | SeaweedFS 4.48 | `http://127.0.0.1:9000` | Object storage tương thích S3 |
| `mlflow` | MLflow 3.5.0 | `http://127.0.0.1:5000` | Thí nghiệm, tham số, metric và truy cập artifact |
| `grafana` | Grafana 12.2.0 | `http://127.0.0.1:3000` | Giao diện dữ liệu và đánh giá |
| `mongodb` | MongoDB 8, profile `full` | `127.0.0.1:27017` nếu bật | Cấu hình tùy chọn, chưa tham gia luồng hiện tại |

PostgreSQL có hai database chính: `wildfire_pm25` và `mlflow`. MLflow lưu metadata thí nghiệm trong PostgreSQL và artifact trong bucket S3. Các dịch vụ chính có volume để giữ dữ liệu qua việc khởi động lại container. Service `minio-init` là tác vụ tạo bucket một lần, việc tác vụ kết thúc thành công không có nghĩa dịch vụ lưu trữ bị hỏng.

Các cổng trên được bind vào loopback của máy, chưa được công bố như một hệ thống truy cập từ Internet. Mật khẩu và khóa API đặt trong `.env` không đưa lên Git; báo cáo không chép lại giá trị bí mật.

## 5 Kiến trúc xử lý đã triển khai

Luồng chính gồm các bước sau:

```text
NASA FIRMS     OpenAQ     Open Meteo ERA5     Natural Earth
      \           |            |                 /
                  Python thu thập theo batch
                              |
                 Bronze local và S3 kèm manifest
                              |
                Silver Parquet và kiểm tra chất lượng
                              |
             Ghép trạm giờ và tạo đặc trưng không gian
                              |
                  Gold Parquet theo phiên bản
                         /             \
              PostgreSQL analytics     Huấn luyện hồi cứu
                       |                và MLflow
                 Grafana dữ liệu           |
                                  PostgreSQL dự báo thử
                                           |
                                    Grafana đánh giá
```

Sơ đồ thể hiện luồng đã chạy đầy đủ đến đánh giá mô hình cho lô 30 ngày. Lô 90 ngày đã đi đến PostgreSQL và Grafana dữ liệu; nhánh huấn luyện và đánh giá mô hình mới trên lô 90 ngày chưa thực hiện.

Thiết kế tách lưu dữ liệu gốc khỏi dữ liệu phục vụ. Khi cần kiểm tra hoặc tái xử lý, có thể lần theo batch và checksum từ Gold/Silver về Bronze. Dashboard truy vấn các bảng đã chuẩn bị trong PostgreSQL thay vì tự đọc raw hoặc chạy lại phép ghép không gian mỗi khi người dùng mở trang.

## 6 Công nghệ và thư viện đã áp dụng

### 6.1 Xử lý dữ liệu và không gian

| Công cụ hoặc thư viện | Đã sử dụng để làm gì |
|---|---|
| Python | Điều phối thu thập, kiểm tra dữ liệu, tạo đặc trưng, huấn luyện và sao lưu |
| Pandas | Chuẩn hóa bảng, ghép theo khóa và timestamp, tính lag, rolling mean, tổng hợp chất lượng |
| NumPy | Tính toán số, kiểm tra hữu hạn, mã hóa biến chu kỳ và xử lý mảng |
| PyArrow và Parquet | Lưu dữ liệu dạng cột; đọc lại đối chiếu cấu trúc và giá trị |
| GeoPandas | Đọc ranh giới địa lý và xử lý bảng có hình học |
| Shapely | Kiểm tra tọa độ trạm có nằm trong ranh giới quốc gia |
| PyProj Geod với WGS84 | Tính khoảng cách trắc địa từ trạm đến phát hiện vệ tinh |
| PostgreSQL và SQL | Ràng buộc dữ liệu, truy vấn phiên bản, tổng hợp cho dashboard và lưu dự báo |
| Psycopg | Kết nối Python với PostgreSQL, thực hiện giao dịch và đọc lại kiểm chứng |
| Boto3 | Ghi, đọc, kiểm tra và sao lưu object trong S3 tương thích |
| Requests | Gọi các API dịch vụ local như Grafana và kiểm tra HTTP |
| curl.exe qua subprocess | Tải HTTPS với giới hạn thời gian thực, không đưa API key vào dòng lệnh |
| python dotenv | Đọc cấu hình và bí mật từ `.env` |

SQLAlchemy, ipykernel và seaborn có trong danh sách dependency của môi trường. Sự có mặt của chúng không đồng nghĩa chúng là thành phần chính của từng bước xử lý đã báo cáo. Không có căn cứ để nói đã dùng notebook, Seaborn hoặc SQLAlchemy cho toàn bộ pipeline.

### 6.2 Học máy và quản lý thí nghiệm

Scikit-learn được dùng cho Random Forest, pipeline tiền xử lý, OneHotEncoder và các metric. XGBoost được dùng cho hồi quy cây tăng cường trên CPU. Joblib lưu và tải lại các mô hình đã huấn luyện. MLflow quản lý các run, tham số, metric, phiên bản thư viện và artifact. Matplotlib tạo biểu đồ kiểm tra dự báo theo từng trạm.

Phiên bản được ghi trong báo cáo thí nghiệm: Pandas 2.3.3, NumPy 2.5.4, scikit-learn 1.9.1, XGBoost 3.4.1, mlflow-skinny 3.5.0 và Joblib 1.6.0. Đây là phiên bản của thí nghiệm đã lưu, không phải khuyến nghị tự nâng cấp môi trường lên một phiên bản mới.

### 6.3 Phát triển và kiểm chứng

PowerShell được dùng để vận hành trên Windows; Docker CLI và Compose dùng để quản lý dịch vụ; pytest chạy các kiểm thử tự động. SHA-256 được dùng để phát hiện khác biệt nội dung tệp. Các lệnh đọc lại PostgreSQL, S3 và Grafana API được dùng để xác nhận thao tác đã tạo ra kết quả thực tế.

Trợ lý sử dụng công cụ chỉnh sửa tệp để tạo và sửa mã nguồn, công cụ chạy lệnh để kiểm tra và thực thi, công cụ đọc tài liệu/web để đối chiếu API và hướng dẫn backup, cùng công cụ xem ảnh để kiểm tra biểu đồ đánh giá. Đây là công cụ hỗ trợ triển khai, không phải dependency runtime mà người dùng phải cài thêm cho hệ thống.

Không triển khai React, Next.js hoặc một frontend web riêng. Giao diện hiện tại là Grafana, với cấu hình dashboard và truy vấn SQL do script Python tạo qua API.

## 7 Thu thập dữ liệu và lớp Bronze

### 7.1 Các nguồn dữ liệu

OpenAQ cung cấp metadata trạm/cảm biến và PM2.5 theo giờ. NASA FIRMS cung cấp phát hiện VIIRS của NOAA-20 và NOAA-21. Open-Meteo Historical Weather API cung cấp ERA5 gồm nhiệt độ, độ ẩm, lượng mưa, tốc độ và hướng gió. Natural Earth cung cấp ranh giới 11 quốc gia Đông Nam Á để kiểm tra tọa độ và gán quốc gia cho trạm.

Đã cấu hình và kiểm tra khóa FIRMS và OpenAQ. Các script không in khóa vào log. Endpoint có khóa trong đường dẫn được ghi dưới dạng mẫu đã thay khóa bằng ký hiệu. Mật khẩu và khóa không được đưa vào các tham số shell có thể hiện trên danh sách tiến trình.

### 7.2 Cấu trúc một batch

Mỗi batch có UUID, nguồn, thời điểm bắt đầu/kết thúc, tham số truy vấn, danh sách tệp, số bản ghi, checksum và trạng thái. Các trạng thái gồm `running`, `succeeded`, `partial` và `failed`. Raw lưu theo nguồn và ngày thu thập; ngày thu thập có thể khác ngày quan trắc trong tệp lịch sử.

`Batch.store` ghi tệp local bằng chế độ tạo mới, tải lên S3 rồi đọc lại để đối chiếu SHA-256. `Batch.finish` ghi manifest và cập nhật bảng `ingestion_batch`. Batch lỗi được giữ để truy vết, không tự đổi thành thành công hoặc âm thầm đưa vào Silver.

### 7.3 Giới hạn tải và khả năng tiếp tục

Đã bổ sung tải HTTPS có giới hạn thời gian kết nối và thời gian tổng. Tải OpenAQ có khoảng cách giữa các request và số lần thử bị giới hạn; không chạy vòng lặp vô hạn khi API trả lỗi hoặc hạn mức. Các đợt lịch sử tối đa 31 ngày, có giới hạn trang kết quả.

Đối với các nguồn đã có tệp phù hợp, script kiểm tra checksum trước khi tái sử dụng. Cache OpenAQ so sánh cả endpoint và tham số, vì cùng khoảng ngày nhưng khác sensor phải là các request khác nhau. FIRMS được chia thành các đoạn tối đa năm ngày trong đợt mở rộng để giới hạn kích thước request.

## 8 Chuẩn hóa Silver và phát hiện vấn đề chất lượng

Silver đọc các batch thành công, kiểm tra nội dung raw, chuẩn hóa UTC, đơn vị PM2.5 và kiểu dữ liệu, rồi loại trùng theo khóa của từng nguồn. Bản ghi được lưu lại hoặc bị loại có nguồn gốc rõ ràng đến batch/tệp. Dòng không thể chuẩn hóa được đưa vào quarantine cùng lý do.

Khóa loại trùng PM2.5 là cảm biến và giờ; khí tượng là trạm, giờ, loại và mô hình thời tiết; cháy là sản phẩm vệ tinh, instrument, tọa độ và thời điểm. Vì có mã vệ tinh trong khóa, loại trùng chưa phải bước gom hai vệ tinh thành một sự kiện cháy.

Đã phát hiện coverage 2.400% ở một số cảm biến OpenAQ. Giá trị bất thường này xuất hiện từ nguồn API, nên được giữ nguyên để kiểm tra và bị loại khỏi tập chất lượng nghiêm ngặt. Không sửa cơ học 2.400% thành 100% và không suy diễn rằng chỉ riêng bất thường coverage đã chứng minh giá trị PM2.5 là sai.

Đã phát hiện metadata mang mã quốc gia Indonesia nhưng tọa độ nằm ngoài ranh giới nước đó. Raw được giữ, còn lựa chọn trạm dùng kiểm tra hình học để loại trường hợp không khớp. Ranh giới Natural Earth phục vụ kỹ thuật phân tích, không được diễn giải như căn cứ pháp lý về lãnh thổ.

### 8.1 Snapshot Silver mới nhất

Run `ae13bbe1-6dbf-4897-a945-9b8218f6c224` được tạo sau đợt mở rộng thứ hai:

| Dataset | Số dòng sau loại trùng | Ghi chú |
|---|---:|---|
| Metadata trạm | 455 | Nhiều trạm từ khảo sát, không phải 455 trạm đủ dữ liệu để học máy |
| PM2.5 theo giờ | 8.538 | Gồm cả các trạm khảo sát không đạt lựa chọn Gold |
| Khí tượng | 6.000 | Cần lọc đúng ERA5 hồi cứu khi tạo tập học |
| Phát hiện vệ tinh | 98.445 | Tập tích lũy nhiều vùng/đợt, không phải số vụ cháy quanh ba trạm |

Có 1.625 dòng PM2.5 mang cảnh báo coverage ngoài 0–100% và 72 dòng thời tiết trong quarantine. Các con số này mô tả toàn snapshot Silver, không được gán thành số lỗi của mỗi batch riêng hoặc của Gold 90 ngày. Tập Gold chỉ lấy các dòng vượt qua điều kiện chất lượng liên quan.

## 9 Ghép dữ liệu và thiết kế đặc trưng Gold

### 9.1 Điều kiện chất lượng

Các giờ PM2.5 dùng trong tập nghiêm ngặt phải không có cờ lỗi, không giả lập, coverage trong 0–100%, độ hoàn chỉnh trong 75–100%, và khoảng kỳ vọng/quan trắc đúng một giờ. PM2.5 phải có giá trị hợp lệ. Khí tượng phải khớp trạm và giờ, là ERA5 hồi cứu, đủ các trường cần thiết.

Ngưỡng chọn trạm theo đợt là ít nhất 80% số giờ dự kiến. Đây là quy tắc kỹ thuật của lô thử, không phải chuẩn đảm bảo chất lượng cảm biến do cơ quan chuyên ngành ban hành.

### 9.2 Mốc thời gian và nhãn dự báo

`observed_at` biểu diễn đầu giờ đo, còn `period_end` là cuối giờ. PM2.5 trung bình của giờ chỉ được coi là biết sau cuối giờ; vì vậy `feature_cutoff_utc` bằng `period_end`.

Ví dụ một số đo cho khoảng 10:00–11:00 UTC được dùng tại mốc 11:00. Nhãn ba giờ sau là PM2.5 của khoảng 13:00–14:00, hoàn tất lúc 14:00. Trong bảng, nhãn được ghép với `observed_at + 3 giờ` và kết thúc tại `feature_cutoff_utc + 3 giờ`.

Nhãn được nối theo timestamp chính xác. Nếu thiếu giờ đích, nhãn để trống; không lấy hàng thứ ba tiếp theo vì ba hàng có thể không tương đương ba giờ khi chuỗi bị thiếu.

### 9.3 Đặc trưng cháy và khí tượng

| Nhóm | Trường hoặc cách tính |
|---|---|
| Phát hiện gần trạm | Số phát hiện trong bán kính 25, 50 và 100 km |
| Cửa sổ cháy | Từ cutoff trừ 24 giờ, tính đầu và không tính cuối |
| Cường độ phát hiện | Tổng FRP của các phát hiện trong 100 km |
| Khoảng cách | Khoảng cách đến phát hiện gần nhất trong 100 km |
| Khí tượng | Nhiệt độ, độ ẩm, lượng mưa, tốc độ và hướng gió ERA5 |
| PM2.5 quá khứ | Giờ hiện tại đã hoàn tất, lag 1 giờ, lag 3 giờ, trung bình 24 giờ |
| Biến chu kỳ dùng cho mô hình | Sin/cos của giờ, thứ trong tuần và hướng gió |
| Nguồn gốc | Batch của PM2.5, khí tượng, cháy, ranh giới và phiên bản Gold |

Khoảng cách được tính trên ellipsoid WGS84. Phát hiện bên kia biên giới vẫn được tính nếu nằm trong bán kính, vì biên giới hành chính không ngăn tác động không khí. Chỉ có trạm được gán quốc gia bằng ranh giới.

Trước khi ghi giá trị đếm bằng 0, pipeline kiểm tra đã lấy đủ các ngày/sản phẩm cần cho cửa sổ và bbox bao phủ vùng quanh trạm. Không có phát hiện trả về vẫn không chứng minh không có cháy: mây, giờ vệ tinh bay qua và độ nhạy cảm biến còn ảnh hưởng.

Trung bình 24 giờ yêu cầu đủ 24 giờ hợp lệ. Các chuỗi được reindex theo giờ trước khi shift/rolling, nên khoảng trống không bị bỏ qua. Khi ghép các đợt lịch sử, nhãn và lịch sử PM2.5 được tính lại trên cửa sổ hợp nhất để không tạo thiếu dữ liệu giả tại biên đợt.

### 9.4 Kết quả lô 30 ngày và lô 90 ngày

| Chỉ số | 30 ngày đã phục vụ | 90 ngày hiện phục vụ |
|---|---:|---:|
| Khoảng dữ liệu UTC | 11/09–10/10/2026 | 13/07–10/10/2026 |
| Dòng Gold | 2.135 | 5.672 |
| Dòng có nhãn t+3 giờ | 2.115 | 5.613 |
| Dòng đủ lịch sử và nhãn | 1.931 | 5.088 |
| Trạm xuất hiện trong Gold | 3 | 3 |
| Đã nạp PostgreSQL | Có | Có |
| Đã dùng cho đánh giá mô hình | Có | Chưa |

| Trạm trong cửa sổ 90 ngày | Giờ Gold | Giờ kỳ vọng | Độ phủ | Dòng đủ lịch sử và nhãn |
|---|---:|---:|---:|---:|
| CMT8 | 2.156 | 2.160 | 99,81% | 2.080 |
| OceanPark | 2.156 | 2.160 | 99,81% | 2.080 |
| Prabadang | 1.360 | 2.160 | 62,96% | 928 |

Prabadang có 288/720 giờ hợp lệ ở đợt 13/07–11/08, dưới ngưỡng 80%, nên cả đợt đó chưa được đưa vào Gold. Sau đó trạm đạt 665/720 và 695/720 giờ. 800 giờ không có trong Gold của trạm này bao gồm cả đợt bị loại, không đồng nghĩa toàn bộ 800 giờ đều không có số đo tại nguồn.

Trường `station_eligible_full_window` cho biết trạm có đủ độ phủ trên toàn 90 ngày. Chỉ hai trạm Việt Nam đạt. Nếu dùng cohort đủ độ phủ toàn kỳ, số dòng đủ lịch sử/nhãn hiện là 4.160, không phải toàn bộ 5.088 dòng của ba trạm.

Trong Gold 90 ngày, số phát hiện tối đa ở các cửa sổ 24 giờ là 12 trong 25 km, 33 trong 50 km và 89 trong 100 km. Đây là cực đại theo từng dòng trạm giờ, không phải tổng số vụ cháy.

## 10 PostgreSQL và lớp phục vụ truy vấn

Schema `analytics` lưu các phiên bản Gold và dữ liệu trạm giờ. `gold_run` lưu mã run, thời điểm tạo, số dòng, checksum Parquet và report JSON. `station_hour` lưu các trường được chọn với kiểu dữ liệu rõ ràng, đồng thời giữ payload đầy đủ để đối chiếu và truy vết.

Khóa chính của dữ liệu trạm giờ gồm mã Gold, cảm biến và giờ đo. View `latest_station_hour` chọn phiên bản mới nhất đã nạp. Script nạp đã được chạy hai lần cho cả lô 30 ngày và lô 90 ngày để xác nhận không nhân bản; sau khi nạp, nó đọc lại cả payload và cột có kiểu để so sánh với dữ liệu nguồn. View hiện phục vụ Gold `cce44436-084d-4777-bb3c-ef8961b210b6`, có 5.672 dòng.

Kết quả dự báo thử được lưu riêng trong `evaluation_run` và `evaluation_prediction`. Bảy biến thể trên 390 mẫu tạo 2.730 dòng dự báo. Việc lưu riêng giúp dashboard phân biệt quan sát với dự báo hồi cứu.

Hypertable `environment_observation_hourly` đã được tạo trong schema ban đầu, nhưng bản phục vụ hiện dùng `analytics.station_hour`. Snapshot phục hồi ghi hypertable mẫu có 0 chunk. Do đó chưa thể tuyên bố đã chứng minh hiệu quả của TimescaleDB cho toàn bộ Gold hoặc đã sử dụng compression, retention, continuous aggregates trong nghiệp vụ.

Tương tự, PostGIS đã được cài và cấu trúc hình học/index được chuẩn bị, nhưng phép tính đặc trưng batch hiện chạy bằng GeoPandas/Shapely/PyProj trên Python. Cần tách rõ việc có extension với việc đã triển khai một API không gian tương tác dựa trên extension đó.

## 11 Huấn luyện mô hình và kết quả đánh giá

### 11.1 Cách chia thời gian

Thí nghiệm đã hoàn thành dùng Gold 30 ngày. Tập được chia bằng timestamp chung cho mọi trạm, không xáo trộn ngẫu nhiên. Những mẫu có nhãn chạm hoặc vượt mốc tập tiếp theo bị loại để tránh dùng thông tin tương lai.

| Tập | Quy tắc thời gian chính | Số dòng đủ điều kiện |
|---|---|---:|
| Train | Trước 29/09, nhãn kết thúc trước 29/09 | 1.125 |
| Validation | Từ 29/09 đến trước 05/10, nhãn kết thúc trước 05/10 | 398 |
| Test | Từ 05/10 đến hết cửa sổ 10/10, nhãn hoàn tất trong cửa sổ | 390 |
| Refit trước test | Lịch sử trước 05/10 với nhãn đã hoàn tất | 1.532 |

Tổng train, validation và test nhỏ hơn 1.931 dòng vì có mẫu bị loại ở các biên. Refit có thể nhận lại một số mẫu quanh biên train/validation sau khi nhãn đã biết, nhưng vẫn không dùng nhãn của tập test.

### 11.2 Mô hình và nhóm đặc trưng

Baseline persistence dự báo PM2.5 tương lai bằng giá trị của giờ vừa hoàn tất. Hai họ mô hình học máy là Random Forest và XGBoost. Mỗi họ được so sánh theo ba nhóm đầu vào: lịch sử PM2.5; lịch sử cùng khí tượng; lịch sử, khí tượng và cháy.

Random Forest thử hai cấu hình với 200 cây, độ sâu 6 hoặc 10 và kích thước lá tối thiểu tương ứng 5 hoặc 2. XGBoost thử 200 cây sâu 3 và 300 cây sâu 5, learning rate 0,05. Seed bằng 42 và dùng tối đa bốn luồng CPU cho các mô hình này.

Danh sách cột đầu vào được cho phép tường minh. Nhãn tương lai, mã batch và các trường không thuộc danh sách không bị đưa vào mô hình. OneHotEncoder của mã trạm chỉ fit trên train. Khoảng cách không có phát hiện trong 100 km được mã hóa thành 101 kèm cờ có/không phát hiện, thay vì hiểu null như một khoảng cách đã biết.

Cấu hình được chọn bằng MAE trung bình đều giữa các trạm trên validation. Hai biến thể có và không có cháy trong cùng họ dùng chung cấu hình để so sánh đóng góp của đặc trưng cháy. Lựa chọn được lưu trước khi xem test, sau đó refit trên lịch sử trước test và đánh giá các biến thể trên cùng 390 dòng.

### 11.3 Kết quả trên tập test

Đơn vị MAE và RMSE là µg/m³; nhỏ hơn là tốt hơn. Macro MAE là trung bình MAE của từng trạm, cho mỗi trạm trọng số bằng nhau.

| Biến thể | MAE | RMSE | Macro MAE |
|---|---:|---:|---:|
| Persistence | 10,388 | 17,117 | 9,603 |
| RF với lịch sử | 11,523 | 18,494 | 10,722 |
| RF với lịch sử và khí tượng | 11,209 | 17,665 | 10,470 |
| RF với lịch sử khí tượng và cháy | 11,120 | 17,890 | 10,375 |
| XGB với lịch sử | 11,780 | 19,226 | 10,998 |
| XGB với lịch sử và khí tượng | 11,381 | 17,213 | 10,719 |
| XGB với lịch sử khí tượng và cháy | 11,417 | 17,911 | 10,714 |

RF có cháy được chọn bằng validation, nhưng MAE test 11,120 vẫn cao hơn baseline 10,388. Vì vậy chưa có cơ sở chọn mô hình này làm dự báo chính thức. Thêm cháy làm giảm macro MAE khoảng 0,095 ở RF và 0,005 ở XGB trong mẫu test này; mức chênh lệch nhỏ, không chứng minh lợi ích ổn định theo mùa hoặc trên trạm khác. Riêng pooled MAE của XGB tăng khi thêm cháy.

| Trạm | MAE persistence | MAE RF được chọn |
|---|---:|---:|
| Prabadang | 1,100 | 2,306 |
| CMT8 | 9,838 | 8,506 |
| OceanPark | 17,870 | 20,314 |

RF tốt hơn baseline ở CMT8 trong tập này, nhưng kém hơn tại hai trạm còn lại. Việc chỉ báo cáo một điểm trung bình sẽ che khuất khác biệt đó, nên kết quả được giữ cả mức tổng và mức từng trạm.

### 11.4 MLflow và khả năng tái lập

Experiment dùng tên `wildfire-pm25-retrospective-3h`, ID 2. Một parent run và 11 child run đã được hoàn tất. Số child run lớn hơn số biến thể test vì còn bao gồm các cấu hình ứng viên được đánh giá ở validation.

Đã lưu sáu mô hình học máy bằng Joblib, dự báo test, metric tổng và theo trạm, manifest chia tập, cấu hình, phiên bản thư viện, nguồn mã đã thực thi và report của Gold. Baseline không cần một tệp mô hình đã fit. Mô hình được chọn đã được tải lại từ artifact store, đối chiếu checksum và dự báo lại để kiểm tra khớp kết quả lưu.

Một sửa đổi sau thí nghiệm xử lý cảnh báo timestamp của Pandas/NumPy không được dùng để huấn luyện lại nhằm chọn kết quả đẹp hơn. Nguồn mã thực sự chạy trong thí nghiệm được giữ trong MLflow.

Gold 90 ngày mới là tập phát triển mở rộng. Script đánh giá 30 ngày đã được bổ sung chặn đầu vào Gold ghép để tránh vô tình áp dụng cách chia 30 ngày vào cửa sổ 90 ngày. Chưa huấn luyện lại trên 90 ngày và chưa có metric mới để báo cáo.

## 12 Giao diện người dùng đã xây dựng

### 12.1 Dashboard dữ liệu lịch sử

Địa chỉ: [Mở dashboard dữ liệu](http://127.0.0.1:3000/d/ptdll-history-v1).

Trang có 13 panel, gồm phần giải thích, bốn chỉ số tổng hợp, bản đồ vị trí trạm, chuỗi PM2.5, đặc trưng cháy theo bán kính, nhiệt độ, tốc độ gió, độ ẩm, bảng độ phủ và nguồn dữ liệu. Người dùng có thể chọn trạm, bán kính 25/50/100 km và khoảng thời gian.

Đồ thị được dựng theo lưới giờ và để trống khi không có dữ liệu. Màu điểm trên bản đồ là thang PM2.5 liên tục, không phải phân loại AQI. Bảng độ phủ tính trên toàn lô và được đặt tên để người dùng không nhầm nó thay đổi theo bộ lọc thời gian.

Đã kiểm chứng 11 truy vấn dữ liệu qua API Grafana cho cả toàn lô 30 ngày ở đợt trước và toàn lô 90 ngày ở đợt hiện tại, kèm kiểm tra một trạm trong một ngày. Bản 90 ngày có lưới 2.160 giờ; kiểm tra riêng Prabadang dùng ngày 12/08/2026, là ngày đầu thực sự có Gold của trạm này. Chưa hoàn tất kiểm tra trực quan mọi panel bằng ảnh chụp giao diện. Không coi kiểm thử API là thay thế đầy đủ cho việc kiểm tra bố cục hiển thị.

### 12.2 Dashboard đánh giá hồi cứu

Địa chỉ: [Mở dashboard đánh giá](http://127.0.0.1:3000/d/ptdll-evaluation-v1).

Trang đánh giá có năm panel: giải thích phạm vi, đường quan sát/baseline/mô hình, bảng kết quả bảy biến thể, sai số theo trạm và phần giới hạn diễn giải. Có bộ chọn trạm và mô hình. Các bảng ghi rõ kết quả của toàn tập test, tránh hiểu rằng thay đổi time picker sẽ tính lại toàn bộ metric.

Đã kiểm chứng ba panel có truy vấn dữ liệu qua API. Biểu đồ PNG riêng trong báo cáo thí nghiệm đã được mở kiểm tra hình ảnh. Dashboard đánh giá không hiển thị như một dịch vụ dự báo tương lai đang hoạt động.

### 12.3 Cập nhật giao diện cho 90 ngày đã hoàn thành

Mã cập nhật đã sửa tên bảng độ phủ để không cố định 30 ngày, bổ sung giải thích giờ bị loại do thiếu độ phủ, giữ liên kết sang trang đánh giá và kiểm tra một trạm từ ngày đầu thực sự có dữ liệu. Việc chọn ngày có dữ liệu cần thiết vì Prabadang không có Gold ở tháng đầu của cửa sổ 90 ngày.

Bản sửa cuối của `grafana_dashboard.py` đã có tại `D:\PTDLL` và được chạy thành công. Dashboard `ptdll-history-v1` hiện ở phiên bản 3, có 13 panel, thời gian mặc định từ 13/07/2026 00:00 đến 11/10/2026 00:00 UTC theo khoảng nửa mở, tức bao gồm hết ngày 10/10. Dashboard đánh giá vẫn giữ kết quả thí nghiệm cũ, không bị đổi thành một thí nghiệm 90 ngày chưa thực hiện.

## 13 Sao lưu phục hồi và quản lý an toàn dữ liệu

### 13.1 Những gì đã thực hiện

Đã có sao lưu S3 theo manifest/checksum và kiểm tra tính bền dữ liệu qua restart, tạo lại container ở các đợt trước. Sau đó đã bổ sung `system_backup.py` để sao lưu cả hai database PostgreSQL, dữ liệu/cấu hình Grafana, mã nguồn và một bản S3 mới đi kèm.

PostgreSQL được sao lưu bằng `pg_dump -Fc` với exported snapshot theo từng database. Snapshot không phải một giao dịch nguyên tử chung giữa PostgreSQL, Grafana và S3; nên chạy khi không đồng thời thu thập, huấn luyện hoặc sửa dashboard.

Grafana được tạm dừng ngắn khi sao chép SQLite và khởi động lại trong khối `finally`. Đây là cách tránh sao chép database ở trạng thái đang ghi dở. Bản backup có dữ liệu nhạy cảm như tài khoản và cấu hình mã hóa; không đưa lên Git hoặc chia sẻ công khai.

### 13.2 Kiểm chứng phục hồi thực tế

Container PostgreSQL thử được tạo riêng, không có mạng, không mở cổng, không gắn volume production và dùng tmpfs. Các database được nạp vào template sạch, gọi hàm pre/post restore của TimescaleDB khi cần. Sau nạp, công cụ so sánh số dòng, checksum nội dung từng bảng ứng dụng, trạng thái sequence, phiên bản extension và hypertable.

Đã sửa hai lỗi chỉ xuất hiện khi thử thực tế: quyền UID/GID trên thư mục tmpfs không phù hợp với PostgreSQL trong image, và template database của image tự thêm extension toolkit không có trong database gốc. Sau khi sửa quyền và dùng `template0`, phục hồi và đối chiếu đạt.

| Thành phần trong bản đã kiểm chứng | Kết quả |
|---|---|
| `wildfire_pm25` | 10 bảng ứng dụng, 12.839 dòng, nội dung khớp |
| `mlflow` | 34 bảng, 367 dòng, nội dung khớp |
| SQLite Grafana | 84 bảng khớp; có cả hai dashboard |
| Snapshot S3 | Bốn bucket, 311 object khớp checksum |
| Container thử | Đã dọn sau kiểm chứng |
| Dịch vụ chính sau backup | Grafana và MLflow qua kiểm tra HTTP; kiểm tra môi trường cũng đạt |

Các số liệu trên thuộc bản backup **sau khi thu thập bổ sung 60 ngày, nạp Gold 90 ngày và cập nhật dashboard**. Đã phục hồi hai database trong container cô lập, kiểm tra SQLite Grafana và SHA-256 của 311 object S3; tất cả đạt. Container thử đã được dọn, Grafana và MLflow qua kiểm tra HTTP sau quá trình này. 12.839 dòng là tổng các bảng ứng dụng của database, gồm dữ liệu và phiên bản đã lưu; không phải số dòng của riêng Gold mới nhất.

Bản system: `D:\PTDLL\backups\system-20261016T163926Z-e0c457`.

Bản S3 đi kèm: `D:\PTDLL\backups\s3-20261016T163941Z`.

Bản cũ trước mở rộng vẫn được giữ. Bản mới chứng minh phục hồi dữ liệu/dịch vụ ở thời điểm sao lưu; báo cáo và hướng dẫn được cập nhật sau đó, nên các tệp tài liệu mới nhất nằm trong thư mục dự án, không được ngầm coi là đã có trong snapshot tạo trước lúc sửa tài liệu.

### 13.3 Những giới hạn vẫn còn

Phục hồi Grafana mới được kiểm tra ở cấp SQLite và so sánh dữ liệu, chưa khởi động một Grafana riêng từ bản sao để kiểm tra toàn ứng dụng. S3 trong đợt system backup được kiểm tra toàn bộ object local bằng checksum, chưa được nạp vào một server S3 cô lập mới.

Backup nằm cùng ổ D; chưa có bảo vệ nếu ổ D bị hỏng. Chưa lập lịch chạy tự động, chính sách giữ/xóa bản cũ hay bản sao ngoài máy. `.env`, global roles PostgreSQL, Python venv và Docker image tar không nằm trong bản sao; khi chuyển máy cần chuẩn bị các thành phần đó riêng. Dump hiện bỏ owner/ACL nên không phải quy trình phục hồi nguyên trạng một hệ thống nhiều role tùy biến.

## 14 Kiểm thử và bằng chứng chất lượng kỹ thuật

Các kiểm thử tự động không chỉ kiểm tra script có chạy, mà tập trung vào lỗi có thể làm sai dữ liệu hoặc gây thao tác nhầm:

| Tệp kiểm thử | Nhóm điều kiện được kiểm tra |
|---|---|
| `test_ingestion.py` | Chuẩn hóa và lựa chọn dữ liệu ở bước thu thập |
| `test_silver.py` | Giá trị, thời gian, đơn vị, loại trùng và provenance |
| `test_common_window.py` | Điều kiện chất lượng và ghép nhãn theo đúng giờ |
| `test_gold.py` | Cửa sổ cháy, khoảng cách và đặc trưng PM2.5 quá khứ |
| `test_gold_sources.py` | Phạm vi ngày và nguồn dùng cho Gold |
| `test_bounded_download.py` | Quy tắc tải có giới hạn và bảo vệ cấu hình request |
| `test_history_expansion.py` | Lựa chọn trạm, tọa độ quốc gia, đếm thiếu giờ và biên ngày |
| `test_evaluation.py` | Chia theo thời gian, loại nhãn vượt biên, macro MAE và tiền xử lý chỉ học từ train |
| `test_system_backup.py` | Tệp bị sửa, vượt đường dẫn, chặn dọn nhầm container và phục hồi SQLite |
| `test_expanded_gold.py` | Lag/target qua biên đợt, không nội suy giờ thiếu, chặn trùng và cache khác sensor |

Lần chạy hồi quy mới nhất: **36 passed trong 3,03 giây**. Trước đó bộ kiểm thử vận hành là 32 trường hợp; đợt mở rộng bổ sung bốn trường hợp về hợp nhất dữ liệu. Việc kiểm thử dùng thư mục tạm riêng theo UUID để tránh lỗi quyền thư mục Temp trên Windows.

Các kiểm tra tích hợp đã thực hiện gồm đọc lại Parquet, đối chiếu S3, đọc lại dữ liệu PostgreSQL cho cả lô 30 và 90 ngày, tải lại mô hình MLflow, gọi truy vấn Grafana và thử phục hồi database. Lô 90 ngày đã vượt qua bước nạp PostgreSQL, nạp lặp không trùng và xuất bản Grafana. Toàn bộ 144 tệp raw của các đợt thu thập cũng đã được đối chiếu checksum local/S3.

Chưa có benchmark xử lý dữ liệu lớn, kiểm thử tải nhiều người dùng, thử mất toàn máy, kiểm thử dự báo trực tiếp hoặc đánh giá mô hình ở trạm hoàn toàn mới. Không dùng số lượng unit test để thay cho những kiểm chứng đó.

## 15 Các tệp chương trình và tài liệu đã tạo hoặc hoàn thiện

Các nhóm tệp chính trong dự án:

- Môi trường: `compose.yaml`, cấu hình trong `docker`, `requirements.txt`, `requirements-lock.txt`, `check_environment.py`, `PYTHON_SETUP.md`.
- Thu thập và lưu trữ: `ingest.py`, `bounded_download.py`, `verify_bronze.py`, `storage_admin.py`; tài liệu hiện hành: [pipeline dữ liệu](docs/PIPELINE_DU_LIEU.md).
- Chuẩn hóa và ghép nguồn: `silver.py`, `prepare_common_window.py`, `collect_gold_sources.py`, `collect_boundaries.py`; xem pipeline dữ liệu hợp nhất.
- Lịch sử theo tháng: `expand_history.py`, `collect_month_context.py`, `prepare_month_window.py`, `check_month_edges.py`; xem pipeline dữ liệu hợp nhất.
- Mở rộng 90 ngày: `backfill_history.py`, `process_history.py`, `combine_history_gold.py`, `test_expanded_gold.py`; xem pipeline dữ liệu hợp nhất.
- Gold và phục vụ: `build_gold.py`, `load_gold_postgres.py`, `grafana_dashboard.py`, các JSON trong `dashboards`.
- Mô hình: `train_evaluate.py`, `finalize_evaluation.py`, `publish_evaluation.py`, `test_evaluation.py`, `MODEL_EVALUATION.md`.
- Phục hồi: `system_backup.py`, `test_system_backup.py`, `BACKUP_RESTORE.md`.
- Tổng hợp: `README.md`, [kế hoạch hiện hành](KE_HOACH_DU_AN.md) và báo cáo lịch sử này.
- Hướng dẫn vận hành trên Windows: `HUONG_DAN_CHAY_DU_AN.md`, gồm khởi động, dashboard, kiểm tra, sao lưu và xử lý lỗi.

Danh sách thể hiện vai trò các tệp đã dùng trong quá trình triển khai; không thay thế lịch sử Git hoặc một thống kê chính xác về số dòng mã do từng người viết. Các thay đổi và tệp vốn có của người dùng được giữ lại.

## 16 Đánh giá hướng triển khai

Điểm mạnh hiện tại là có một đường đi từ dữ liệu thật đến kết quả có thể kiểm tra, giữ provenance, phân biệt raw với curated, có baseline để đối chiếu mô hình và đã thử phục hồi thay vì chỉ tạo backup. Các lỗi coverage, tọa độ, biên giờ và quyền phục hồi đã được phát hiện bằng dữ liệu hoặc chạy thực tế rồi ghi lại.

Ở quy mô 5.672 dòng Gold, cách xử lý Pandas trên một máy là hợp lý để kiểm chứng quy tắc. Tuy nhiên, nếu yêu cầu chấm bài lấy tài liệu cơ sở dữ liệu làm chuẩn bắt buộc, cần triển khai PySpark/Sedona, luồng MongoDB raw/debug và chứng minh TimescaleDB được dùng trong phục vụ. Không nên báo phần đó đã hoàn thành chỉ vì môi trường có Docker và PostgreSQL.

Điểm yếu lớn nhất về mô hình là dữ liệu chưa đủ rộng theo mùa và số trạm, cảm biến chưa có đối chứng hiệu chuẩn, và mô hình đã chọn chưa vượt baseline trên test. Việc tăng từ 30 lên 90 ngày tạo thêm dữ liệu phát triển, nhưng chưa tự chứng minh cải thiện dự báo. Cần giữ kết luận này trước khi dùng mô hình cho cảnh báo hoặc đưa ra diễn giải về tác động của cháy.

## 17 Công việc tiếp theo và điều kiện hoàn thành

### 17.1 Kết quả hoàn tất đợt 90 ngày

1. Đã đưa bản sửa cuối của script Grafana sang D sau khi kiểm tra checksum, không ghi đè thay đổi ngoài dự kiến.
2. Đã nạp đúng Gold `cce44436-084d-4777-bb3c-ef8961b210b6`, đối chiếu đủ 5.672 dòng và xác nhận lần nạp thứ hai không nhân bản.
3. Đã cập nhật dashboard sang 13/07–10/10; 11 truy vấn toàn lô và 11 truy vấn một trạm trong một ngày đều đạt. Trang đánh giá cũ được giữ.
4. Đã đối chiếu 144 tệp Bronze local/S3, tạo bản backup mới có 311 object và phục hồi thử thành công. Chi tiết tại mục 13.

Script `HOAN_TAT_LICH_SU_90_NGAY.ps1` đã được thực thi để hoàn thành các bước trên; không cần tải lại 60 ngày đã thu thập. Nếu chạy lại script, thao tác nạp dùng khóa phiên bản để tránh nhân bản, nhưng thao tác xuất bản và backup có thể tạo thêm phiên bản/dashboard snapshot và bản sao lưu mới.

### 17.2 Thiết kế vòng đánh giá tiếp theo

Chọn rõ cohort trạm đạt độ phủ toàn kỳ; phân biệt 4.160 dòng hoàn chỉnh của hai trạm Việt Nam với 5.088 dòng của toàn tập. Có thể dùng các tháng trước để đánh giá cuốn chiếu phục vụ phát triển. Mọi lựa chọn dựa trên kết quả đã xem phải được kiểm tra cuối cùng bằng một giai đoạn chưa dùng.

Không điều chỉnh tham số nhiều lần theo test 05–10/10 rồi báo đó là kiểm tra độc lập. Cần khóa quy tắc chọn mô hình, các mốc thời gian và chỉ số đánh giá trước khi xem test tiếp theo. Giữ persistence làm baseline và tiếp tục báo cáo sai số theo từng trạm.

Để dự báo trực tiếp, cần chọn nguồn khí tượng phù hợp lịch phát hành, ghi thời điểm dữ liệu thực sự khả dụng, xử lý độ trễ nguồn và chạy dự báo thử song song để đối chiếu với quan sát. Không thay ERA5 hồi cứu bằng nguồn khác mà bỏ qua khác biệt phân phối dữ liệu.

### 17.3 Hoàn thiện yêu cầu hệ thống

Các phần tiếp theo gồm lịch chạy có giới hạn retry, trạng thái pipeline, cảnh báo dữ liệu trễ, backup ngoài ổ D và diễn tập dựng lại toàn bộ dịch vụ. Sau khi thống nhất tài liệu nghiệm thu, bổ sung những thành phần bắt buộc như MongoDB, PySpark/Sedona, API phục vụ hoặc TimescaleDB hypertable, rồi đo hiệu năng bằng kịch bản cụ thể.

Mục tiêu khoảng 100.000 station hour thật chưa đạt. Việc mở rộng phải đi kèm kiểm tra nguồn, quyền sử dụng, thời gian quan trắc, độ thiếu và phân bố trạm. Không dùng dữ liệu giả lập để bù số lượng mẫu học máy.

## 18 Mã phiên bản và nguồn kiểm chứng

### 18.1 Các mã quan trọng

| Tài sản | Mã hoặc vị trí |
|---|---|
| Gold 30 ngày đã phục vụ | `fed99f53-6a42-4754-8aaa-72820075f344` |
| History bổ sung đợt đầu | `06bd244a-d819-4a92-b83b-13eecc045816` |
| Gold đợt 13/07–11/08 | `7f64c022-f71c-49f5-a579-f24ff178bfc2` |
| History bổ sung đợt hai | `33d4f83e-a9e9-4af5-8ef2-3f86dfa8bdc1` |
| Gold đợt 12/08–10/09 | `e9c1838f-c0a3-4563-9631-43000c15d78f` |
| Gold hợp nhất 90 ngày | `cce44436-084d-4777-bb3c-ef8961b210b6` |
| Evaluation đã hoàn thành | `3b73d464-3447-4faf-bb95-4188b33c9b89` |
| MLflow parent run | `be2f99456758459e881cc9800358cb95` |
| Silver sau mở rộng | `ae13bbe1-6dbf-4897-a945-9b8218f6c224` |

SHA-256 Parquet Gold 90 ngày:

```text
5fda92c2e85d126bf4460b5fc58747ae472b484986ecb9ba06c2f9e6aa9ec208
```

### 18.2 Báo cáo và tệp bằng chứng tại máy

- Gold 90 ngày: `D:\PTDLL\data\gold\cce44436-084d-4777-bb3c-ef8961b210b6\report.json` và `report.html`.
- Thí nghiệm: `D:\PTDLL\data\evaluation\3b73d464-3447-4faf-bb95-4188b33c9b89\report.json` và `report.html`.
- Biểu đồ dự báo đã kiểm tra: `test_forecasts.png` trong thư mục evaluation trên.
- Kiểm chứng Grafana lô 90 ngày hiện tại: `D:\PTDLL\dashboards\verification.json`.
- Kiểm chứng trang đánh giá: `D:\PTDLL\dashboards\evaluation-verification.json`.
- Kiểm tra bàn giao sau backup: `D:\PTDLL\dashboards\release90-verification.json`.
- Phục hồi sau mở rộng đã đạt: `D:\PTDLL\backups\system-20261016T163926Z-e0c457\restore-check-30c6bd2ceb2b.json`.
- Hai tài liệu thiết kế: `De_xuat_thiet_ke_CSDL_Project_Chay_rung_PM25_Ban_nop.docx` và `Thiet_ke_Pipeline_Du_lieu_lon_Chay_rung_PM25.docx` tại gốc dự án.

### 18.3 Tài liệu kỹ thuật tham khảo

- [NASA FIRMS Area API](https://firms.modaps.eosdis.nasa.gov/api/area/) và [khả dụng dữ liệu](https://firms.modaps.eosdis.nasa.gov/api/data_availability/).
- [OpenAQ API và giới hạn truy cập](https://docs.openaq.org/using-the-api/rate-limits).
- [Open-Meteo Historical Weather API và ERA5](https://open-meteo.com/en/docs/historical-weather-api).
- [Natural Earth Terms of Use](https://www.naturalearthdata.com/about/terms-of-use/).
- [TimescaleDB logical backup và restore](https://www.tigerdata.com/docs/deploy/self-hosted/backup-and-restore/logical-backup).
- [Grafana backup](https://grafana.com/docs/grafana/latest/administration/back-up-grafana/).
- [Scikit-learn về chia chuỗi thời gian](https://scikit-learn.org/stable/modules/generated/sklearn.model_selection.TimeSeriesSplit.html).

Các tài liệu tham khảo giải thích công nghệ và quy tắc nguồn. Bằng chứng rằng dự án đã thực hiện một bước cụ thể nằm trong mã nguồn, manifest, báo cáo kết quả và kết quả kiểm thử của dự án.

## 19 Bổ sung kiểm tra vận hành và báo cáo trạng thái

### 19.1 Phạm vi đã triển khai

`monitor_system.py` cung cấp một lệnh kiểm tra chỉ đọc, chạy bằng Python hiện có
trên Windows, không thêm thư viện hoặc container. Kết quả được lưu thành JSON
và HTML tiếng Việt trong từng thư mục riêng dưới `data/operations`. HTML là báo
cáo tĩnh, không phải ứng dụng web mới hoặc trang giám sát tự làm mới.

| Nhóm kiểm tra | Cách kiểm tra thực tế | Kết quả lúc 23:56 ngày 16/10/2026 |
|---|---|---|
| PostgreSQL và Gold | Kết nối với transaction chỉ đọc, giới hạn thời gian truy vấn; so số dòng SQL và hash Parquet local với metadata | Đạt: 5.672 dòng, 5.613 nhãn, 5.088 dòng đủ lịch sử/nhãn; SHA-256 khớp |
| S3 / SeaweedFS | Xác thực bằng cấu hình local, đọc danh sách bucket | Đạt: đủ bronze, silver, gold, mlflow |
| Grafana | Health API, xác thực và đọc hai dashboard | Đạt: dashboard lịch sử 13 panel, đánh giá 5 panel |
| MLflow | Truy vấn tracking API lấy danh sách thí nghiệm | Đạt |
| Lịch sử backup | Đọc manifest hoàn tất và báo cáo phục hồi gần nhất của backup mới nhất | Đạt: backup khoảng 0,28 giờ tuổi, lần phục hồi đã ghi có trạng thái passed |
| Dung lượng lưu trữ | Đọc dung lượng ổ chứa dự án bằng `shutil.disk_usage` | Đạt: khoảng 65,35 GiB trống; ngưỡng mặc định 5 GiB |

Kết quả được ghi lúc `2026-10-16T16:56:28.039899+00:00`, hoàn tất lúc
`16:56:29.448502+00:00`. Bằng chứng:
`D:\PTDLL\data\operations\20261016T165628Z-178e7835\report.json` và `report.html`.
Các số về dung lượng/tuổi backup chỉ đúng tại thời điểm chạy, không phải giá trị cố định.

### 19.2 Công nghệ và cơ chế an toàn

- Python standard library: `datetime`, `pathlib`, `hashlib`, `json`, `html`,
  `shutil`, `argparse`, `uuid`, `time` để xử lý thời gian UTC, hash theo từng khối,
  ghi báo cáo, escape nội dung HTML và đo thời gian từng kiểm tra.
- `psycopg`: truy vấn PostgreSQL bằng kết nối có `default_transaction_read_only=on`,
  connect timeout 5 giây, statement timeout 10 giây.
- `boto3`/`botocore`: đọc S3 với timeout và chỉ một lần thử, không tải lại toàn kho.
- `requests`: đọc API Grafana/MLflow; connect/read timeout 5/10 giây, không theo
  redirect, không dùng cấu hình proxy từ môi trường cho kết nối local.
- `python-dotenv`: đọc cấu hình có sẵn; không xuất nội dung `.env`, mật khẩu,
  token hoặc chuỗi exception ra báo cáo.
- Mỗi nhóm kiểm tra được cô lập lỗi: một dịch vụ lỗi không ngăn kiểm tra các nhóm
  còn lại. Mã thoát 0 = đạt, 1 = lỗi, 2 = cảnh báo; lỗi được ưu tiên cao hơn cảnh báo.
- Backup quá 48 giờ hoặc thiếu kết quả phục hồi đạt sẽ cảnh báo. Bản backup chưa
  hoàn tất hoặc báo cáo phục hồi lỗi không bị che bởi một bản thành công cũ.
  Ngưỡng tuổi backup và dung lượng có thể thay đổi bằng tham số dòng lệnh.

### 19.3 Kiểm thử và lỗi đã xử lý

Đã bổ sung 11 kiểm thử cho việc che thông tin exception, tiếp tục sau lỗi, backup
hợp lệ/quá hạn/thiếu phục hồi/phục hồi lỗi/thời gian tương lai, backup chưa hoàn
tất, báo cáo JSON hỏng, escape HTML và bắt buộc timestamp có múi giờ.

Lần chạy pytest không chỉ định danh sách tệp ban đầu phát hiện 28 lỗi thu thập
kiểm thử do quét cả các bản mã nguồn trong `backups`. Đã bổ sung cấu hình
`pyproject.toml` để loại backup, dữ liệu và thư mục sinh tự động khỏi phạm vi
quét; không xóa hoặc sửa các bản backup. Sau thay đổi, chạy lại toàn bộ suite:
**47 passed in 3.95s**. Hướng dẫn chạy đã chuyển sang lệnh pytest chung để tự
bao gồm kiểm thử mới.

### 19.4 Giới hạn và công việc tiếp theo

Đây là kiểm tra nhanh theo yêu cầu, **chưa cài lịch chạy nền, chưa gửi cảnh báo
tự động, chưa tạo backup theo lịch**. Không tự restart Docker, thu thập nguồn
ngoài, huấn luyện mô hình hoặc thay đổi dữ liệu đang phục vụ.

Kiểm tra số dòng/hash không thay thế đối chiếu từng payload SQL. Kiểm tra bucket
không thay thế SHA-256 toàn bộ S3. Kiểm tra Grafana API không thay thế kiểm thử
truy vấn từng panel hoặc kiểm tra giao diện bằng mắt. Mục backup chỉ đọc kết quả
phục hồi đã có, **không khẳng định đã chạy một cuộc phục hồi mới** hoặc phát hiện
mọi hư hỏng backup phát sinh sau lần xác minh cũ.

Backup hệ thống gần nhất được tạo trước mã giám sát và cập nhật tài liệu lần này,
nên **chưa chứa các tệp mới**. Không sửa manifest của backup cũ để giả lập chúng
đã được sao lưu. Dữ liệu và mô hình không thay đổi trong đợt bổ sung này.

Bước tiếp theo phù hợp là thống nhất lịch kiểm tra/sao lưu và nơi giữ bản sao
ngoài ổ D; sau đó mới cài lịch chạy nền. Nhánh mô hình vẫn cần kế hoạch đánh giá
90 ngày riêng, không tái dùng máy móc cách chia 30 ngày hoặc coi tập test đã xem
là một tập đánh giá độc lập mới.
