# Hướng dẫn chạy dự án PTDLL trên Windows

> Hướng đề tài mới từ 30/10/2026 là dự báo điểm nóng cháy theo ô lưới. Sau khi dịch vụ sẵn sàng, launcher mở [dashboard điểm nóng 24 giờ](http://127.0.0.1:3000/d/ptdll-wildfire-v1) nếu đã công bố. Xem [pipeline mới](docs/DU_BAO_CHAY_RUNG.md) để tạo dữ liệu/model/dự báo. Phần hướng dẫn bên dưới giữ thao tác vận hành và các dashboard PM2.5 của giai đoạn trước.

Trạng thái hướng dẫn vận hành legacy: 31/10/2026. Dự án đang ở `D:\PTDLL`.
Hướng dẫn này dùng môi trường đã cài trên máy và giữ các thao tác PM2.5/dashboard
lịch sử; quy trình wildfire hiện hành nằm trong [README](README.md), [báo cáo điều phối](docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md) và [kịch bản demo](docs/KICH_BAN_DEMO_BIG_DATA.md).

Hiện dashboard dữ liệu phục vụ 90 ngày từ 13/07 đến hết 10/10/2026, có 5.672 dòng
Gold. Trang đánh giá mô hình vẫn là thí nghiệm 30 ngày đã thực hiện trước đó.
Chưa có dự báo trực tiếp hoặc lịch tự cập nhật dữ liệu.

## 1 Cách mở nhanh để xem dự án

### Cách nhanh nhất: một lệnh duy nhất

Nếu Docker Desktop đã được cài và `.venv` đã có, mở PowerShell rồi chạy:

```powershell
cd D:\PTDLL
.\CHAY_DU_AN.cmd
```

Script tự mở Docker Desktop khi cần, khởi động các dịch vụ, chờ chúng sẵn sàng, nạp
Gold mới nhất vào PostgreSQL, xuất bản dashboard nếu chưa có, chạy kiểm tra môi
trường và mở dashboard. Chạy lại không nhân bản dữ liệu. Dừng hệ thống (giữ nguyên
volume) bằng `.\CHAY_DU_AN.cmd -Stop`. Các bước thủ công bên dưới chỉ cần thiết khi
bạn muốn kiểm soát từng bước hoặc xử lý sự cố.

### Bước 1 Mở Docker Desktop

Mở menu Start của Windows, tìm **Docker Desktop** rồi mở ứng dụng. Chờ Docker
báo engine đang chạy. Sau khi vừa bật máy, việc này có thể mất một lúc.

Bạn không cần mở Ubuntu hay một máy ảo bằng tay. Docker Desktop sử dụng WSL2
ở phía dưới; mã Python của dự án chạy từ môi trường ảo trên Windows.

### Bước 2 Mở PowerShell và khởi động dịch vụ

Mở Windows Terminal hoặc PowerShell. Dán các dòng dưới đây:

```powershell
cd D:\PTDLL
$DockerExe = 'C:\Program Files\Docker\Docker\resources\bin\docker.exe'
& $DockerExe compose up -d
& $DockerExe compose ps
```

Đường dẫn đầy đủ giúp chạy được ngay cả khi lệnh `docker` chưa có trong PATH.
Nếu máy nhận lệnh `docker`, bạn cũng có thể dùng `docker compose up -d`.

Kết quả mong đợi là các service `db`, `minio`, `mlflow`, `grafana` ở trạng thái
`Up`; database có thể cần thêm thời gian để chuyển sang `healthy`.
`minio-init` là tác vụ tạo bucket một lần: kết thúc với mã 0 là bình thường.
MongoDB không cần bật để xem dự án hiện tại.

### Bước 3 Kiểm tra môi trường

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe check_environment.py
```

Lần kiểm tra thành công sẽ có các dòng `PASS` cho packages, Parquet, PostgreSQL,
S3, MLflow và Grafana. Khóa FIRMS/OpenAQ được báo `configured`; chương trình không
in giá trị khóa. Nếu mới bật Docker và kiểm tra thất bại vì dịch vụ chưa sẵn sàng,
đợi dịch vụ khởi động xong rồi chạy lại bước này.

### Bước 4 Mở giao diện

- [Dashboard dữ liệu lịch sử 90 ngày](http://127.0.0.1:3000/d/ptdll-history-v1).
- [Dashboard đánh giá mô hình hồi cứu](http://127.0.0.1:3000/d/ptdll-evaluation-v1).
- [MLflow quản lý thí nghiệm](http://127.0.0.1:5000).

Nếu Grafana yêu cầu đăng nhập, dùng tài khoản và mật khẩu đã cấu hình trong
`D:\PTDLL\.env`, tại `GRAFANA_ADMIN_USER` và `GRAFANA_ADMIN_PASSWORD`.
Đây là tài khoản Grafana local, không phải tài khoản NASA hoặc OpenAQ.
Không gửi nguyên tệp `.env` vào báo cáo, Git hoặc cuộc trò chuyện.

Bạn cũng có thể mở trang bằng PowerShell:

```powershell
Start-Process 'http://127.0.0.1:3000/d/ptdll-history-v1'
```

Chỉ để xem dữ liệu hiện có, bạn không cần thu thập lại, huấn luyện lại hoặc chạy
script hoàn tất 90 ngày. Phần nạp dữ liệu và cập nhật dashboard đã được thực hiện.

## 2 Cách đọc dashboard dữ liệu

Ở đầu trang, chọn trạm, bán kính và khoảng thời gian. Thời gian mặc định là
13/07/2026 00:00 đến 11/10/2026 00:00 UTC; đầu cuối là khoảng nửa mở, nên hiển thị
đến hết ngày 10/10. Không chọn “Last 6 hours” để xem lô lịch sử này: khoảng đó
không trùng thời gian dữ liệu và biểu đồ có thể rỗng.

Các nội dung chính:

| Nội dung                              | Ý nghĩa                                                               |
| -------------------------------------- | ----------------------------------------------------------------------- |
| Giờ đo, số trạm, PM2.5 trung bình | Tổng hợp trong bộ lọc hiện tại                                    |
| Bản đồ                              | Vị trí trạm, màu theo PM2.5 trung bình, không phải AQI           |
| Đường PM2.5                         | Giá trị theo giờ; khoảng trống là không có dòng Gold           |
| Điểm nóng 25/50/100 km              | Lần phát hiện vệ tinh trong 24 giờ trước cutoff                  |
| Nhiệt độ, gió, độ ẩm            | ERA5 hồi cứu, không phải cảm biến thời tiết tại trạm          |
| Bảng độ phủ                        | Độ đầy đủ trên toàn lô 90 ngày, không đổi theo time picker |

Hai trạm Việt Nam, CMT8 và OceanPark, mỗi trạm có 2.156/2.160 giờ Gold.
Prabadang có 1.360/2.160 giờ, bắt đầu từ 12/08 trong Gold. Nếu chọn riêng Prabadang
ở tháng đầu của cửa sổ, không có dữ liệu là đúng trạng thái hiện tại. Các giờ
không có trong Gold gồm cả đợt bị loại vì độ phủ thấp, không phải tất cả đều là
giờ cảm biến không đo.

Dashboard dùng UTC. Việt Nam là UTC+7; ví dụ 10:00 UTC tương ứng 17:00 giờ Việt Nam.
Không cộng các số điểm nóng ở nhiều giờ để suy ra tổng vụ cháy: cửa sổ 24 giờ
chồng lấp và hai vệ tinh có thể thấy cùng một khu vực.

## 3 Cách xem kết quả mô hình

Mở dashboard đánh giá và chọn trạm/mô hình để so sánh đường quan sát, baseline
và dự báo hồi cứu. Các bảng kết quả trình bày toàn tập test, không phải metric
được tính lại sau mỗi lần bạn đổi khoảng thời gian.

Thí nghiệm hiện có dùng 390 dòng test từ lô 30 ngày. Baseline giữ nguyên PM2.5
có MAE khoảng 10,388 µg/m³; RF được chọn từ validation có MAE khoảng 11,120 µg/m³.
Vì RF chưa vượt baseline trên test, hệ thống chưa công bố dự báo chính thức.

Trong MLflow, mở experiment `wildfire-pm25-retrospective-3h` hoặc
[mở trực tiếp parent run](http://127.0.0.1:5000/#/experiments/2/runs/be2f99456758459e881cc9800358cb95)
để xem metric, tham số và artifact. Dữ liệu 90 ngày đã sẵn sàng cho bước phát
triển tiếp theo, nhưng chưa được huấn luyện/đánh giá bằng một thí nghiệm mới.

## 4 Chạy Python mà không cần kích hoạt môi trường

Các lệnh trong hướng dẫn đều gọi thẳng Python của `.venv`:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe --version
.\.venv\Scripts\python.exe -m pip check
```

Python dự án là 3.12.10. `pip check` thành công sẽ báo không có dependency bị hỏng.
Không dùng `python` mặc định của Windows nếu nó trỏ sang phiên bản khác.

Nếu muốn hiện `(.venv)` trên dòng lệnh, bạn có thể kích hoạt cho phiên PowerShell:

```powershell
cd D:\PTDLL
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
```

Thay đổi execution policy ở đây chỉ có hiệu lực trong cửa sổ PowerShell hiện tại.
Đóng cửa sổ sẽ hết hiệu lực. Không cần đổi policy toàn máy để dùng các lệnh gọi
trực tiếp `.venv\Scripts\python.exe`.

## 5 Kiểm tra dữ liệu và chạy kiểm thử khi cần

Kiểm tra nội dung raw trên ổ D và S3:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe verify_bronze.py
```

Ở trạng thái bàn giao hiện tại, kết quả cuối là 144 tệp raw khớp SHA-256.
Số lượng có thể tăng sau khi thu thập thêm; điều quan trọng là không có lỗi checksum.

Để chạy lại toàn bộ kiểm thử (đã bổ sung kiểm thử vận hành):

```powershell
cd D:\PTDLL
$TestTemp = Join-Path 'D:\PTDLL\.pytest_tmp' ([guid]::NewGuid().ToString())
if (Test-Path -LiteralPath $TestTemp) { throw 'Thu muc test phai la thu muc moi' }
.\.venv\Scripts\python.exe -m pytest -q --basetemp $TestTemp
```

Thư mục tạm riêng tránh lỗi quyền Temp đã gặp trên Windows. Chạy kiểm thử không
tự thu thập thêm lịch sử hoặc huấn luyện lại mô hình. Bạn không cần chạy toàn bộ
kiểm thử mỗi lần chỉ mở dashboard.

## 6 Nạp lại đúng Gold 90 ngày nếu cần

Đây là thao tác bảo trì, **đã hoàn thành**, không phải bước bắt buộc khi mở dự án.

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe load_gold_postgres.py --gold-run cce44436-084d-4777-bb3c-ef8961b210b6
.\.venv\Scripts\python.exe grafana_dashboard.py
```

Script nạp dùng khóa phiên bản/cảm biến/giờ nên chạy lại cùng run không nhân bản
dữ liệu. Kết quả đã kiểm chứng là `verified_rows=5672` và `latest_rows=5672`.
Script Grafana xuất bản lại cấu hình dashboard quản lý bởi dự án, có thể tạo thêm
phiên bản và bản sao cấu hình cũ. Nếu bạn đã tự chỉnh giao diện, nên giữ bản xuất
dashboard trước khi chạy lại vì script sẽ tạo cấu hình từ mã nguồn.

Luôn chỉ định đúng `--gold-run` khi muốn dùng phiên bản cụ thể. Nạp một run cũ
không nhất thiết làm nó thành phiên bản mới nhất trong view, vì thứ tự chọn dựa
trên thời điểm tạo run, không đơn thuần là thời điểm bạn chạy lệnh nạp.

## 7 Sao lưu và kiểm tra phục hồi

Khi cần tạo một bản sao mới:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe system_backup.py snapshot-and-verify
```

Lệnh sao lưu hai database, thư mục Grafana, cấu hình/mã nguồn và S3. Grafana sẽ
tạm dừng ngắn để sao chép SQLite nhất quán rồi tự khởi động lại. Nên thực hiện
khi không thu thập dữ liệu, huấn luyện hoặc chỉnh dashboard cùng lúc.

Phần kiểm chứng dựng PostgreSQL riêng, không gắn volume production, đối chiếu
dữ liệu sau phục hồi rồi dọn container thử. SQLite Grafana được kiểm tra riêng;
object S3 trong bản sao được kiểm tra checksum. Đây chưa phải diễn tập dựng
lại toàn bộ ứng dụng trên máy khác.

Bản system mới nhất đã kiểm chứng ngày 31/10/2026:

```text
D:\PTDLL\backups\system-20261031T104329Z-a286e0
D:\PTDLL\backups\s3-20261031T104355Z
```

Giữ cả hai thư mục. Restore-check `restore-check-3d792e644bb3.json` pass: PostgreSQL
`wildfire_pm25` có 12 bảng/58.923 dòng, `mlflow` có 34 bảng/625 dòng; Grafana SQLite
đạt integrity check và 84 bảng khớp; 4 bucket/369 object S3 khớp SHA-256 trong bản
sao local. Wildfire local có 3 root/895 file/891.294.082 byte khớp checksum.
Restore drill chưa khởi động Grafana độc lập hoặc nạp S3 lên server khác; backup vẫn
cùng ổ D nên chưa có offsite protection. Xem [BACKUP_RESTORE.md](BACKUP_RESTORE.md)
để biết phạm vi và thao tác chính xác.

Muốn kiểm tra lại bản này mà không tạo snapshot mới:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe system_backup.py verify --folder 'D:\PTDLL\backups\system-20261031T104329Z-a286e0'
```

Không chạy `storage_admin.py restore` chỉ để thử: lệnh đó ghi vào S3 đang dùng và
có thể ghi đè object trùng khóa. Xem [BACKUP_RESTORE.md](BACKUP_RESTORE.md) để hiểu
phạm vi phục hồi, các bí mật phải lưu riêng và giới hạn backup cùng ổ D.

## 8 Dừng và mở lại hệ thống

Đóng trình duyệt không dừng các container. Nếu muốn giải phóng tài nguyên:

```powershell
cd D:\PTDLL
& 'C:\Program Files\Docker\Docker\resources\bin\docker.exe' compose stop
```

Dữ liệu vẫn nằm trong volume. Khi muốn mở lại, bật Docker Desktop rồi chạy:

```powershell
cd D:\PTDLL
& 'C:\Program Files\Docker\Docker\resources\bin\docker.exe' compose up -d
```

Không thêm `--volumes` vào lệnh xóa hệ thống và không dùng chức năng xóa volume
của Docker Desktop khi chỉ muốn tắt dự án; volume chứa database và object storage.

## 9 Xử lý các lỗi thường gặp

| Hiện tượng                                 | Cách kiểm tra và xử lý                                                                                                                                                  |
| --------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Không nhận lệnh `docker`                 | Dùng đường dẫn Docker đầy đủ trong mục 1                                                                                                                           |
| Báo không kết nối được Docker engine   | Mở Docker Desktop, chờ engine chạy; thử lệnh `docker version` bằng đường dẫn đầy đủ                                                                          |
| Docker báo WSL chưa sẵn sàng              | Chạy `wsl --status`; nếu vừa cài/cập nhật WSL thì khởi động lại Windows. Không xóa distro hoặc dữ liệu Docker để thử                                    |
| `Activate.ps1` bị chặn                    | Dùng trực tiếp `.venv\Scripts\python.exe`; hoặc đặt execution policy trong phạm vi Process như mục 4                                                              |
| Python thiếu module                          | Kiểm tra đã gọi đúng Python trong `D:\PTDLL\.venv`, sau đó chạy `-m pip check`                                                                                  |
| PostgreSQL từ chối kết nối                | Kiểm tra container `db` đã healthy và cổng dự án là 55432, không phải mặc định 5432                                                                           |
| Grafana không mở ở cổng 3000              | Kiểm tra service `grafana`, chạy lại `compose up -d`, rồi `check_environment.py`                                                                                   |
| Trang mở được nhưng biểu đồ trống    | Chọn đúng khoảng lịch sử; riêng Prabadang chọn ngày từ 12/08 trở đi                                                                                              |
| Màu/bản đồ nền không tải               | Bản đồ nền cần Internet; kiểm tra các bảng và chuỗi dữ liệu có vẫn hoạt động hay không                                                                     |
| Khóa API thiếu hoặc API giới hạn request | Không ảnh hưởng bản dữ liệu lịch sử đã lưu nếu các dịch vụ local vẫn chạy; kiểm tra `.env` trước khi thu thập mới, không gọi liên tục để thử |
| Checksum khác hoặc phục hồi báo failed   | Giữ nguyên bản lỗi để kiểm tra; không sửa manifest thành passed hoặc phục hồi đè production                                                                   |

Lệnh xem trạng thái và log gần nhất:

```powershell
cd D:\PTDLL
$DockerExe = 'C:\Program Files\Docker\Docker\resources\bin\docker.exe'
& $DockerExe compose ps -a
& $DockerExe compose logs --tail 50 grafana
& $DockerExe compose logs --tail 50 db
```

Log có thể chứa thông tin cấu hình. Khi gửi lỗi để hỗ trợ, bỏ mật khẩu, API key,
chuỗi kết nối có bí mật và nội dung `.env`.

## 10 Những lệnh không cần chạy trong sử dụng hằng ngày

`backfill_history.py` và `process_history.py` dùng để thu thập/xử lý một đợt mới,
có thể gọi API và tạo thêm batch. `train_evaluate.py` tạo các run huấn luyện mới;
script hiện chỉ dành cho thí nghiệm 30 ngày và chủ động chặn Gold ghép 90 ngày.
Không chạy các script này chỉ để mở giao diện.

`HOAN_TAT_LICH_SU_90_NGAY.ps1` đã chạy thành công. Nếu chạy lại, nó kiểm tra
môi trường, nạp lại cùng Gold, xuất bản lại dashboard, kiểm tra Bronze và tạo thêm
backup. Không cần thực hiện lại toàn bộ quy trình này mỗi ngày.

## 11 Các tài liệu nên đọc tiếp

### Kiểm tra vận hành và mở báo cáo trạng thái

Sau khi Docker Desktop và các service đã chạy, thực hiện:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe monitor_system.py
$MonitorExitCode = $LASTEXITCODE
Write-Host "Mã kết quả: $MonitorExitCode"
```

Lệnh in đường dẫn `D:\PTDLL\data\operations\<thời-điểm>-<mã>\report.html`.
Mở đúng tệp vừa được in bằng File Explorer hoặc dán đường dẫn vào trình duyệt.
Tệp `report.json` trong cùng thư mục dành cho đối chiếu kỹ thuật.

- `PASS`, mã thoát **0**: tất cả kiểm tra trong phạm vi lệnh đạt.
- `WARN`, mã thoát **2**: cần chú ý, ví dụ backup quá 48 giờ, chưa có bản phục hồi đạt hoặc ổ đĩa trống dưới 5 GiB.
- `FAIL`, mã thoát **1**: ít nhất một kiểm tra lỗi, ví dụ không kết nối được dịch vụ hoặc Gold không khớp metadata.

Nếu có cả lỗi và cảnh báo, kết quả chung là `FAIL`. Kiểm tra lỗi không ngăn các
nhóm còn lại chạy. Khi Docker tắt, lệnh sẽ báo lỗi kết nối; nó không tự mở Docker.

Ngưỡng có thể điều chỉnh theo nhu cầu, không làm thay đổi dữ liệu:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe monitor_system.py --backup-max-age-hours 72 --min-free-gib 10
```

Lệnh chỉ đọc dịch vụ và ghi báo cáo local; không gọi NASA/OpenAQ, không huấn luyện,
không sửa database, không phục hồi đè hoặc dừng container. Mỗi lần chạy tạo một
thư mục riêng, không xóa báo cáo cũ. HTML là ảnh chụp trạng thái lúc chạy, không
tự cập nhật. Chưa cài lịch chạy nền hoặc gửi cảnh báo tự động.

Giới hạn: mục backup chỉ đọc manifest và kết quả lần phục hồi đã ghi, không thay
thế `system_backup.py verify`; S3 chỉ kiểm tra bucket, không đối chiếu toàn bộ
object. Grafana được kiểm tra qua API, chưa xác nhận từng biểu đồ bằng mắt.
Gold 90 ngày là dữ liệu hồi cứu cố định, không bị báo quá hạn theo ngày hiện tại.
`pyproject.toml` loại thư mục backup/dữ liệu khỏi quá trình tìm kiểm thử, tránh
pytest chạy nhầm những bản mã nguồn đã sao lưu.

### Tài liệu liên quan

- [Báo cáo triển khai chi tiết](BAO_CAO_CHI_TIET_PTDLL_2026_10_16.md): kiến trúc, công nghệ, kết quả và phần còn thiếu.
- [Pipeline và dữ liệu lịch sử 90 ngày](docs/PIPELINE_DU_LIEU.md): độ phủ, quy tắc ghép và hạn chế khi đánh giá mới.
- [Phân tích và kế hoạch hoàn thiện](KE_HOACH_DU_AN.md): đối chiếu source, kiến trúc, ưu tiên và tiêu chí nghiệm thu.
- [Báo cáo điều phối hiện hành](docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md): phân tích, crosswalk yêu cầu, kiến trúc, kết quả G4–G6 và roadmap.
- [Kịch bản demo hiện hành](docs/KICH_BAN_DEMO_BIG_DATA.md): luồng demo trợ lý offline và launcher refresh/train.
- [Đánh giá mô hình](MODEL_EVALUATION.md): cách chia thời gian, baseline và kết quả thực tế.
- [Sao lưu và phục hồi](BACKUP_RESTORE.md): thao tác và giới hạn bảo vệ dữ liệu.

Với mục đích xem kết quả hiện tại, quy trình thông thường chỉ là: mở Docker
Desktop, chạy `compose up -d`, kiểm tra môi trường rồi mở dashboard.
