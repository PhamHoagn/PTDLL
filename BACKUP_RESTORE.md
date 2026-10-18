# Sao lưu và kiểm tra phục hồi

Chạy tại `D:\PTDLL` bằng Python trong `.venv`, khi Docker Desktop đang hoạt động.

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe system_backup.py snapshot-and-verify
```

Lệnh tạo thư mục `backups/system-<UTC>-<mã>` mới, không ghi đè bản cũ. Grafana
tạm dừng trong lúc sao chép SQLite và được khởi động lại trong khối `finally`.
Nên chạy lúc không thu thập dữ liệu, huấn luyện hoặc chỉnh dashboard. PostgreSQL
và MLflow vẫn hoạt động; từng database có snapshot nhất quán riêng, nhưng đây
không phải snapshot nguyên tử đồng thời của tất cả dịch vụ.

## Những gì được lưu

- Hai database `wildfire_pm25` và `mlflow` ở định dạng `pg_dump -Fc`; gồm dữ liệu,
  schema, phiên bản Gold, dự báo thử và lịch sử/metric/tham số của MLflow.
- Thư mục dữ liệu Grafana: SQLite, dashboard, tài khoản, cấu hình lưu trong DB và plugin;
  thêm `/etc/grafana` và cấu hình provisioning.
- Mã Python, tài liệu Markdown, cấu hình Compose, requirements và thư mục `docker`.
- Bản sao S3 mới gồm bốn bucket và từng object, có SHA-256.
  Tệp `manifest.json` của bản system trỏ tới thư mục S3 cùng cấp.
- ID image Docker chính xác đang chạy để thử phục hồi bằng đúng phiên bản.

**Giữ cả hai thư mục system và S3 đi kèm.** Bản này không chứa `.env`, Python venv,
image Docker xuất ra tar, dữ liệu MongoDB tùy chọn hoặc toàn bộ thư mục dữ liệu local.
Các tệp đã đưa lên S3 được bảo vệ bởi bản sao S3; tệp chỉ có ở local không được
ngầm coi là đã sao lưu. Nếu chuyển máy, cần dựng lại `.venv`, tải đúng image và
khôi phục `.env` từ nơi lưu bí mật riêng. Công cụ không sao lưu global roles;
tạo lại tài khoản PostgreSQL của dự án khi dựng máy mới. Dump bỏ owner/ACL nên
không dùng quy trình này để phục hồi nguyên trạng hệ thống nhiều role tùy biến.

Bản sao database Grafana có thông tin tài khoản và bí mật đã mã hóa; bản sao dữ liệu
khác cũng có thể nhạy cảm. Không đẩy thư mục backup lên Git hoặc chia sẻ công khai.
Nếu thay khóa mã hóa Grafana, cần giữ khóa đó riêng để giải mã datasource sau phục hồi.

## Phục hồi thử an toàn

```powershell
.\.venv\Scripts\python.exe system_backup.py verify --folder "D:\PTDLL\backups\system-<UTC>-<mã>"
```

Lệnh kiểm tra checksum trước, rồi tạo container PostgreSQL riêng có tên
`ptdll-restore-...`, không mạng, không mở cổng, không gắn volume dữ liệu thật.
Database thử nằm trên tmpfs và mất khi container được dọn. Sau `pg_restore`, công cụ
đối chiếu số dòng **và checksum toàn bộ nội dung** từng bảng ứng dụng, trạng thái
sequence, phiên bản extension và danh sách hypertable. Bảng/chunk nội bộ extension
được kiểm tra qua bảng logic tương ứng; không so sánh toàn bộ catalog hệ thống.

TimescaleDB dùng `timescaledb_pre_restore()` trước và `timescaledb_post_restore()`
sau khi nạp dump. Chạy bằng image ID đã lưu; nếu image này không còn trên máy,
lệnh sẽ dừng thay vì tự tải phiên bản mới.

Grafana được phục hồi thành một SQLite riêng, chạy `integrity_check` và so sánh
nội dung tất cả bảng, kể cả bảng tài khoản/datasource. Tệp thử được giữ trong thư
mục backup để kiểm tra lại. **Chưa thử khởi động một Grafana riêng từ bản sao**, nên
chưa coi đây là kiểm thử toàn bộ ứng dụng sau thảm họa.

S3 được kiểm tra SHA-256 toàn bộ object trong bản sao local. Lần kiểm thử này
không nạp lại S3 vào server khác. Công cụ `storage_admin.py restore` hiện ghi vào
S3 đang dùng và có thể ghi đè object trùng khóa; không chạy như một lệnh thử phục hồi.

Kết quả nằm trong `restore-check-<mã>.json`, gồm trạng thái, số bảng/dòng và việc
dọn container thử. Bản có `manifest.status=incomplete` hoặc kết quả `failed`
không được coi là bản đã kiểm chứng. Không có chức năng tự phục hồi đè lên database
đang dùng; thao tác đó cần kế hoạch riêng, điểm khôi phục cụ thể và cửa sổ bảo trì.

## Khả năng bảo vệ hiện tại

Kết quả mới nhất ngày 16/10/2026, sau khi nạp Gold 90 ngày:
PostgreSQL `wildfire_pm25` khớp 10 bảng / 12.839 dòng;
`mlflow` khớp 34 bảng / 367 dòng. SQLite Grafana khớp cả 84 bảng và có hai dashboard
`ptdll-history-v1`, `ptdll-evaluation-v1`. Bốn bucket S3 có 311 object khớp checksum.
Các con số là của bản kiểm chứng này, không phải điều kiện cố định cho lần sau.

Bản system: `backups/system-20261016T163926Z-e0c457`.
Bản S3 đi kèm: `backups/s3-20261016T163941Z`.
Kết quả: `restore-check-30c6bd2ceb2b.json` trong thư mục system.

Backup đang nằm trên cùng ổ D với dự án: bảo vệ trước lỗi sửa/xóa logic, nhưng
không bảo vệ nếu hỏng hoặc mất ổ D. Để hoàn thiện, cần lưu bản sao trên thiết bị
hoặc kho lưu trữ khác, quản lý `.env` riêng, kiểm thử S3/Grafana trên hệ thống cô lập
và lập lịch sao lưu. Chưa tạo tác vụ chạy tự động hay chính sách xóa bản cũ.

Tham khảo: [TimescaleDB logical backup/restore](https://www.tigerdata.com/docs/deploy/self-hosted/backup-and-restore/logical-backup),
[Grafana backup, gồm yêu cầu dừng SQLite trước khi sao chép](https://grafana.com/docs/grafana/latest/administration/back-up-grafana/).
