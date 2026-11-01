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
Phiên bản hiện tại của `system_backup.py` bổ sung bản sao chọn lọc cho
`data/wildfire_risk`, `data/wildfire_risk_models` và `data/wildfire_refresh`; các
thư mục local khác vẫn không nằm trong bản backup. Nếu chuyển máy, cần dựng lại `.venv`, tải đúng image và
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
mục backup để kiểm tra lại. Ngày 01/11/2026 đã khởi động thành công Grafana riêng
từ bản sao của `grafana-data` và `grafana-config`, dùng image `grafana/grafana:12.2.0`
đúng ID ghi trong manifest. Container chạy với `--network none`, không publish cổng;
chỉ gắn các bản sao tạm trên ổ D. `GET /api/health` chạy bên trong container trả
`database=ok`, phiên bản `12.2.0`. Container và thư mục thử đã được dọn, backup nguồn
và container production không bị gắn hoặc sửa.

Phép thử xác nhận ứng dụng khởi động và mở được SQLite đã phục hồi; chưa kiểm tra
datasource kết nối PostgreSQL hay render dashboard. Log có cảnh báo quyền file SQLite
rộng hơn kỳ vọng do bind mount Windows, thiếu một số thư mục provisioning tùy chọn,
và các yêu cầu kiểm tra cập nhật/plugin bị chặn bởi `network none`. Không có kết nối
ra ngoài thành công.

S3 đã được phục hồi thử vào một container SeaweedFS mới từ backup `s3-20261031T104355Z`.
Server và client dùng Docker network `--internal`, không publish cổng và không có đường
ra Internet. Client tạo bốn bucket, nạp 369 object, rồi đọc lại từng object và so SHA-256,
Content-Type, metadata cùng inventory. Tổng 90.263.080 byte đọc lại khớp. Server,
network và thư mục dữ liệu thử trên ổ D đã được dọn; S3 production không được truy cập.

`storage_admin.py restore` vẫn cố định endpoint trong `.env` và có thể ghi đè object
trùng khóa; không dùng lệnh đó để diễn tập. Phép thử trên dùng endpoint nội bộ riêng,
không thay đổi hành vi của lệnh restore production.

Đối với ba thư mục wildfire local đã chọn, lần snapshot mới ghi checksum từng file.
Restore drill kiểm tra inventory, chép bản sao vào thư mục tạm bên trong thư mục
backup, đối chiếu SHA-256 rồi tự dọn bản thử. Phép thử này không ghi đè `data/` đang
dùng và không chứng minh model có thể phục vụ forecast operational sau khi khôi phục.
Các system snapshot tạo trước thay đổi này không có phần local wildfire.

Kết quả nằm trong `restore-check-<mã>.json`, gồm trạng thái, số bảng/dòng và việc
dọn container thử. Bản có `manifest.status=incomplete` hoặc kết quả `failed`
không được coi là bản đã kiểm chứng. Không có chức năng tự phục hồi đè lên database
đang dùng; thao tác đó cần kế hoạch riêng, điểm khôi phục cụ thể và cửa sổ bảo trì.

## Kết quả kiểm chứng mới nhất

Ngày 31/10/2026 đã tạo system snapshot mới và chạy `snapshot-and-verify` thành công:

- System: `backups/system-20261031T104329Z-a286e0`, manifest `complete`.
- S3 companion: `backups/s3-20261031T104355Z`.
- Restore check: `restore-check-3d792e644bb3.json`, trạng thái `passed`.
- PostgreSQL `wildfire_pm25`: 12 bảng / 58.923 dòng; `mlflow`: 34 bảng / 625 dòng. Nội dung các bảng, sequence, extensions và hypertable được đối chiếu thành công trong container PostgreSQL tạm.
- Grafana SQLite: `integrity_check=ok`, 84 bảng khớp đầy đủ; ba dashboard UID được nhận diện: `ptdll-evaluation-v1`, `ptdll-history-v1`, `ptdll-wildfire-v1`.
- Grafana app restore ngày 01/11: image `grafana/grafana:12.2.0` đúng image ID trong manifest; container cô lập `network none`, không mở cổng; `/api/health` nội bộ trả `database=ok`, `version=12.2.0`; container và bản sao thử đã được dọn.
- S3 restore drill: 4 bucket / 369 object / 90.263.080 byte đã nạp vào SeaweedFS cô lập, đọc lại và đối chiếu SHA-256, metadata, Content-Type và inventory; không truy cập S3 production.
- Kết quả đã khử thông tin nhạy cảm: [RESTORE_DRILL_EVIDENCE_20261101.json](docs/RESTORE_DRILL_EVIDENCE_20261101.json), gồm image IDs, source manifest hashes, health response, số byte/hash đã đọc lại, ranh giới cô lập và caveat.
- Wildfire local artifacts: 3 root / 895 file / 891.294.082 byte; kiểm tra SHA-256 đạt, không sửa artifacts production, bản sao tạm đã được dọn.
- Container restore tạm đã được gỡ. Sau drill, Compose vẫn chạy đủ bốn service; PostgreSQL healthy và Grafana đã khởi động lại.

Đây là kiểm tra phục hồi PostgreSQL trong môi trường cô lập, so sánh nội dung SQLite toàn bảng, khởi động Grafana riêng, và phục hồi S3 sang SeaweedFS cô lập. Snapshot theo từng database không phải snapshot nguyên tử đồng thời giữa các dịch vụ. Bản backup hiện vẫn trên cùng ổ D với dự án nên không bảo vệ nếu ổ D hỏng hoặc thất lạc. `.env` không nằm trong bản sao và cần được lưu riêng an toàn. Còn cần lưu offsite/trên thiết bị khác, lập lịch backup, cùng chính sách retention/xóa bản cũ.

Tham khảo: [TimescaleDB logical backup/restore](https://www.tigerdata.com/docs/deploy/self-hosted/backup-and-restore/logical-backup),
[Grafana backup, gồm yêu cầu dừng SQLite trước khi sao chép](https://grafana.com/docs/grafana/latest/administration/back-up-grafana/).
