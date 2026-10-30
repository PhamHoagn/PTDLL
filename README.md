# Dự báo điểm nóng cháy theo ô lưới trong 24 giờ

Hướng đề tài từ 30/10/2026: FIRMS → ô lưới–ngày → đặc trưng quá khứ → mô hình
phân loại/xác suất → đánh giá theo thời gian → PostgreSQL/MLflow/Grafana.
Đây là thí điểm hồi cứu về phát hiện điểm nóng, chưa phải cảnh báo cháy rừng
thời gian thực; chưa có lớp phủ rừng để xác nhận mọi điểm nóng là cháy rừng.

Dashboard mới: [Dự báo điểm nóng 24 giờ](http://127.0.0.1:3000/d/ptdll-wildfire-v1).
Thiết kế, cách chạy, kết quả và giới hạn: [Pipeline dự báo cháy](docs/DU_BAO_CHAY_RUNG.md).

```powershell
cd D:\PTDLL
# Khởi động hạ tầng trước bằng CHAY_DU_AN.cmd; lệnh dưới tạo thí nghiệm mới.
.\.venv\Scripts\python.exe wildfire_pipeline.py run --publish
```

Luồng PM2.5 bên dưới được giữ làm kết quả giai đoạn trước. Các lệnh chạy nguồn cũ
không tạo mô hình cháy; pipeline mới dùng `wildfire_pipeline.py`.

## Prerequisites

- Docker Desktop with the WSL2 engine
- WSL integration enabled for `PTDLL-Ubuntu`
- Docker disk image stored on drive D

## Chạy toàn bộ dự án bằng một lệnh

Sau khi cài Docker Desktop và tạo `.venv`:

```powershell
cd D:\PTDLL
.\CHAY_DU_AN.cmd
```

Script tự mở Docker Desktop nếu cần, chạy `docker compose up -d --build`, chờ
PostgreSQL/Grafana/MLflow/S3 sẵn sàng, nạp run Gold mới nhất vào PostgreSQL, xuất
bản dashboard nếu chưa có, kiểm tra môi trường và mở dashboard. Dữ liệu được nạp
lại không nhân bản; các lần chạy sau chỉ mất vài giây.

Tùy chọn: `-SkipBuild`, `-SkipLoad`, `-SkipPublish`, `-ForcePublish`, `-NoBrowser`,
`-WaitSeconds`, `-Stop`. Ví dụ dừng hệ thống (giữ nguyên volume):

```powershell
.\CHAY_DU_AN.cmd -Stop
```

Có thể gọi trực tiếp PowerShell nếu execution policy chặn `.ps1`:

```powershell
powershell -ExecutionPolicy Bypass -File .\CHAY_DU_AN.ps1
```

## Start the core stack

From PowerShell:

```powershell
cd D:\PTDLL
docker compose up -d --build
docker compose ps
```

From Ubuntu:

```bash
cd /mnt/d/PTDLL
docker compose up -d --build
docker compose ps
```

## Optional MongoDB profile

```bash
docker compose --profile full up -d
```

## Local endpoints

- PostgreSQL: `127.0.0.1:55432`
- S3-compatible API: `http://127.0.0.1:9000`
- MLflow: `http://127.0.0.1:5000`
- Grafana: `http://127.0.0.1:3000`
- MongoDB with the full profile: `127.0.0.1:27017`

Secrets are stored only in the untracked `.env` file. Do not commit it.

S3 local sử dụng SeaweedFS 4.48 và volume `ptdll_s3_durable_data`.
Đã kiểm tra giữ dữ liệu sau restart và tạo lại container.
Tên service `minio` được giữ để tương thích cấu hình nội bộ; đây là SeaweedFS,
không phải MinIO. Volume LocalStack cũ vẫn được giữ để có thể khôi phục.

Hướng dẫn Python: [PYTHON_SETUP.md](PYTHON_SETUP.md).
Hướng dẫn chạy dự án trên Windows: [HUONG_DAN_CHAY_DU_AN.md](HUONG_DAN_CHAY_DU_AN.md).
Báo cáo triển khai chi tiết: [BAO_CAO_CHI_TIET_PTDLL_2026_10_16.md](BAO_CAO_CHI_TIET_PTDLL_2026_10_16.md).
Pipeline Bronze–Silver–Gold, dữ liệu lịch sử và serving: [PIPELINE_DU_LIEU.md](docs/PIPELINE_DU_LIEU.md).
Phân tích source, kiến trúc và kế hoạch hoàn thiện ngày 30/10/2026: [KE_HOACH_DU_AN.md](KE_HOACH_DU_AN.md).
Đánh giá mô hình trước 3 giờ và kết quả MLflow: [MODEL_EVALUATION.md](MODEL_EVALUATION.md).
Sao lưu PostgreSQL, MLflow, Grafana và kiểm tra phục hồi: [BACKUP_RESTORE.md](BACKUP_RESTORE.md).

Rà soát ngày 30/10/2026: Gold local 90 ngày có 5.672 dòng, checksum khớp report.
Thí nghiệm ML hiện có vẫn dùng lô 30 ngày; RF được chọn bằng validation chưa vượt
baseline trên test. Chưa có đề bài/rubric gốc để kết luận tỷ lệ đáp ứng môn học.
Các số kiểm chứng vận hành trong báo cáo 16/10 là kết quả lịch sử.

Dashboard dữ liệu: http://127.0.0.1:3000/d/ptdll-history-v1

Dashboard đánh giá hồi cứu: http://127.0.0.1:3000/d/ptdll-evaluation-v1

## Stop services

```bash
docker compose down
```

Do not add `--volumes` unless persistent project data should also be deleted.
