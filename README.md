# Wildfire and PM2.5 Data Platform

Local development environment for integrating NASA FIRMS, OpenAQ, weather,
geospatial, time-series, machine-learning, and dashboard workloads.

## Prerequisites

- Docker Desktop with the WSL2 engine
- WSL integration enabled for `PTDLL-Ubuntu`
- Docker disk image stored on drive D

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
Hướng dẫn thu thập dữ liệu: [INGESTION.md](INGESTION.md).
Hướng dẫn Silver: [SILVER.md](SILVER.md).
Kiểm tra coverage và ghép khí tượng lịch sử: [HISTORICAL_DATA.md](HISTORICAL_DATA.md).
Gold thử nghiệm và định nghĩa đặc trưng: [GOLD.md](GOLD.md).
Nhận xét, kết quả và kế hoạch tiếp theo: [TIEN_DO_VA_KE_HOACH.md](TIEN_DO_VA_KE_HOACH.md).
Mở rộng 30 ngày và serving PostgreSQL: [MONTHLY_HISTORY.md](MONTHLY_HISTORY.md).
Mở rộng lịch sử 90 ngày và giới hạn đánh giá mới: [EXPANDED_HISTORY.md](EXPANDED_HISTORY.md).
Đánh giá mô hình trước 3 giờ và kết quả MLflow: [MODEL_EVALUATION.md](MODEL_EVALUATION.md).
Sao lưu PostgreSQL, MLflow, Grafana và kiểm tra phục hồi: [BACKUP_RESTORE.md](BACKUP_RESTORE.md).

Dashboard dữ liệu: http://127.0.0.1:3000/d/ptdll-history-v1

Dashboard đánh giá hồi cứu: http://127.0.0.1:3000/d/ptdll-evaluation-v1

## Stop services

```bash
docker compose down
```

Do not add `--volumes` unless persistent project data should also be deleted.
