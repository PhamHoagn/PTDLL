# Dự báo nguy cơ phát hiện điểm nóng trên khu vực rừng trong 24 giờ

Hướng đề tài từ 30/10/2026: FIRMS + WorldCover + ERA5 + địa hình → Gold ô rừng–ngày
→ mô hình xác suất → đánh giá theo thời gian/không gian → bản đồ và báo cáo.
Gold rừng hiện là snapshot hồi cứu 2022–2025. Model/inference trên snapshot này
chỉ phục vụ nghiên cứu hồi cứu; chưa đủ vintage/availability để phát cảnh báo
vận hành. Nhãn là điểm nóng vệ tinh trên lớp phủ cây, không phải xác nhận cháy.

Dashboard pilot cũ: [Dự báo điểm nóng 24 giờ](http://127.0.0.1:3000/d/ptdll-wildfire-v1).
Trợ lý hỏi đáp/báo cáo cục bộ: `http://127.0.0.1:8080` (chạy `CHAY_AI_WEB.cmd`).
Thiết kế và giới hạn pipeline: [Pipeline dự báo cháy](docs/DU_BAO_CHAY_RUNG.md).

```powershell
cd D:\PTDLL
# Lệnh này chạy pilot land-only cũ; lệnh dưới tạo thí nghiệm mới.
.\.venv\Scripts\python.exe wildfire_pipeline.py run --publish
```

Gold rừng mới nằm trong `wildfire_risk_gold.py`; model hồi cứu tương ứng là
`wildfire_risk_model.py`. Luồng PM2.5 được giữ lại làm kết quả giai đoạn trước.

## Hỏi đáp và báo cáo trên web

Chạy ứng dụng Python nội bộ từ thư mục repository:

```powershell
cd D:\PTDLL
.\CHAY_AI_WEB.cmd
```

Mở `http://127.0.0.1:8080`. Ứng dụng đọc report/metadata đã hoàn thành và không
có quyền truy vấn SQL, chạy lệnh, hoặc sửa dữ liệu. Không có AI key thì ứng dụng
vẫn tạo báo cáo và trả lời ngoại tuyến từ số liệu đã lưu. Để bật câu trả lời từ
LLM, điền `WILDFIRE_AI_BASE_URL`, `WILDFIRE_AI_MODEL`, `WILDFIRE_AI_API_KEY` vào
`.env`; backend mới đọc key và chỉ gửi câu hỏi cùng tóm tắt run đã chọn. Không đưa
key vào dashboard hoặc mã trình duyệt.

## Thu thập Gold và huấn luyện hồi cứu

Lệnh mặc định chỉ in kế hoạch, không gọi API hay ghi dữ liệu:

```powershell
.\.venv\Scripts\python.exe refresh_wildfire_risk.py
```

Huấn luyện trên một Gold run đã có, không tải dữ liệu:

```powershell
.\.venv\Scripts\python.exe refresh_wildfire_risk.py --execute --gold-run-id risk_2022_2025_20261030T183240Z_762904c1
```

Tạo Gold mới từ các nguồn rồi huấn luyện:

```powershell
.\.venv\Scripts\python.exe refresh_wildfire_risk.py --execute
```

Lệnh tạo Gold mới cần `FIRMS_MAP_KEY` trong `.env`, có thể tải dữ liệu lớn và
chỉ chạy theo ngày cố định 2022–2025 của builder hiện tại. Artifact, run log,
Parquet và GeoJSON được ghi dưới `data/` trong repository trên ổ D. Script dùng
lock, quality gates, run ID bất biến và chỉ được phép huấn luyện mô hình hồi cứu;
nó không tự publish forecast vận hành. Đánh giá dùng chia thời gian, RF/XGBoost,
calibration, Brier/AP/reliability, test 2025 và spatial-block holdout.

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
