# Báo cáo điều phối dự án Big Data Analytics

Ngày rà soát: 31/10/2026 · Repository: `D:\PTDLL` · Phạm vi dữ liệu: `data/` trên ổ D.

## Phạm vi đã thống nhất

Mục tiêu mới trong yêu cầu đính kèm là ước lượng **xác suất có ít nhất một phát hiện hotspot FIRMS trên ô lưới có lớp phủ cây trong 24 giờ tiếp theo**. Đây là nhãn proxy từ vệ tinh, không phải xác nhận cháy, khởi phát cháy mới, hay tỷ lệ diện tích bị cháy. PM2.5 là kết quả lịch sử, không thuộc tiêu chí nghiệm thu chính mới.

Đề bài/rubric chính thức của giảng viên chưa có trong repository. Các FR/NFR và mốc 45–100% trong tệp đính kèm là baseline quản lý do người dùng cung cấp; không phải điểm môn học.

## Source Code Analysis

### Cấu trúc và công nghệ hiện tại

- `wildfire_pipeline.py`: collector, Gold grid-day, RF/calibration, temporal evaluation, publish, inference cho pilot land-only.
- `wildfire_risk_gold.py`: builder Gold rừng 5 km, Tây Nguyên 2022–2025, WorldCover tree cover, ERA5, FIRMS NOAA-20 standard và Copernicus terrain.
- `backfill_history.py`, `collect_month_context.py`, `process_history.py`, `train_evaluate.py`: luồng PM2.5 cũ.
- `compose.yaml`: PostgreSQL/Timescale, SeaweedFS S3-compatible, MLflow, Grafana và Mongo tùy chọn.
- `requirements.txt`: pandas, NumPy, PyArrow, GeoPandas, Rasterio, scikit-learn, XGBoost, MLflow, boto3 và API/database clients. Chưa cần cài package mới cho các hạng mục bổ sung.
- `dashboards/`: dashboard Grafana. Repository chưa có frontend/API hỏi đáp trước lượt bổ sung này.

### Bằng chứng Gold hiện có

Run `risk_2022_2025_20261030T183240Z_762904c1` có `manifest.json`, `quality_report.json` và Parquet Gold theo năm. Quality report ghi:

- 3,243,420 ô-ngày; 2,220 ô đủ điều kiện lớp phủ cây.
- 15,949 hàng dương và 3,227,471 hàng âm weak proxy; tỷ lệ dương xấp xỉ 0.492%; 0 hàng nhãn unknown trong run này.
- FIRMS API coverage, weather/terrain/core-feature completeness: 100%; khóa ô-ngày trùng: 0.
- 46 điểm thời tiết; khoảng cách gần nhất lớn nhất tới ô là 45.65 km.
- `operational_asof_eligible_rows=0`; thời điểm maturity của nhãn chỉ ước lượng +150 ngày, chưa được provider xác nhận.
- `g3_gold_gate=pass`, `candidate_milestone=70`, không có blocker cho **Gold hồi cứu**.

Đây là tiến độ quản lý G3 đã có artifact kiểm tra; nó không chứng minh G4–G6 hoặc forecast vận hành.

### Chức năng thiếu trước khi bổ sung trong lượt này

Gold rừng đã có dữ liệu/feature/label nhưng chưa có model trainer tương ứng. Pilot cũ có model/inference nhưng thiếu forest mask và không đại diện target mới. Chưa có web hỏi đáp/báo cáo; collector và trainer chưa có một orchestration entrypoint; chưa có scheduler cho Gold rừng.

## Requirements Analysis

### FR01–FR14

| Mã | Yêu cầu | Hiện trạng và bằng chứng |
|---|---|---|
| FR01 | Lấy FIRMS theo vùng/thời gian, lưu nguồn/checksum/trạng thái | Đạt một phần: builder Bronze có request fingerprint, checksum và coverage manifest; run G3 ghi coverage 100%. |
| FR02 | Xác định lớp rừng có nguồn/phiên bản | Đạt một phần: ESA WorldCover 2021 class 10 và forest fraction; đây là tree-cover proxy tĩnh, không phải kiểm kê rừng hiện thời. |
| FR03 | Khí tượng theo ô và phân biệt forecast/reanalysis | Đạt hồi cứu: ERA5 trên 46 điểm; chưa có forecast vintage hoặc timestamp khả dụng tại issue time. |
| FR04 | Địa hình hoặc giải thích loại bỏ | Đạt trong Gold: cao độ/độ dốc, quality report coverage 100%. |
| FR05 | Chuẩn hóa/QC tọa độ, UTC, đơn vị, trùng, thiếu | Đạt cho snapshot đã ghi: 0 duplicate, 0 unknown label, đủ coverage theo report; cần duy trì gate khi refresh. |
| FR06 | Lưới cố định, forest fraction, coverage | Đạt cho G3: lưới EPSG:6933 5 km, 2,220 ô đủ điều kiện, Parquet Gold 3.24M ô-ngày. |
| FR07 | Nhãn 24h, không leakage, thiếu nguồn không thành âm | Đạt về định nghĩa: target là `[issue_time, issue_time+24h)`; thiếu coverage giữ unknown, no-hit là weak proxy. Availability feature vẫn retrospective-only. |
| FR08 | Baseline + classifier trên Gold rừng | Đã có code mới trong `wildfire_risk_model.py`; cần nghiệm thu bằng run report thực nghiệm bên dưới. |
| FR09 | Temporal evaluation, reliability/Brier/detection metrics | Đã có code mới: baseline prevalence, RF/XGBoost, sigmoid calibration, validation threshold, Brier/AP/precision/recall/reliability; nghiệm thu phụ thuộc run hoàn tất. |
| FR10 | Model khóa và dự đoán ngoài tập train không dùng target label | Trainer dự đoán held-out 2025 chỉ từ feature columns, xuất Parquet; giữ rõ đây là retrospective test inference. Chưa có inference operational 2026. |
| FR11 | Bản đồ 0–100%, thời gian/model/trạng thái | Model trainer xuất GeoJSON ngày test gần nhất; hiện chưa nối model Gold mới vào Grafana. |
| FR12 | Khu vực chú ý, threshold từ validation | Trainer chọn threshold max-F1 trên validation; tier chỉ để demo, không phải ngưỡng cảnh báo nghiệp vụ. |
| FR13 | Lịch, lock, retry, freshness | `refresh_wildfire_risk.py` có lock, stage-state, quality gates và có thể tái dùng nguồn run; chưa đăng ký lịch chạy và chưa có retry tự động từng request ở orchestration. |
| FR14 | Xuất Parquet/GeoJSON | Đạt về đầu ra trainer: Parquet held-out test và GeoJSON cho ngày mới nhất trong test. |

### NFR01–NFR08

| Mã | Yêu cầu | Hiện trạng |
|---|---|---|
| NFR01 | Reproducibility/lineage | Gold ghi snapshot/version/hash; trainer ghi checksum đầu vào, code, package versions, config, model hash và report. |
| NFR02 | Không leakage theo thời gian/availability | Split theo thời gian và feature không lấy nhãn; hiện vẫn hồi cứu vì vintage nguồn chưa lưu. |
| NFR03 | Idempotent/restart không publish dở | Run ID mới, lock và state manifest; stage thất bại không được web liệt kê vì thiếu report complete. Resume nguồn dùng `--reuse-source-run-id`. |
| NFR04 | Giải thích đúng phần trăm | UI/report nêu rõ xác suất là FIRMS detection proxy, threshold khác xác suất, không phải diện tích cháy. |
| NFR05 | Benchmark runtime/throughput/RAM | Trainer ghi duration; lượt này chưa có benchmark đầy đủ hoặc đo peak RAM/throughput trên nhiều cấu hình. |
| NFR06 | Phân biệt lỗi API/empty/missing/valid | Gold quality report có label/source statuses; refresh ghi stage status và dừng khi gate lỗi. Cần kiểm thử thêm lỗi mạng/thất bại giữa batch. |
| NFR07 | Backup/restore | Stack PM2.5 có tài liệu backup; chưa xác nhận `data/wildfire_risk`/model artifacts được sao lưu và restore. |
| NFR08 | Đáp ứng môn Big Data theo rubric | Chưa có rubric chính thức. Chưa có phép đo chứng minh cần Spark; Spark không được thêm mặc định. |

## Project Proposal

| Phương án | Lợi ích | Hạn chế/rủi ro | Đánh giá |
|---|---|---|---|
| **A. Hoàn thiện forest-cell 24h** | Khớp mục tiêu mới; dùng Gold rừng, weather, terrain, label và bản đồ hiện có | Maturity/vintage chưa đạt vận hành; cần train/evaluate, inference serving và benchmark | **Chọn**; đây là đề tài mục tiêu. |
| B. Mở rộng pilot land-only cũ | Nhanh, có RF, MLflow, Grafana và kiểm thử sẵn | Thiếu mask rừng, không đo target Gold mới; dễ báo cáo sai phạm vi | Giữ làm baseline lịch sử, không dùng nghiệm thu chính. |
| C. Tiếp tục PM2.5 | Có pipeline Bronze/Silver/Gold và phần đánh giá cũ | Không khớp yêu cầu đính kèm mới; trộn sẽ làm lệch nhãn và rubric | Đóng băng như kết quả giai đoạn trước. |

## System Architecture

```mermaid
flowchart LR
  FIRMS[NASA FIRMS] --> B[Bronze immutable files + SHA256]
  WC[ESA WorldCover] --> B
  WX[ERA5 / future forecast vintages] --> B
  DEM[Copernicus terrain] --> B
  B --> S[Silver normalized + source coverage/QC]
  S --> G[Gold 5km forest cell x UTC day]
  G --> T[Temporal training/calibration/validation/test]
  T --> M[RF/XGBoost + calibration + MLflow artifacts]
  M --> I[Held-out prediction Parquet + GeoJSON]
  I --> D[Grafana serving/dashboard]
  G --> A[Local AI Q&A/report API]
  M --> A
  A --> U[Browser at 127.0.0.1:8080]
```

AI service đọc report Gold/model đã hoàn thành ở chế độ read-only. Model provider là tùy chọn; key chỉ ở backend `.env`. Không có SQL agent, shell tool, arbitrary file access, hoặc lệnh train từ prompt.

## Big Data Pipeline Design

1. **Collect:** FIRMS, WorldCover, weather và terrain; ghi source/request/version/hash và thời gian ingest.
2. **Bronze:** giữ response gốc bất biến; batch partial/failed không đi vào tập âm.
3. **Silver:** chuẩn hóa CRS/UTC/đơn vị, deduplicate, kiểm tra availability và source coverage.
4. **Gold:** khóa `grid_id + issue_time_utc`, 5 km, forest fraction ≥20%; target là detection trong 24h kế tiếp. Nguồn thiếu là unknown; complete no-hit là weak proxy.
5. **Train:** chỉ run Gold đã hoàn tất và qua QC; 2022–23 train, 2024 H1 calibration, 2024 H2 validation, 2025 test. Feature không gồm nhãn hoặc metadata target.
6. **Evaluate:** chọn bằng validation Brier; threshold demo bằng validation F1; test 2025 không tham gia chọn. Thêm spatial-block holdout theo block 25 km.
7. **Serve:** xuất test Parquet/GeoJSON, report có model/date/status. Không publish live forecast khi as-of gate fail.
8. **Assist:** web đọc tóm tắt định lượng đã allowlist; câu hỏi không thể kích hoạt SQL, shell, file read hay pipeline run.

`refresh_wildfire_risk.py` chạy on-demand, mặc định dry-run; `--execute` mới gọi builder/API hoặc huấn luyện. Với `--gold-run-id`, chạy huấn luyện local không gọi mạng. Output được ghi dưới `D:\PTDLL\data`; `.env` hiện có key FIRMS nhưng chương trình không in giá trị. Lệnh không được đăng ký scheduler tự động.

## Technology Stack

| Thành phần | Lựa chọn | Lý do |
|---|---|---|
| Batch/ETL | Python, pandas, GeoPandas, Rasterio, PyArrow/Parquet | Đã có trong repository, phù hợp workflow batch địa lý. |
| Storage | Bronze/Silver/Gold trên D; SeaweedFS S3-compatible cho stack hiện hữu | Run immutability, checksum và Parquet; giữ dữ liệu trên ổ D. |
| Model | scikit-learn Random Forest; XGBoost; sigmoid calibration | Hai classifier phù hợp baseline hiện hữu và yêu cầu so sánh; dependencies đã có. |
| Tracking/serving | MLflow/PostgreSQL/Grafana (khi nạp/publish model Gold) | Hạ tầng hiện hữu; inference Gold mới chưa nối Grafana. |
| AI web | Python stdlib HTTP server + HTML/JS; OpenAI-compatible provider tùy chọn | Không thêm package; bind loopback; backend giữ key. |
| Distributed compute | Chưa thêm Spark/Kafka | Rubric chưa có và snapshot hiện tại chưa có benchmark chứng minh cần thêm hạ tầng. |

## Algorithm Selection

- **Target:** `label_detection_any` 0/1 trong `[issue_time_utc, issue_time_utc + 24h)`. No-hit là weak proxy; không xác nhận không cháy.
- **Feature candidates:** thời tiết 24h/7d trước origin, count FIRMS prior 1d/7d, neighborhood count 7d, seasonal sin/cos, forest fraction, elevation, slope, center coordinates. Loại metadata target và optional FRP rất thiếu khỏi core model.
- **Splits:** train 2022–2023; calibration 01–06/2024; validation 07–12/2024; test cả năm 2025; toàn bộ ô cùng issue date nằm cùng split.
- **Candidates:** global prevalence baseline, Random Forest và XGBoost. RF/XGBoost dùng class weighting khi fit; sigmoid calibration được fit riêng trên block có prevalence tự nhiên.
- **Selection/metrics:** chọn model theo Brier validation; báo log loss, AP/PR, precision/recall/F1 ở threshold chọn trên validation, ROC-AUC phụ, confusion matrix, reliability bins/slope/intercept. Không dùng accuracy riêng lẻ.
- **Generalization:** 20% spatial blocks giữ lại cho fit phụ; block kích thước khoảng 25 km. Kết quả chính vẫn là test theo thời gian.
- **Caveat:** calibration/test hồi cứu không chứng minh availability online. Threshold max-F1 là lựa chọn demo, chưa được gắn với alert budget hoặc chi phí cảnh báo sai.

### Thực nghiệm G4 đã chạy trên Gold thật

Run đầy đủ: `forest_model_20261031T014129Z_071ec4e7`, từ Gold `risk_2022_2025_20261030T183240Z_762904c1`. 4 split lần lượt có 1,620,600 train; 404,040 calibration; 408,480 validation; 810,300 test rows. Runtime khoảng 405 giây trên 4 workers.

| Phương án | Validation Brier ↓ | Test Brier ↓ | Test AP ↑ |
|---|---:|---:|---:|
| Global prevalence | 0.00067644 | 0.00379344 | 0.00380723 (test prevalence) |
| Random Forest | 0.00065720 | 0.00368681 | 0.052485 |
| XGBoost (được chọn trên validation) | **0.00065570** | **0.00363552** | **0.076453** |

XGBoost giảm Brier khoảng 4.2% so với baseline prevalence trên test và xếp hạng dương tốt hơn khoảng 20 lần AP baseline. Ở threshold minh họa 0.02517, precision là 4.70% và recall 52.09%; false alarm còn cao, nên không biến threshold này thành cảnh báo nghiệp vụ. Test prevalence là 0.381%.

Spatial holdout 20% block (177,755 test rows): Brier 0.00300617 so với baseline 0.00304821; AP 0.03279 so với baseline prevalence 0.00305. Đây là cải thiện nhỏ về Brier trên block giữ lại và còn cần uncertainty interval/seasonal analysis; không kết luận tổng quát hóa vận hành.

Artifact `model.joblib` đã reload; 32 test probability được tái tạo độc lập từ feature columns với sai số tuyệt đối lớn nhất 7.2e-12. `reliability_test.png`, held-out Parquet, GeoJSON 2,220 ô, `evaluation.json`, `reproducibility_check.json` và checksums đều nằm trong run. Lần chạy đầu phát hiện lỗi module path khi reload calibration class; run đó được giữ lại nhưng không hiện trong trợ lý vì thiếu cờ artifact verification. Đã tách calibrator thành `wildfire_risk_calibration.py` và chạy lại thành công.

Orchestration smoke run: `refresh_20261031T014835Z_b11d3579` dùng Gold local (không fetch), có đủ ba stage `use_existing_gold`, `quality_gate`, `train_and_evaluate` complete và đã nhả lock. Model smoke run này chỉ fit XGBoost; run đầy đủ so sánh RF/XGB ở trên mới là kết quả G4.

## Technical Review

- Các nhóm Source, Requirements, Data Science, Architecture và Reviewer cùng khuyến nghị tách pilot land-only khỏi forest Gold và không gọi kết quả hiện tại là operational forecast.
- Gold report có run thật đạt 70% G3; source-code audit ban đầu chưa kiểm tra artifact runtime, sau đó manager mở trực tiếp report của run và xác nhận số liệu/quality gates.
- Không có mâu thuẫn cần lựa chọn Spark: rubric chính thức thiếu; workload 3.24M ô-ngày cần benchmark trước khi kết luận.
- Unknown label đúng nghĩa phải tiếp tục là unknown. Trainer hiện fail closed nếu Gold có unknown; snapshot hiện tại có 0 unknown.
- AI service mặc định offline do không có provider key trong `.env`. Nếu cấu hình hosted model, câu hỏi và tóm tắt run được gửi ra provider; UI nêu việc này.
- Fetch/train tự động hiện tạo run hồi cứu cố định 2022–2025. Để forecast hiện tại cần forecast-weather vintages và source availability/fire-history `available_at <= issue_time`; dữ liệu hiện tại không đạt.
- Kiểm tra HTTP loopback chưa hoàn tất: sandbox chặn kết nối socket giữa tiến trình; Computer Use browser QA helper cũng không khởi tạo được do lỗi tạo kernel assets. Các helper/run inventory chạy trực tiếp đã được kiểm tra. Không có lượt gọi provider hoặc download dữ liệu trong lượt này.

## Implementation Roadmap

| Giai đoạn | Sản phẩm/exit criteria | Trạng thái hiện tại |
|---|---|---|
| G1 — Scope/traceability (52%) | SRS ↔ FR/NFR crosswalk, rubric và target rõ | Target mới đã rõ; chưa có rubric gốc và crosswalk hoàn chỉnh. |
| G2 — Data (62%) | Dataset/metadata/license/coverage có bằng chứng | Run Gold có manifest, source coverage, WorldCover, weather, terrain; còn hạn chế vintage/license-as-of. |
| G3 — Gold (70%) | Schema/lineage/QC gates pass | Run `risk_2022_2025_20261030T183240Z_762904c1` ghi gate pass. |
| G4 — Model (82%) | Model/metrics/calibration/spatial eval tái lập | Thực nghiệm hồi cứu đã chạy; model reload tái lập; cần review metrics và giới hạn false alarm. |
| G5 — Serving (90%) | Inference mới có bản đồ/state/freshness, scheduler | Có Parquet/GeoJSON, web offline assistant và link dashboard source; Grafana chưa nối forest model, chưa scheduler/freshness vận hành. |
| G6 — Acceptance (100%) | Tests, benchmark, restore, docs/slides/demo | 64 tests đạt; còn benchmark RAM/throughput, restore data mới, browser QA, hồ sơ cuối và rubric. |

## Final Project Plan

1. Dùng Gold run đã khóa làm tập nghiên cứu; không sửa hoặc trộn các run cũ.
2. Dùng run model `forest_model_20261031T014129Z_071ec4e7` làm kết quả G4; ghi rõ cải thiện Brier nhỏ, AP tăng, precision thấp và không tune trên test 2025.
3. Chỉ sau khi model được chấp nhận mới nối bảng serving/Grafana Gold; giữ nhãn “hồi cứu” và tách khỏi dashboard pilot.
4. Bổ sung forecast-vintage weather, archived source `available_at`, label observability/cloud coverage, và maturity đã xác minh trước khi bật operational mode.
5. Thực hiện benchmark runtime/throughput/peak RAM; benchmark distributed chỉ khi rubric yêu cầu hoặc phép đo chỉ ra bottleneck.
6. Thêm backup/restore riêng cho `data/wildfire_risk` và model artifacts; kiểm thử UI trong browser; hoàn thiện demo/report/slides/crosswalk theo rubric chính thức.
7. Bật hosted AI bằng provider/model/key do nhóm cung cấp; hiện trợ lý chạy offline và không có AI key trong `.env`.
8. Đăng ký lịch chạy chỉ sau khi chốt tần suất, máy chạy, retention và cảnh báo lỗi. Hiện chỉ cung cấp CLI có lock, không âm thầm tạo scheduled task.

Không thể tuyên bố 100% hoặc forecast cháy rừng vận hành cho đến khi các exit criteria G4–G6 và source-as-of gate thực sự đạt. Các số trong report là bằng chứng dữ liệu, không phải điểm môn học.
