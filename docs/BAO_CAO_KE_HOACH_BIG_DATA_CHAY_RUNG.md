# Báo cáo điều phối dự án Big Data Analytics: nguy cơ điểm nóng cháy rừng

**Ngày:** 31-10-2026  
**Mốc đích:** G3 / 70% theo baseline tiến độ do người dùng cung cấp.  
**Dữ liệu mới:** lưu tại `D:\PTDLL\data\wildfire_risk\`; các run trước được giữ lại.

## Tóm tắt điều hành

> Bài toán là ước lượng xác suất phát hiện điểm nóng FIRMS trên ô lưới có cây che phủ trong 24 giờ kế tiếp. Đây chưa phải xác suất cháy rừng đã xác nhận hoặc cảnh báo vận hành.

Baseline đính kèm quy định G1=52%, G2=62%, G3=70%, G4=82%, G5=90%, G6=100%. Mốc 70% là tiến độ quản lý dự án, không phải điểm môn. Chưa tìm thấy đề bài/rubric chính thức của giảng viên trong repository, nên chưa thể kết luận mức đáp ứng chấm điểm hoặc Spark có bắt buộc hay không.

**G3 đã đạt trên run `risk_2022_2025_20261030T183240Z_762904c1`:** gate pass, không blocker. Có 2.370 ô ứng viên, 2.220 ô forest-eligible, 3.243.420 cell-days trong mỗi lớp feature/label, 15.949 positive labels, 0 unknown labels, 0 duplicate keys. Coverage FIRMS/history/weather/terrain là 100%; raster forest coverage 99,96%; required fire-history feature completeness là 100%. FRP có giá trị cho toàn bộ 89.067 cửa sổ có cháy trước đó; `max_frp_7d` null ở các ô-ngày còn lại vì không có prior detection, đúng semantics tùy chọn. Manifest terrain khớp source manifest; 314 tham chiếu nguồn và 20 output hash đều đã kiểm tra, không có mismatch. Operational as-of gate vẫn fail vì các source mang tính hồi cứu; độ chín nhãn 100% là ước tính +150 ngày, không được provider xác minh.

## Source Code Analysis

| Thành phần | Hiện trạng | Bằng chứng |
|---|---|---|
| PM2.5 pipeline cũ | Bronze/Silver/Gold, model và monitoring | `ingest.py`, `silver.py`, `build_gold.py`, `train_evaluate.py`, `monitor_system.py` |
| Hotspot pilot cũ | FIRMS NOAA-20/21 NRT, lưới địa lý 0,5°, prior/RF, retrospective evaluation, publish/inference | `wildfire_pipeline.py:36–45,137–208,263–319,366–445` |
| Forest-risk Gold builder | 2022–2025, Tây Nguyên, 5 km EPSG:6933, WorldCover class 10, ERA5, DEM, FIRMS, Gold/manifest/gates | `wildfire_risk_gold.py:37–56,266–305,355–399,444–746,765–852,1035–1477` |
| Hạ tầng | PostgreSQL/TimescaleDB, SeaweedFS S3-compatible, MLflow, Grafana, MongoDB tùy chọn | `compose.yaml:3–102` |
| Dependencies | pandas, GeoPandas, Shapely, pyproj, Rasterio, PyArrow, scikit-learn, XGBoost, MLflow, boto3 | `requirements.txt` |

Pilot cũ đã có 240 ô và 19.920 ô-ngày theo báo cáo `docs/DU_BAO_CHAY_RUNG.md:134–146`, nhưng không có forest mask và không phải Gold Tây Nguyên mới (`wildfire_pipeline.py:315,482`). Builder mới đã có code xây Gold và các quality gate; chưa huấn luyện model trên Gold rừng, chưa tạo inference/dashboard cho Gold mới, chưa có scheduler/lock vận hành và chưa đo RAM/throughput. Không thấy Spark hoặc Sedona trong dependencies.

## Requirements Analysis

### Nguồn yêu cầu và thẩm quyền

- `pasted-text-1.txt` là baseline yêu cầu/tiến độ do người dùng cung cấp.
- Ba tài liệu `SRS/SRS_01...docx`, `SRS/SRS_02...docx`, `SRS/SRS_03...docx` là đặc tả do nhóm đề xuất. Các chi tiết Tây Nguyên, 5 km, EPSG:6933, ngưỡng cây che phủ 20% và kỳ 2022–2025 là quyết định thiết kế, không phải yêu cầu giảng viên đã xác nhận.
- Chưa tìm thấy rubric môn chính thức (`README.md:100–103`, `KE_HOACH_DU_AN.md:13–19`). Mã FR/NFR trong baseline không hoàn toàn trùng mã FR/NFR của SRS; cần crosswalk trước khi chấm nghiệm thu.

### Crosswalk chức năng baseline

| ID | Nội dung | Trạng thái trong sản phẩm |
|---|---|---|
| FR01 | FIRMS theo vùng/thời gian | Có collector, coverage và manifest; cần gate run cuối để xác nhận dữ liệu thật |
| FR02 | Lớp rừng có phiên bản | Có WorldCover 2021 class 10 và forest fraction; tree-cover proxy tĩnh |
| FR03 | Thời tiết theo grid, phân biệt hồi cứu/dự báo | Có ERA5 daily; đánh dấu hồi cứu, chưa có forecast vintages vận hành |
| FR04 | Địa hình | GLO-90 elevation/slope trong builder; cần gate run cuối |
| FR05 | Chuẩn hóa và DQ | Có UTC/CRS, fingerprint/checksum, coverage status, quality manifest; nghiệm thu khi run pass |
| FR06 | Gold ô lưới-ngày trên vùng rừng | Có builder 5 km, forest fraction, feature/label Parquet; cần row/schema evidence của run cuối |
| FR07 | Nhãn 24h, tránh leakage, unknown không thành âm | `[t,t+24h)`; incomplete FIRMS thành null; no-hit vẫn là weak proxy |
| FR08 | Baseline và mô hình phân loại | Pilot cũ có prior/RF; Gold rừng mới chưa được train |
| FR09 | Đánh giá và calibration | Pilot cũ có metric/calibration; chưa có cho Gold rừng mới |
| FR10 | Inference ngoài tập, không cần nhãn mục tiêu | Có trong pilot cũ; chưa có forest-model scorer |
| FR11 | Bản đồ xác suất, thời hạn, model, trạng thái | Có dashboard pilot hồi cứu; chưa nối inference Gold mới |
| FR12 | Khu vực chú ý và ngưỡng diễn giải | Pilot có top areas/threshold validation; chưa có risk tiers cho model rừng |
| FR13 | Lịch, retry, lock, freshness | Có CLI/retry hữu hạn; scheduler/lock/freshness cho Gold chưa hoàn chỉnh |
| FR14 | Xuất kết quả | Gold xuất Parquet; pilot xuất Parquet/GeoJSON; chưa có forest predictions |

### Crosswalk phi chức năng baseline

| ID | Nội dung | Trạng thái |
|---|---|---|
| NFR01 | Tái lập, lineage | Một phần: manifest, version, snapshot/schema hash, checksum; cần audit run |
| NFR02 | Không dùng tương lai | Một phần: feature lấy ngày trước, nhưng lịch sử `available_at` không đầy đủ nên strict as-of chưa đạt |
| NFR03 | Rerun an toàn/không trùng/publish | Một phần: run UUID/cache checksum; lock đồng thời và phục hồi Gold chưa nghiệm thu |
| NFR04 | Giải thích score/threshold/area | Một phần: hotspot và weak-proxy caveats; risk tiers model rừng chưa có |
| NFR05 | Thời gian/throughput/RAM | Chưa benchmark workload Gold mới |
| NFR06 | Phân biệt lỗi, rỗng, thiếu nguồn | Có coverage/status/unknown; thiếu cloud-free observability |
| NFR07 | Backup/restore | Có cho hạ tầng cũ; Gold local trên D chưa vào chính sách backup |
| NFR08 | Big Data/course compliance | Chưa thể kết luận nếu chưa có rubric; Spark chưa triển khai/benchmark |

## Project Proposal

| Ý tưởng | Tái sử dụng và giá trị | Rủi ro/công sức | Kết luận |
|---|---|---|---|
| **A. Xác suất phát hiện hotspot trên ô có cây che phủ trong 24h** | Tái sử dụng FIRMS pilot và hạ tầng; Gold builder mới phù hợp SRS | Hotspot không đồng nghĩa cháy rừng đã xác nhận; `available_at` lịch sử thiếu | **Chọn làm sản phẩm chính**, trước hết là hồi cứu |
| B. Liên hệ cháy rừng và PM2.5 tại trạm | Nối được hai nhánh PM2.5 và FIRMS | Cần chứng minh nguồn khói/vận chuyển, nhiều confounders | Nhánh phân tích mở rộng sau G3/G4 |
| C. Dự báo PM2.5 ngắn hạn tại trạm | Tái sử dụng PM2.5 regression, evaluation và dashboard nhiều nhất | Xa mục tiêu cháy rừng/SRS mới | Không chọn làm sản phẩm chính |

## System Architecture

```mermaid
flowchart LR
    F[NASA FIRMS VIIRS NOAA-20 SP] --> B[Bronze: raw batches, params, status, SHA-256]
    W[ESA WorldCover 2021] --> B
    M[ERA5 daily reanalysis] --> B
    D[Copernicus DEM GLO-90] --> B
    A[GADM 4.1 ADM1] --> B
    B --> S[Silver: UTC/CRS/units, dedup, validation]
    S --> G[5 km EPSG:6933 grid, forest and terrain]
    G --> Q[Gold: cell-day features, 24h label, coverage, lineage]
    Q --> E[G4: temporal/spatial evaluation and calibration]
    E --> I[G5: versioned inference with freshness gates]
    I --> O[Parquet/GeoJSON]
    O --> P[PostgreSQL and S3-compatible storage]
    E --> L[MLflow]
    P --> V[Grafana map and data status]
```

## Big Data Pipeline Design

1. Đóng băng boundary 5 tỉnh và lưu version/hash/license.
2. Bronze: FIRMS tối đa 5 ngày mỗi batch; WorldCover raster; weather; DEM COG; URL/params, SHA-256, retrieval time, trạng thái.
3. Silver: chuẩn hóa UTC/CRS/đơn vị, confidence/FRP, schema, tọa độ, vùng, trùng và source completeness.
4. Grid tĩnh: ô 5 km EPSG:6933, origin cố định `(0,0)`; forest fraction; GLO-90 elevation/slope.
5. Gold: một row mỗi ô-ngày; label là có NOAA-20 SP tree-cover detection trong `[issue, issue+24h)`; fire history, ERA5 lagged features, terrain/forest, season, lineage.
6. Missing FIRMS coverage thành unknown/null; API-complete no-hit thành weak negative. Không có mẫu số cloud-free observation.
7. Gate: expected rows, duplicate keys, FIRMS/history/weather coverage, terrain/forest values, label maturity estimate, FRP, lineage/schema và hashes.
8. G4/G5: train/evaluate, khóa model và threshold; chỉ sau đó publish inference mới tới DB/object store/Grafana.

Với 2.370 ô lưới × 1.461 ngày, quy mô tối đa theo cấu hình khoảng **3,46 triệu cell-days** trước khi lọc forest-eligible. Đây là phép nhân cấu hình, không phải số liệu benchmark. Dùng pandas/GeoPandas/Rasterio trước; benchmark workload thật rồi mới quyết định Spark.

## Technology Stack

| Tầng | Công nghệ | Lý do |
|---|---|---|
| Ingest/API | Python requests, raw batches và sidecar | Khớp collector hiện tại; fingerprint/checksum hỗ trợ audit |
| Geospatial | GeoPandas, Shapely, pyproj | Boundary, grid, reprojection, distance |
| Raster | Rasterio | WorldCover fraction và GLO-90 COG sampling |
| Columnar | pandas, PyArrow/Parquet | Đã có trong repository, dễ tái lập |
| Modeling | scikit-learn; XGBoost đối chứng | Dependencies đã có, hợp dữ liệu bảng |
| Artifacts | JSON manifests/SHA-256; MLflow ở G4 | Versioning và provenance; model registry chưa nối Gold mới |
| Storage/Visualization | PostgreSQL/TimescaleDB, SeaweedFS S3-compatible, Grafana | Tái sử dụng hạ tầng compose hiện tại |
| Distributed | Chưa chọn Spark mặc định | Chỉ khi rubric yêu cầu hoặc benchmark chứng minh cần |

Open-Meteo Elevation từng trả HTTP 429 do quota; thay vì bỏ terrain, pipeline dùng public GLO-90 COG trên AWS, xác minh SHA-256 và lấy mẫu cục bộ trên D. Tile key `_30_` biểu thị 30 cung giây (GLO-90); raster được kiểm tra 1200×1200/độ, 3 cung giây, EPSG:4326.

## Algorithm Selection

Gold mới chưa có model. G4 nên so sánh: (1) baseline prevalence trên train; (2) Logistic Regression; (3) Random Forest; (4) XGBoost trong cùng ngân sách tuning. Chia train/calibration/validation/test theo thời gian; bổ sung spatial-block hoặc giữ vùng để đánh giá tổng quát. Báo Brier, Average Precision, precision/recall tại threshold đã chọn trên validation, confusion matrix và reliability/calibration; không dùng accuracy riêng lẻ và không chọn bằng test. Ablation lần lượt fire history, weather, terrain/forest. Pilot cũ không được coi là kết quả của Gold rừng mới.

## Technical Review

- Source analyst: pilot cũ dùng NRT/lưới land-only; builder mới chưa có model/serving.
- Requirements analyst: rubric môn chính thức chưa có; baseline tiến độ là tài liệu quản lý.
- Data scientist: confidence VIIRS là categorical; không có cutoff phổ quát; không gán `available_at=event_time`.
- Architect: tái sử dụng Python/geospatial stack, Spark chỉ sau yêu cầu hoặc benchmark.
- Quyết định khác đề xuất của Architect: Architect đề nghị WorldCover 2020 để lớp phủ có trước toàn kỳ; builder hiện dùng 2021 v200 để hoàn thành G3 hồi cứu. Vì phát hành 2021 diễn ra sau một phần kỳ 2022, giữ rõ retrospective caveat và xem lại WorldCover 2020/annual vintage trước G4 strict-as-of. Architect đề xuất SRTM; nhóm chọn GLO-90 COG để lấy terrain cục bộ có checksum.
- Reviewer xác minh tile key `_30_` là GLO-90 theo README chính thức; GLO-30 dùng `10`. Trên Silver địa hình của run đang xử lý có 2.370/2.370 ô, không trùng/null; elevation 102–2.143 m, slope 0,014–17,66°.
- Reviewer phát hiện manifest top-level vẫn hardcode Open-Meteo dù dữ liệu lấy từ AWS COG. Source đã sửa để lấy tên động; run đang chạy được khởi tạo trước sửa đổi nên sẽ không dùng làm run nghiệm thu cuối. Thêm kiểm tra dải elevation/slope hữu hạn vào quality gate cho bản build cuối.
- Run nghiệm thu mới ghi `terrain_source` đồng nhất ở manifest và source manifest; quality report ghi `candidate_milestone=70`, `g3_gold_gate=pass`, `blockers=[]`. Terrain có độ phủ 100%, numeric-valid fraction 100%. Các Gold feature/label Parquet theo năm có row counts khớp nhau.
- Weather mapping dùng 46 điểm; điểm gần nhất tới một số ô cách tối đa 45,65 km. Manifest ghi khoảng cách này nhưng chưa có ngưỡng gate, nên độ phân giải không gian cần được đánh giá lại nếu SRS yêu cầu khoảng cách nghiêm ngặt.

Giới hạn dữ liệu: WorldCover class 10 là tree-cover proxy tĩnh, phát hành năm 2022 sau một phần kỳ phân tích; FIRMS no-hit không chứng minh không cháy; `available_at` lịch sử thiếu; độ chín nhãn +150 ngày là ước tính chứ không phải ngày NASA xác nhận finalize. G3 hồi cứu không đồng nghĩa dự báo vận hành. GADM có điều kiện học thuật/phi thương mại và hạn chế phân phối; không phát tán raw boundary khi chưa rà giấy phép.

Weather completeness hiện tính theo các biến daily và variable-day, không phải số giờ quan sát như một số yêu cầu SRS. Cần xác nhận daily granularity phù hợp với bài toán ô-ngày. Quality gate cũng chặn mọi unknown label; nếu dữ liệu thật có unknown nhưng được ghi nhận hợp lệ, nhóm nên chốt ngưỡng coverage thay vì biến unknown thành nhãn âm.

## Implementation Roadmap

| Mốc | Tiêu chí ra khỏi mốc | Vai trò |
|---|---|---|
| G1 / 52% | Scope/contract và rubric/crosswalk được chốt | PM/BA + Requirements Analyst |
| G2 / 62% | Source version, coverage, license, normalization có bằng chứng | Data Engineer + Source Analyst |
| **G3 / 70%** | Gold Parquet, dictionary, lineage, row/schema/coverage gates pass | Data Engineer + Data Scientist + Reviewer |
| G4 / 82% | Forest model + temporal/spatial evaluation + calibration | Data Scientist + Reviewer |
| G5 / 90% | Versioned inference, map/dashboard, freshness, scheduler/lock | Backend/Visualization + Data Engineer |
| G6 / 100% | Benchmark, restore, reproducibility, report/slide/demo | QA/Documentation + cả nhóm |

## Final Project Plan

1. Chốt crosswalk baseline–SRS và lấy rubric chính thức hoặc ghi rõ chưa được cung cấp.
2. Run G3 cuối trên D (`risk_2022_2025_20261030T183240Z_762904c1`) đã hoàn tất và tái sử dụng cache FIRMS có checksum; đã xác minh 314 file nguồn và 20 output hashes, manifest terrain nhất quán với tile, ngày coverage, row count, null/unknown, duplicate và schema.
3. Công bố mốc 70% theo G3 hồi cứu, kèm data dictionary/quality report/caveat; không gọi đây là dự báo operational.
4. Khóa Gold và làm G4 theo protocol temporal/spatial với baseline, Logistic Regression, RF, XGBoost và calibration.
5. Sau khi có model được chọn, nối inference vào DB/object store/MLflow/Grafana; phân biệt dự báo mới với test hồi cứu.
6. G5/G6 bổ sung scheduler/lock, freshness, retry/quarantine, benchmark RAM/throughput, backup/restore và hồ sơ demo.
7. Không trộn synthetic data vào Gold hoặc thực nghiệm; nếu dùng benchmark giả lập thì lưu tách biệt và gắn nhãn.

## Nguồn tham khảo

- NASA FIRMS Area API: <https://firms.modaps.eosdis.nasa.gov/api/area/>.
- NASA FIRMS VIIRS attributes: <https://firms.modaps.eosdis.nasa.gov/content/descriptions/FIRMS_VIIRS_Firehotspots.html>.
- ESA WorldCover: <https://esa-worldcover.org/en/data-access>.
- Open-Meteo Historical Weather: <https://open-meteo.com/en/docs/historical-weather-api>.
- Copernicus DEM GLO-90: <https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM>.
- Copernicus COG tile layout/resolution: <https://copernicus-dem-30m.s3.amazonaws.com/readme.html>.
- GADM license: <https://gadm.org/license.html>.
