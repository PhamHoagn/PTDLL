# Báo cáo điều phối dự án Big Data Analytics: nguy cơ điểm nóng cháy rừng

- **Ngày:** 31-10-2026
- **Mốc đích:** G3 / 70% theo baseline tiến độ do người dùng cung cấp.
**Dữ liệu mới:** lưu tại `D:\PTDLL\data\wildfire_risk\`; các run trước được giữ lại.

> **Ảnh chụp lịch sử, không phải trạng thái hiện tại.** Tài liệu này được lập trước khi hoàn tất model G4, trợ lý web ngoại tuyến và orchestrator refresh/train. Trạng thái mới nhất nằm trong [báo cáo điều phối](BAO_CAO_DIEU_PHOI_BIG_DATA.md); giữ tài liệu này làm baseline và lịch sử quyết định.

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
| **A. Xác suất phát hiện hotspot FIRMS trên ô rừng trong 24h** | Tái sử dụng FIRMS pilot và hạ tầng; v3 kết hợp quan trắc lùi 24h/7d với forecast 24h tới | Hotspot không đồng nghĩa cháy rừng đã xác nhận; hiện thiếu history/forecast as-of và settled labels | **Chọn làm sản phẩm chính theo hướng prospective**; G4 hồi cứu chỉ là baseline, không đại diện năng lực dự báo |
| B. Liên hệ cháy rừng và PM2.5 tại trạm | Nối được hai nhánh PM2.5 và FIRMS | Cần chứng minh nguồn khói/vận chuyển, nhiều confounders | Nhánh phân tích mở rộng sau G3/G4 |
| C. Dự báo PM2.5 ngắn hạn tại trạm | Tái sử dụng PM2.5 regression, evaluation và dashboard nhiều nhất | Xa mục tiêu cháy rừng/SRS mới | Không chọn làm sản phẩm chính |

## System Architecture

```mermaid
flowchart LR
    G[Gold grid, forest and terrain] --> C[26-feature v3 candidate]
    H[Observed hourly weather as-of: t-7d to t) --> SV[Source/as-of verifier]
    F[Issue-time forecast: t to t+24h] --> SV
    R[FIRMS fire-history snapshot as-of t] --> SV
    SV --> C
    O[Post-target FIRMS outcomes] --> LV[Outcome, maturity and cell-opportunity verifier]
    C --> X[Issue-time/source-vintage crosswalk]
    LV --> X
    X --> SP[Chronological split and target-window purge]
    SP --> IM[Train-only weather imputer]
    IM --> T[LR, Random Forest; optional XGBoost]
    T --> E[Calibration, validation, sealed test]
    E --> I[Prospective scorer after all gates pass]
    I --> OB[Versioned Parquet/GeoJSON output]
    OB --> DB[PostgreSQL and S3-compatible storage]
    E --> ML[MLflow]
    DB --> V[Grafana map and data status]
```

## Big Data Pipeline Design

1. Đóng băng boundary 5 tỉnh, Gold grid 5 km EPSG:6933 và mapping grid-weather; lưu version/hash/license.
2. Bronze lưu tách biệt weather history theo giờ, forecast vintage theo issue time, FIRMS fire history trước issue time và outcomes sau target; pin URL/params, retrieval/availability UTC, bytes và SHA-256.
3. Silver chuẩn hóa UTC/CRS/đơn vị, schema, tọa độ, vùng, trùng, completeness và provenance theo từng component.
4. Source verifier chỉ cho phép predictor được phát hành trước hoặc tại issue time; historical ERA5 hồi cứu không được dùng thay dữ liệu as-of.
5. Dựng candidate v3 26 predictor: Gold terrain/forest, quan trắc `[t−24h,t)`/`[t−7d,t)`, forecast `[t,t+24h)`, fire history và seasonality; thiếu coverage giữ null/`insufficient_data`, không biến API lỗi thành số 0.
6. Sau khi target window đóng, tạo settled label theo crosswalk `(issue_time_utc, source_vintage_id)`; unknown giữ null. Nhãn dương cần maturity và detection proof; nhãn âm cần maturity và cơ hội quan sát/QA cấp ô.
7. Ghép candidate/label bất biến, xác minh đủ key/hash, rồi chronological split/purge; fit imputer chỉ trên train và calibration/model selection không đọc test.
8. Sau khi policy, verifier, support và model được nghiệm thu mới mở prospective scoring, versioned output và DB/object store/Grafana.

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

G4 hồi cứu đã từng chọn XGBoost bằng validation Average Precision; kết quả đó không dự đoán model nào tốt hơn cho v3. Khi có cohort thật, so sánh baseline prevalence chung, monthly-smoothed prevalence (alpha chỉ fit/pin trên train), Logistic Regression với class weight và Random Forest; XGBoost là tùy chọn trong cùng ngân sách tuning. Đây là danh sách ứng viên theo SRS-03, chưa có kết quả thực nghiệm v3. So sánh trên cùng ví dụ/nhãn; preprocessing, class weight và nếu cần negative downsampling chỉ fit trên train. Cấm synthetic rows. Calibration riêng; split train 2022–2023, calibration và validation tách riêng trong 2024, test 2025 chỉ mở sau khi model/ngưỡng khóa và cutoff validation được chốt. Giữ mọi ô của một issue time/snapshot trong cùng partition và purge target window qua biên. Metric chính là Average Precision; báo precision/recall/F1/confusion matrix tại threshold validation, Recall@5% xếp eligible cells theo risk_score giảm dần rồi grid_id tăng dần và lấy ceil(0.05 * eligible_cell_count) ô mỗi issue time (ví dụ minh họa: nếu một issue time có 46 ô đủ điều kiện thì chọn 3 ô, tức 6,52%; đây không phải số liệu cohort đã xác nhận). Ô không có score hữu hạn không được xếp hạng; nếu thiếu score thì chọn tất cả ô có score, giữ positive chưa score trong mẫu số và tính là không được bắt. Báo số ô được chọn, tỷ lệ chọn thực tế (số ô được chọn / tổng ô đủ điều kiện), coverage và số positive chưa score; metric này khác mean daily alert fraction, Brier/reliability, coverage/support theo tháng/mùa và weekly-block uncertainty khi đủ support. Chọn threshold validation tối đa recall trong budget mean alert ≤5%; đây không phải hard cap từng issue. Bắt buộc ablation bỏ fire-history trên cùng cohort và báo riêng subset không có detection trong 7 ngày trước đó. V3 acceptance cần ≥100 positive và ≥100 negative test rows, ≥30 issue time, ≥10 issue time mỗi lớp, mỗi lớp có ≥5 issue time ở cả mùa wet/dry; 30-day PR-AUC cần ≥20 positives. Dưới support chỉ ghi exploratory; không dùng accuracy riêng lẻ hoặc chọn model/threshold trên test.

Contract v3 xác định 26 predictor; chi tiết cửa sổ và missingness nằm trong [feature contract](../contracts/wildfire_operational_forecast_24h_v3_combined.json) và [inventory ngoại tuyến](evidence/offline_combined_feature_input_inventory_20261103.json). Ablation weather-only cần contract/version riêng; primary candidate vẫn là combined v3. ERA5 hiện chỉ retrospective-assumed; chưa có forecast vintage hoàn chỉnh, FIRMS fire-history as-of snapshot hoặc settled-label proofs, nên chưa có huấn luyện/đánh giá v3 hợp lệ. Contract v3 hiện ghim issue schedule hằng ngày lúc 00:00 UTC; transformer, source plan, candidate write/read, inventory và split verifier từ chối issue ngoài lịch. Lịch timestamp không chứng minh ngày nào cũng có lần chạy/công bố thành công; G5 còn cần scheduler/run-ledger lưu scheduled issue, run time, published_at và độ trễ. Policy/cohort và các verifier vẫn inactive; cutoff validation chưa chốt. Giữ G4 hồi cứu làm tham chiếu riêng; không dùng kết quả cũ để tuyên bố năng lực prospective.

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
| G4 / 82% | Retrospective G4 stays reference-only; v3 source/label verifiers, candidate-label adapter, real as-of inputs, frozen cohort and temporal evaluation/calibration | Data Engineer + Data Scientist + Reviewer |
| G5 / 90% | Versioned v3 inference, output bundle/policy, map/dashboard, freshness and scheduler/lock after model acceptance; one scheduled issue at 00:00 UTC daily, with run-ledger evidence for actual success and late publication | Backend/Visualization + Data Engineer |
| G6 / 100% | Benchmark, restore, reproducibility, report/slide/demo | QA/Documentation + cả nhóm |

## Final Project Plan

1. Chốt crosswalk baseline–SRS và lấy rubric chính thức hoặc ghi rõ chưa được cung cấp.
2. Run G3 cuối trên D (`risk_2022_2025_20261030T183240Z_762904c1`) đã hoàn tất và tái sử dụng cache FIRMS có checksum; đã xác minh 314 file nguồn và 20 output hashes, manifest terrain nhất quán với tile, ngày coverage, row count, null/unknown, duplicate và schema.
3. Công bố mốc 70% theo G3 hồi cứu, kèm data dictionary/quality report/caveat; không gọi đây là dự báo operational.
4. Giữ G4 hiện có làm tham chiếu hồi cứu. Chỉ mở v3 fit khi có local hourly history/forecast/FIRMS fire-history as-of, candidate thật, settled labels/maturity/opportunity proofs, adapter reviewed và verifier pins; nếu thiếu thì giữ gate đóng. Khi đủ dữ liệu, so sánh prevalence baseline, Logistic Regression class-weighted và Random Forest; XGBoost là tùy chọn cùng budget, calibration riêng, temporal split/purge, imputer train-only và weather/fire-history ablations. V3 ghim đủ 26 predictor theo một schema/hash; mỗi issue time chỉ một snapshot trong cohort; feature-subset experiment cần contract riêng. Test cần ≥100 positive/≥100 negative, ≥30 issue times, ≥10 issue times mỗi lớp và ≥5 issue times mỗi lớp trong cả wet/dry seasons; lưu code/dirty-tree, dependency/runtime versions, tham số, worker/thread settings, split membership, threshold, nguồn và artifact hashes để tái lập.
5. Sau khi có model v3 được đánh giá và policy được duyệt, nối versioned inference/output vào DB/object store/MLflow/Grafana; phân biệt dự báo mới với test hồi cứu.
6. G5/G6 bổ sung scheduler/lock và run ledger cho issue 00:00 UTC hằng ngày, giữ issue time khi công bố trễ và ghi published_at/delay; nghiệm thu freshness, retry/quarantine, benchmark RAM/throughput, backup/restore và hồ sơ demo.
7. Không trộn synthetic data vào Gold hoặc thực nghiệm; nếu dùng benchmark giả lập thì lưu tách biệt và gắn nhãn.

## Nguồn tham khảo

- NASA FIRMS Area API: <https://firms.modaps.eosdis.nasa.gov/api/area/>.
- NASA FIRMS VIIRS attributes: <https://firms.modaps.eosdis.nasa.gov/content/descriptions/FIRMS_VIIRS_Firehotspots.html>.
- ESA WorldCover: <https://esa-worldcover.org/en/data-access>.
- Open-Meteo Historical Weather: <https://open-meteo.com/en/docs/historical-weather-api>.
- Copernicus DEM GLO-90: <https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM>.
- Copernicus COG tile layout/resolution: <https://copernicus-dem-30m.s3.amazonaws.com/readme.html>.
- GADM license: <https://gadm.org/license.html>.
