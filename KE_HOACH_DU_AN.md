# Phân tích và kế hoạch hoàn thiện dự án cháy rừng PM2.5

> Đổi hướng ngày 30/10/2026 theo yêu cầu mới: dự báo xác suất điểm nóng theo ô lưới–ngày. Kế hoạch và pipeline hiện hành nằm ở [docs/DU_BAO_CHAY_RUNG.md](docs/DU_BAO_CHAY_RUNG.md). Phần dưới được giữ làm phân tích giai đoạn PM2.5; không dùng làm mục tiêu hiện tại.

Ngày rà soát: 30/10/2026. Đề xuất giữ pipeline batch hiện có, củng cố khả năng tái lập và đánh giá ML, sau đó bổ sung xử lý phân tán có đối chứng nếu yêu cầu môn học hoặc phép đo quy mô đòi hỏi. Chưa triển khai thay đổi mã nguồn trong đợt này.

## Giai đoạn 1 Kiểm kê và phân tích hiện trạng

### Tài liệu và phạm vi bằng chứng

Đã đọc yêu cầu người dùng, ba Word trong `SRS`, các Markdown hiện có, dependency, Compose, SQL init, mã xử lý chính và các kiểm thử. `docs` có hai bản Word trùng tên với `SRS`; không xóa Word trong phạm vi dọn Markdown. `src`, `tests`, `notebooks` chưa có file thực thi được liệt kê; code/test chủ yếu ở root.

Ba tài liệu đầu vào:

- `SRS/De_xuat_y_tuong_BTL.docx`: ý tưởng tích hợp vệ tinh, PM2.5, khí tượng và địa lý.
- `SRS/De_xuat_thiet_ke_CSDL_Project_Chay_rung_PM25_Ban_nop.docx`: Data Lake làm nguồn chuẩn, Spark/Sedona, MongoDB raw/debug, PostgreSQL/PostGIS/TimescaleDB serving; mục tiêu khoảng 100.000 dòng thật sau tích hợp.
- `SRS/Thiet_ke_Pipeline_Du_lieu_lon_Chay_rung_PM25.docx`: batch Python/Pandas/SQL, S3 raw, PostgreSQL, MLflow, Grafana; mở rộng Spark khi cần.

Chưa tìm thấy đề bài chính thức, slide Lecture 3/4 gốc, rubric, hạn nộp, số thành viên hoặc tài nguyên máy được cấp. Nội dung trích Lecture trong Word là lời dẫn của đề xuất nhóm, chưa kiểm chứng trực tiếp bài giảng. Không xem mọi mục tiêu thiết kế là yêu cầu bắt buộc của giảng viên.

### Ma trận yêu cầu tạm thời

| STT | Yêu cầu từ tài liệu nhóm | Ưu tiên | Hiện trạng có bằng chứng | Hướng xử lý |
|---|---|---|---|---|
| 1 | Tích hợp dữ liệu đa nguồn thật | P0 | Có FIRMS/OpenAQ/ERA5/boundary; `ingest.py`, các collector | Mở rộng cohort có kiểm chứng |
| 2 | Bronze/Silver/Gold, truy vết | P0 | `Batch`, `silver.transform`, `build_gold.main` | Ghim toàn bộ đầu vào, schema version |
| 3 | Chuẩn hóa, loại trùng, quarantine | P0 | `silver.py`, `quality_mask()` | DQ theo run/nguồn, kiểm tra schema drift |
| 4 | Batch có lịch, retry, trạng thái | P1 | Retry hữu hạn; `process_history.stage`; chưa thấy lịch | Job manifest, khóa, checkpoint rồi lập lịch |
| 5 | Spatial-temporal analytics | P0 | `spatial_features()`, `exact_target()` | Giữ oracle Pandas; tối ưu và đối chứng |
| 6 | Quy mô khoảng 100k dòng thật | P1 | Gold 5.672 dòng, khoảng 5,672% mục tiêu số dòng | Khảo sát 10–20 trạm, hướng tới một năm nếu nguồn cho phép |
| 7 | Spark/Sedona theo đề xuất CSDL | Cần xác nhận | Không có dependency/job/service tương ứng | Chốt rubric; triển khai một nhánh batch khi cần |
| 8 | MongoDB raw/debug theo đề xuất CSDL | Cần xác nhận | Chỉ có profile `full` trong Compose | Chỉ thêm writer/index nếu bắt buộc hoặc có nhu cầu truy vết |
| 9 | PostGIS và Timescale serving | P1 | SQL init có extension/schema; loader dùng bảng thường `analytics` | Thống nhất schema nghiệm thu trước migration |
| 10 | ML theo thời gian, baseline, MLflow | P0 | `train_evaluate.py`, báo cáo evaluation | Giao thức mới cho Gold ghép; giữ test độc lập |
| 11 | Dashboard và API | P1/P2 | Grafana có mã và JSON; chưa thấy API nghiệp vụ riêng | Ưu tiên dashboard; API theo rubric |
| 12 | Hiệu năng, mở rộng, báo cáo/thuyết trình | P1 | Có kiểm thử đúng đắn; chưa thấy benchmark phân tán | Đo có cấu hình và manifest, viết thực nghiệm |
| 13 | Monitoring và backup ngoài máy | P1 | Có `monitor_system.py`, `system_backup.py`; backup local | Lịch, bản ngoài ổ D, diễn tập cô lập |

P0 là việc cần chốt trước khi mở rộng; P1 là phần hoàn thiện chính; P2 là bổ sung. Đây là thứ tự đề xuất, không phải trọng số chấm điểm.

### Module thực tế và luồng giao tiếp

| Module/file | Công nghệ | Input → Output | Trạng thái |
|---|---|---|---|
| `ingest.py`, `bounded_download.py` | requests/curl, psycopg, S3 | API CSV/JSON → Bronze + manifest + batch DB | Có mã thu thập/timeout/checksum |
| `expand_history.py`, `backfill_history.py` | Pandas, GeoPandas | Metadata/cảm biến/ngày → cohort và report | Có; khảo sát giới hạn, cohort nhỏ |
| `historical_weather.py`, `collect_month_context.py`, `collect_gold_sources.py` | HTTP, S3 | Cohort/cửa sổ → ERA5/FIRMS lịch sử | Có; cần availability và khóa API |
| `collect_boundaries.py` | GeoPandas | Natural Earth → boundary Parquet | Có; gán quốc gia cho trạm |
| `silver.py` | Pandas/PyArrow | Batch thành công → 4 dataset + quarantine/DQ | Có; đọc toàn bộ vào RAM |
| `prepare_common_window.py`, `prepare_month_window.py` | Pandas merge | Silver + cohort → alignment/strict candidates | Có; exact target, thống kê missing |
| `build_gold.py` | Pandas, NumPy, pyproj | Candidates + fire + polygon → Gold | Có; vòng lặp từng station-hour |
| `combine_history_gold.py` | Pandas | Gold nối tiếp → Gold ghép + lag/target mới | Có; chặn trùng, kiểm tra hash |
| `process_history.py` | subprocess | history UUID → chuỗi context/Silver/Gold | Có; chưa là scheduler/DAG có resume đầy đủ |
| `load_gold_postgres.py` | psycopg | Gold Parquet → `analytics` SQL | Có; transaction, kiểm chứng đọc lại |
| `train_evaluate.py` | sklearn, XGBoost, MLflow | Gold 30 ngày → model/prediction/metric | Có; chặn Gold ghép |
| `finalize_evaluation.py`, `publish_evaluation.py` | MLflow, SQL, Grafana API | Kết quả đánh giá → bản công bố/dashboard | Có script; chưa là dịch vụ inference |
| `grafana_dashboard.py`, `dashboards/*.json` | Grafana/SQL | Bảng analytics → biểu đồ | Có dashboard lịch sử/đánh giá |
| `monitor_system.py`, `system_backup.py`, `storage_admin.py` | Python, Docker, pg_dump, SQLite, S3 | Dịch vụ/dữ liệu → trạng thái/snapshot/drill | Có; chưa đủ DR ngoài máy |
| `audit_*.py`, `check_*.py`, `verify_bronze.py` | Python | Nguồn/DB/artifact → bằng chứng kiểm tra | Công cụ hỗ trợ; không phải luồng chính |
| `close_interrupted_downloads.py`, `freeze_environment.py` | Python | Batch gián đoạn/môi trường → trạng thái/lock | Công cụ bảo trì, không tự chạy khi rà soát |
| `CHAY_DU_AN.cmd/.ps1`, `HOAN_TAT_LICH_SU_90_NGAY.ps1` | PowerShell/Docker | Môi trường/dữ liệu có sẵn → dịch vụ/chuỗi thao tác | Có launcher; không thay thế lịch ingestion |
| `test_*.py` | pytest | Fixture nhỏ → xác minh quy tắc | Có kiểm thử biên, DQ, target, restore, monitor |

Các module giao tiếp chủ yếu qua file Parquet/JSON và UUID run; ingestion ghi batch vào PostgreSQL, downstream nạp Gold và prediction vào SQL, Grafana đọc SQL, MLflow giữ metadata/artifact. Không thấy message broker hay luồng streaming.

### Kết quả local được đối chiếu ngày rà soát

Đã đọc `data/gold/cce44436-084d-4777-bb3c-ef8961b210b6/report.json` và Parquet tương ứng: checksum khớp, 5.672 dòng, 5.613 nhãn, 5.088 dòng đủ lịch sử/nhãn. Hai trạm Việt Nam mỗi trạm 2.156 dòng; Thái Lan 1.360 dòng trong 90 ngày. Không chạy lại dịch vụ DB/S3/Grafana trong đợt phân tích này; kết quả vận hành cũ được ghi trong báo cáo 16/10, không khẳng định là kiểm chứng live ngày 30/10.

`data/evaluation/3b73d464-3447-4faf-bb95-4188b33c9b89/report.json` tham chiếu Gold 30 ngày. Test có 390 dòng; persistence MAE 10,387692 và RMSE 17,117306; RF được chọn bằng validation có MAE 11,120140 và RMSE 17,890424 µg/m³. RF chưa vượt baseline. Gold 90 ngày chưa có thí nghiệm mới; không dùng kết quả 30 ngày để mô tả chất lượng ML trên 90 ngày.

### Vấn đề theo mức độ

| Mức độ | Vấn đề và bằng chứng | Hệ quả / việc cần làm |
|---|---|---|
| Critical nếu công bố online | `retrospective_only=True` trong Gold; weather là ERA5; chưa có availability tại origin | Chưa đủ căn cứ dùng kết quả hồi cứu làm dự báo trực tiếp; giữ phạm vi hồi cứu |
| High | `train_evaluate.main()` cố định biên 18/24/30 ngày, chặn `source_gold_runs` | Cần giao thức tổng quát trước khi đánh giá 90 ngày; không chỉ xóa chặn |
| High | `silver.load_payloads()` đọc mọi payload; `transform()` tích lũy list/DataFrame | RAM và thời gian tăng theo toàn lịch sử; bổ sung xử lý incremental/partition |
| High | `build_gold.main()` iterrows; `spatial_features()` lọc fire cho từng giờ | Chi phí gần O(H×F) cho lượt lọc trước khi tính khoảng cách; cần pruning/index, đo thực tế |
| High | `prepare_month_window.main()` và một số bước chọn input theo mtime | Có thể ghép nhầm run khi chạy song song; explicit input IDs và khóa pipeline |
| High | Cohort nhỏ, test tháng 10 đã xem; `combine_history_gold` ghi rõ giới hạn | Không gọi test cũ là độc lập; khóa giao thức trước khi xem tập mới |
| High | `system_backup.py` và hướng dẫn chỉ có backup cùng ổ D | Cần bản ngoài ổ và thử phục hồi trên dịch vụ cô lập |
| Medium | SQL init có hypertable nhưng loader tạo bảng thường; Mongo chỉ có Compose | Không coi cấu hình là nghiệp vụ đã hoàn thành; thống nhất scope/schema |
| Medium | `Batch.store()` ghi file local/S3 trước khi thêm file vào manifest | Lỗi giữa bước có thể để tệp chưa đăng ký; thiết kế reconciliation và trạng thái commit |
| Medium | `silver.write_outputs()` ghi DQ toàn run cho từng batch | Nguy cơ cộng lặp metric; thêm scope/run key và truy vấn tổng đúng |
| Low | Script ở root, thư mục khung rỗng, nhiều tài liệu lịch sử lặp | Gom tài liệu trước; tái cấu trúc code sau khi ổn định contract |

Kết luận giai đoạn 1: đã có hệ thống batch tích hợp thực, ML thí điểm và trực quan hóa. Phần xử lý phân tán, mở rộng dữ liệu và đánh giá mới còn thiếu. Giả định tạm thời là nghiệm thu hồi cứu; yêu cầu giảng viên và deadline vẫn cần bổ sung.

## Giai đoạn 2 Bài toán và ba phương án phát triển

Câu hỏi chính: PM2.5 thay đổi thế nào theo trạm/thời gian và đặc trưng phát hiện cháy lân cận? Thêm feature cháy có cải thiện dự báo t+3 giờ so với lịch sử PM2.5/thời tiết trên cùng tập test không? Pipeline có giữ đúng kết quả khi dữ liệu tăng không? Người dùng là nhóm phân tích và người xem báo cáo môi trường; chưa có căn cứ cho cảnh báo nghiệp vụ khẩn cấp.

| Nội dung | A Phân tích hồi cứu vững chắc | B Mở rộng batch và đối chứng phân tán | C Dự báo cập nhật định kỳ |
|---|---|---|---|
| Mô tả/bài toán | Hoàn thiện DQ, EDA và so sánh model trên cohort hiện có | Giữ A, mở rộng station-hour thật và spatial join phân tán khi cần | Dự báo t+3h trên dữ liệu mới khả dụng tại origin |
| Giá trị | Kết quả tái lập, giải thích giới hạn rõ | Chứng minh đúng đắn và khả năng mở rộng bằng phép đo | Hỗ trợ theo dõi dữ liệu mới |
| Dữ liệu | Gold 90 ngày và cửa sổ mới chưa dùng | 10–20 trạm, hướng tới 1 năm; synthetic benchmark riêng | PM2.5 mới, weather forecast lưu thời điểm phát hành, FIRMS availability |
| Phân tích/thuật toán | EDA, Spearman, persistence, RF/XGB, ablation | Như A; geodesic distance join, window aggregation, benchmark | Như A; inference batch, kiểm tra drift |
| Công nghệ | Stack hiện có | Stack hiện có + Spark/Sedona khi rubric/quy mô yêu cầu | Stack hiện có + scheduler, API nếu cần |
| Tận dụng code | Rất cao | Cao; thay backend tính toán từng phần | Trung bình/cao; phải tách train và inference |
| Độ khó/thời gian ước lượng | Vừa, 2–3 tuần | Cao hơn, 4–6 tuần | Cao, 6–8 tuần và thời gian chờ nhãn |
| Rủi ro | Dữ liệu quá ít để khái quát | API/RAM/CRS/tuning; cluster local tranh tài nguyên | Rò rỉ availability, dữ liệu trễ, vận hành |
| Đầu ra | Báo cáo hồi cứu + dashboard + ML có đối chứng | A + dữ liệu mở rộng + job phân tán + benchmark | Pipeline định kỳ + prediction có provenance |
| Phù hợp môn học | Tốt nếu cho phép một máy | Tốt nhất nếu yêu cầu xử lý dữ liệu lớn/phân tán | Tùy yêu cầu, vận hành tốn công hơn |
| Khả năng Big Data | Hạn chế về Volume | Rõ ở scale, partition, distributed join | Tăng Velocity nhưng chưa tự chứng minh Volume |
| Khả năng hoàn thành/demo | Cao / tốt | Khá / tốt nếu đủ tài nguyên | Thấp hơn / tốt khi vận hành ổn định |

Chọn B theo hai mức nghiệm thu: hoàn thành A làm nền bắt buộc, rồi bổ sung nhánh phân tán có điều kiện. Giữ Pandas làm kết quả đối chứng cho fixture nhỏ; không viết lại ingestion, MLflow hoặc Grafana. Nếu rubric không yêu cầu phân tán và phép đo một máy đạt mục tiêu thì nghiệm thu A cùng benchmark có giải thích quyết định. Các ước lượng trên chưa phải cam kết vì thiếu deadline và nguồn lực.

Phân tích ưu tiên descriptive và predictive. Diagnostic dùng so sánh theo trạm/ngày/có-không có phát hiện và kiểm soát thời tiết ở mức thăm dò; tương quan không chứng minh cháy gây tăng PM2.5. Chưa đề xuất prescriptive, graph, deep learning vì thiếu câu hỏi và dữ liệu tương ứng.

Kết luận giai đoạn 2: tái sử dụng tối đa hệ thống hiện có; quyết định thêm Spark phụ thuộc rubric và bottleneck đo được. Thiếu thông tin về khả năng lấy lịch sử và phần cứng được ghi thành rủi ro, không giả định đã có dữ liệu.

## Giai đoạn 3 Kiến trúc và công nghệ

```mermaid
flowchart LR
    A[FIRMS CSV] --> I[Python ingestion batch]
    B[OpenAQ JSON] --> I
    C[Weather JSON] --> I
    D[Boundary ZIP] --> I
    I --> L[Bronze S3 và manifest]
    L --> S[Validate và chuẩn hóa]
    S --> Q[Quarantine và DQ]
    S --> P[Silver Parquet]
    P --> J[Join thời gian và khoảng cách]
    J --> G[Gold Parquet có phiên bản]
    G --> DB[PostgreSQL analytics]
    G --> ML[Baseline và RF XGB]
    ML --> MF[MLflow và artifact S3]
    ML --> DB
    DB --> V[Grafana]
    O[Run manifest logging monitoring] -.-> I
    O -.-> J
    P -. Nhánh đề xuất có điều kiện .-> SP[Spark Sedona]
    SP -.-> G
```

| Lựa chọn | So với phương án khác | Quyết định và lý do |
|---|---|---|
| Batch Python | Kafka/Flink streaming | Giữ batch; nguồn theo giờ và nghiệm thu hồi cứu chưa yêu cầu giây |
| S3-compatible + Parquet | HDFS/DB làm trung chuyển | Giữ SeaweedFS local + Parquet; tương thích dữ liệu sẵn có, tái xử lý được |
| Pandas + pyproj | Spark/Sedona | Pandas là baseline đúng đắn; phân tán chỉ khi có nhu cầu scale hoặc rubric |
| PostgreSQL + Grafana | Thêm backend/dashboard mới | Giữ serving và giao diện đã có |
| MLflow + sklearn/XGB | Spark MLlib/TensorFlow | Giữ mô hình tabular; không bắt buộc train phân tán khi feature table còn nhỏ |
| PostGIS/Timescale | Bảng thường | Đã có extension; chỉ chuyển workload khi truy vấn/benchmark chứng minh nhu cầu |
| MongoDB | Truy vết bằng manifest/S3 | Tùy chọn; bắt buộc nếu rubric xác nhận phần Document DB |
| Task Scheduler hoặc một scheduler nhẹ | Airflow cluster | Bắt đầu sau khi có job idempotent/khóa; chọn theo môi trường nhóm |

Spark hỗ trợ tối ưu partition, join và AQE; đây là cơ sở thiết kế benchmark chứ không bảo đảm chạy nhanh hơn Pandas trên lô nhỏ. Tham khảo [Spark SQL performance tuning](https://spark.apache.org/docs/latest/sql-performance-tuning.html). Sedona có spatial distance/range join và broadcast spatial join; cần đối chứng CRS, đơn vị và biên khoảng cách với pyproj trước nghiệm thu: [Sedona spatial joins](https://sedona.apache.org/latest/tutorial/concepts/spatial-joins/).

### Module đề xuất và phụ thuộc

| File/thư mục dự kiến, chưa triển khai | Trách nhiệm / I/O | Phụ thuộc |
|---|---|---|
| `pipeline/run_manifest.py` | Input IDs/hash/config → trạng thái run và lineage JSON | Collector, Silver, Gold |
| `pipeline/contracts.py` | Data schema/version → validate và lỗi có mã | Trước publish mọi layer |
| `pipeline/orchestrate.py` | Run config → stages có lock/retry/checkpoint | Manifest + script hiện có |
| `analytics/eda.py` | Gold thật → coverage, seasonal/exposure charts | Contract/cohort |
| `evaluation/protocol.py` | Biên thời gian/cấu hình → split manifest và cohort | Trước sửa train |
| `benchmarks/run_benchmark.py` | Dataset/config → runtime/RAM/throughput JSON | Reference correctness |
| `spark_jobs/silver.py`, `spark_jobs/gold.py` | Bronze/Silver → Parquet cùng schema | Chỉ nhánh phân tán; manifest và contracts |
| `tests/fixtures`, `tests/integration` | Mẫu biên/nguồn lỗi → kết quả đối chứng | Tái sử dụng test hiện tại |

Đây là vị trí thiết kế, chưa phải thư mục đã được triển khai. Không chuyển file hàng loạt trong lúc phân tích. Chốt Data Lake Bronze/Silver/Gold là nguồn tái xử lý và dataset ML có phiên bản; PostgreSQL là bản serving đã công bố, tránh hai nơi tính chỉ số độc lập.

Kết luận giai đoạn 3: giữ stack local; đo tài nguyên trước khi định cấu hình worker. Phiên bản Spark/Java/Sedona tương thích sẽ được khóa trong giai đoạn triển khai, chưa chọn chỉ vì là bản mới nhất.

## Giai đoạn 4 Đặc tả pipeline và thuật toán

### Các bước đầu cuối

| Bước và mục tiêu | Input / công nghệ / thao tác | Output và nơi lưu | Xử lý lỗi | Hiệu năng dự kiến |
|---|---|---|---|---|
| 1 Khảo sát nguồn | API metadata/availability; Python; đo coverage và license | Cohort JSON, `data/history` và S3 | Không đạt ngày/trạm: ghi lý do và dừng scope đó | Chia ngày, giới hạn phân trang/request |
| 2 Ingestion | CSV/JSON/ZIP; Batch + HTTP; giữ raw và hash | Bronze file + manifest + batch DB | Phân biệt failed/partial/empty; retry hữu hạn | Cache đúng request/checksum, không tải trùng |
| 3 Validate/clean | Bronze succeeded; parser/schema, UTC, units, dedup | Silver Parquet; quarantine/DQ | Mismatch hash chặn; dòng sai quarantine | Đề xuất đọc incremental và partition theo nguồn/ngày |
| 4 Align | PM2.5 + ERA5 cùng station/hour; quality gate | Alignment và strict candidates | Giờ thiếu để null; kiểm tra many-to-one | Đọc cột/cửa sổ cần dùng |
| 5 Spatial features | Fire trong 24h, station geometry; pyproj hoặc Sedona đối chứng | Gold station-hour Parquet | Thiếu nguồn: null/chặn, không điền 0 | Time pruning, bbox candidate, spatial index rồi khoảng cách chính xác |
| 6 History/target | Chuỗi theo sensor; exact timestamp + rolling | Lag 1/3h, mean24h, nhãn +3h | Không bắc cầu qua giờ thiếu; loại nhãn vượt split | Window partition theo sensor; tính qua biên đợt |
| 7 Publish | Gold được xác minh; psycopg transaction | SQL analytics + publication manifest | Rollback khi roundtrip sai; cùng run khác hash bị chặn | Batch insert/COPY sau benchmark, index theo query |
| 8 Analytics/ML | Gold real/cohort/split đã khóa; sklearn/XGB | EDA, model, prediction, metric, MLflow | Không dùng synthetic/nhãn tương lai trong feature | Giới hạn grid, cùng tập dòng để so model |
| 9 Visualization/export | SQL đã publish; Grafana; CSV export khi cần | Dashboard dữ liệu/đánh giá, report | Hiển thị run và độ phủ; không gán target thành prediction | Query chỉ serving, kiểm tra p95 |
| 10 Monitoring/backup | Manifest/status/service checks | Operations JSON/HTML + backup ngoài máy | Cảnh báo sau ngưỡng, có runbook; drill cô lập | Kiểm tra nhẹ mỗi run; full checksum theo lịch riêng |

Các tối ưu được đánh dấu đề xuất chưa có benchmark xác nhận. Chi tiết schema và lệnh hiện có xem [pipeline dữ liệu](docs/PIPELINE_DU_LIEU.md).

### Contract dữ liệu và trạng thái

Bronze giữ nguyên JSON/CSV; manifest phải có source, batch_id, endpoint đã che bí mật, params, timestamp ingest, files/hash/status. Silver có timestamp UTC có timezone, giá trị số hữu hạn, đơn vị trong tên cột, khóa theo từng nguồn và provenance. Gold có khóa `(sensor_id,observed_at)` trong mỗi run, cutoff cuối giờ, nhãn đúng sensor/timestamp +3h, cờ chất lượng và lineage input.

Đề xuất bổ sung `schema_version`, `code_revision`, `config_hash`, `input_runs`, `started_at/finished_at`, stage status và output hash cho mọi run. Trạng thái dự kiến: planned → running → validated → published; lỗi thành failed/partial; chỉ published được phục vụ. Ghi file tạm rồi commit manifest sau kiểm tra; xử lý tệp local/S3 chưa đăng ký bằng reconciliation. Ngăn chạy trùng scope bằng lock; retry stage không tạo phiên bản công bố lặp.

Partition đề xuất Silver theo nguồn/ngày; Gold theo ngày hoặc tháng tùy kích thước đo được. Tránh partition theo từng sensor khi tạo quá nhiều file nhỏ. Chỉ ghép snapshot có input rõ ràng. Với dữ liệu đến trễ, tái tính các partition và cửa sổ phụ thuộc 24h/3h, không chỉ append hàng mới.

### Triển khai dự kiến

```mermaid
flowchart TB
    subgraph W[Windows hoặc WSL của nhóm]
      P[Python venv và batch runner]
      F[Workspace dữ liệu local]
      subgraph D[Docker Compose hiện có]
        S[SeaweedFS S3]
        DB[PostgreSQL extensions]
        M[MLflow]
        G[Grafana]
      end
      X[Spark workers tùy điều kiện]
    end
    P --> F
    P --> S
    P --> DB
    P --> M
    G --> DB
    X -.-> S
    S --> B[Backup ngoài ổ hoặc ngoài máy đề xuất]
    DB --> B
```

Chọn batch vì câu hỏi hồi cứu và nguồn cập nhật theo giờ. Chưa thiết kế streaming; nếu cần online thì phải có hợp đồng availability theo nguồn và SLA mới. Nhiều worker trên cùng máy chỉ là thực nghiệm song song với tài nguyên chung, không chứng minh scale-out nhiều máy.

### Thuật toán và đánh giá

| Thuật toán | Nguyên lý / I/O | Lý do, tích hợp | Metric và hạn chế |
|---|---|---|---|
| Geodesic radius + time window | Fire trong `[cutoff−24h,cutoff)` → đếm 25/50/100km, FRP, nearest | Đã có code và test, diễn giải được | So count chính xác, distance tolerance; chưa mô hình vận chuyển khói |
| EDA và Spearman | Gold real → coverage/quantile, liên hệ PM2.5–fire theo trạm | Descriptive/diagnostic thăm dò trước ML | Báo số mẫu, phân bố, missing; không suy luận nhân quả |
| Persistence | PM2.5 giờ vừa hoàn tất → dự báo PM2.5 t+3h | Baseline hiện có, phải so trên cùng dòng | MAE/RMSE/macro-MAE; yếu ở biến động nhanh |
| Random Forest | Bootstrap cây hồi quy → trung bình dự báo | Tận dụng pipeline hiện có, dữ liệu bảng | MAE theo trạm; khó ngoại suy, feature importance không phải nhân quả |
| XGBoost | Cộng cây để sửa residual → dự báo | Đối chứng phi tuyến hiện có, không cần GPU | Cùng metric và budget tuning; nguy cơ overfit cohort nhỏ |
| Ablation | History → +weather → +fire, cùng tập dòng/cấu hình đối chứng | Trả lời giá trị thêm của feature cháy | ΔMAE và CI theo block ngày/trạm; mẫu phụ thuộc thời gian |

Giao thức ML mới phải được lưu trước khi train: cohort đạt độ phủ toàn kỳ; mốc train/validation/test chung mọi trạm; loại nhãn chạm/vượt biên; preprocessing fit trên train; chọn cấu hình bằng validation macro-MAE; refit chỉ lịch sử trước test. Dùng rolling-origin cho phát triển, giữ một giai đoạn mới chưa xem làm test cuối. Test tháng 10 cũ chỉ dùng mô tả/phát triển. Nếu chưa có giai đoạn độc lập phù hợp, báo rõ chưa đánh giá cuối thay vì dựng số.

Không áp dụng split ngẫu nhiên cho chuỗi thời gian; phương pháp đánh giá phải phản ánh thứ tự quan sát và sự phụ thuộc thời gian. Nguồn: [scikit-learn về cross-validation chuỗi thời gian](https://scikit-learn.org/stable/modules/cross_validation.html#time-series-split). Với dữ liệu nhiều trạm và giờ thiếu, dùng mốc thời gian toàn cục như `split_time()` hiện có thay vì mặc định chia theo số hàng.

Kết luận giai đoạn 4: contract thời gian/chất lượng giữ nguyên, bổ sung orchestration và backend scale từng phần. Feature dùng weather hồi cứu phải tiếp tục mang nhãn hồi cứu; chưa xác lập SLA dự báo live.

## Giai đoạn 5 Khoảng cách và kế hoạch thực hiện

### Khoảng cách cần đóng

| Hạng mục | Hiện tại → mục tiêu | Việc phải làm | Ưu tiên |
|---|---|---|---|
| Nghiệm thu | Hai thiết kế khác nhau → scope thống nhất | Lấy rubric, chốt Spark/Mongo/scale và feature avg/max FRP/lag6h có bắt buộc không | P0 |
| Tái lập | Một số input theo mtime → manifest đầy đủ | Explicit IDs, schema version, lock, checkpoint | P0 |
| Dữ liệu | 3 trạm/90 ngày → cohort có mùa/vùng | Khảo sát coverage từng trạm trước tải; hướng tới mục tiêu đã duyệt | P1 |
| Analytics | Dashboard + pilot → trả lời câu hỏi nghiên cứu | EDA, missing map, exposure distribution, ablation | P1 |
| ML | Pilot 30 ngày → giao thức tổng quát | Chốt split trước, thêm cohort gate và test mới | P0/P1 |
| Big Data | Pandas toàn RAM → đo scale và nhánh phân tán nếu cần | Benchmark, partition, pruning, Spark/Sedona đối chứng | P1 có điều kiện |
| Vận hành | Manual/local backup → chạy lặp và phục hồi cô lập | Scheduler, reconciliation, backup ngoài ổ | P1 |
| Hồ sơ | Tài liệu lịch sử → báo cáo nghiệm thu | Ma trận yêu cầu/bằng chứng, hình kiến trúc, số đo thực | P1 |

### Sprint theo phụ thuộc

Thời lượng là ngày làm việc ước lượng, không giả định số người. Một vai trò có thể do nhiều thành viên đảm nhiệm hoặc một thành viên kiêm nhiệm. Lịch tải API và chờ tập test có thể dài hơn thời gian coding.

| Sprint | Công việc và đầu ra | Vai trò phụ trách | Ước lượng | Tiêu chí hoàn thành |
|---|---|---|---|---|
| S0 Chốt phạm vi | Rubric, ma trận nghiệm thu, ngân sách dữ liệu/CPU/RAM, decision log | PM/BA + cả nhóm | 1–2 ngày | Từng yêu cầu có nguồn, mức bắt buộc và tiêu chí |
| S1 Tái lập | Run manifest, schema, input IDs, lock, lỗi từng stage | Data Engineer + Backend | 3–4 ngày | Chạy lại cùng đầu vào cùng kết quả; lỗi giữa chừng không publish |
| S2 Dữ liệu và EDA | Khảo sát cohort, tải theo đợt, DQ/coverage, biểu đồ exposure/mùa | Data Engineer + Analyst | 4–7 ngày, tùy API | Hash/lineage đủ, báo số dòng thật sau join; không giả định đạt 100k |
| S3 Đúng đắn và scale | Đo baseline, tối ưu partition/index; nhánh Spark nếu S0 yêu cầu hoặc S2 quá tải | Data Engineer + Tester | 4–6 ngày | Output đối chứng đúng; lưu raw benchmark logs/config, kể cả chậm hơn |
| S4 ML | Giao thức/split khóa trước; persistence/RF/XGB và ablation | Data Scientist + Tester | 3–5 ngày + chờ dữ liệu mới | Không leakage; cùng test rows; metric theo trạm, model tải lại được |
| S5 Tích hợp/vận hành | Dashboard theo version, scheduler, backup ngoài ổ, drill | Backend + Visualization + Tester | 3–4 ngày | Publish transaction/idempotent; dashboard đúng run; phục hồi cô lập đạt |
| S6 Hồ sơ/demo | Báo cáo, slide, script demo, evidence manifest | Documentation + PM + cả nhóm | 2–3 ngày | Demo từ đầu vào đã ghim; bảng yêu cầu có đường dẫn bằng chứng |

S4 chỉ bắt đầu khi đã khóa giao thức và có Gold kiểm chứng; không dùng test để điều chỉnh rồi báo là test độc lập. S3 không chặn việc viết EDA, nhưng phải giữ định nghĩa feature thống nhất. Nếu hạn nộp ngắn, cắt API live/streaming và mở rộng phụ, ưu tiên S0–S2, ML đúng và bằng chứng scale tối thiểu phù hợp rubric.

### Phân công theo vai trò

PM/BA quản lý scope, rubric, rủi ro và quyết định. Data Engineer chịu trách nhiệm nguồn, lake, lineage và compute. Backend quản lý serving, orchestration và vận hành. Analyst/Data Scientist chịu trách nhiệm câu hỏi phân tích, cohort, split và ML. Visualization phụ trách biểu đồ, bộ lọc và ngữ nghĩa chỉ số. Tester/Documentation kiểm chứng độc lập, tái lập và tập hợp bằng chứng. PM không tự duyệt metric thay vai trò kiểm chứng.

### Kế hoạch kiểm thử và tiêu chí đo

| Nhóm | Dữ liệu/cách đo | Tiêu chí nghiệm thu đề xuất |
|---|---|---|
| Unit | Tái sử dụng `test_*.py`; biên 24h/3h, UTC, units, giờ thiếu | Toàn bộ suite đạt; count/khóa đúng tuyệt đối; distance đối chứng sai khác ≤1m trên fixture đã chốt |
| Integration | Batch nhỏ có CSV rỗng, JSON lỗi, trùng request, S3/DB tạm mất | Lỗi được ghi; không publish partial; chạy lại không nhân bản |
| DQ | Nguồn thật + fixture lỗi tách riêng | Gold ML không synthetic, không trùng khóa; 100% file được xác minh hash; missing có mẫu số toàn cửa sổ |
| Pipeline | Dừng giữa từng stage, tiếp tục, chạy cạnh tranh | Manifest xác định input; cùng output hash hoặc so nội dung chuẩn hóa nếu metadata thay đổi; chỉ một publish hợp lệ |
| Performance | Real dataset cố định; benchmark riêng 1M/5M/10M nếu đủ RAM/đĩa, 1/2/3 worker | Đo wall time, records/s, peak RSS, CPU, I/O, shuffle; tối thiểu 3 lần/cấu hình, báo median và phạm vi |
| Serving | Cùng query/filters, 10/50/100 virtual users nếu scope yêu cầu | Ghi p50/p95, throughput/error; mục tiêu ban đầu p95 ≤2s ở 10 users, error <1%; điều chỉnh sau baseline có lý do |
| ML | Time split đã khóa, cùng hàng test; bootstrap theo block nếu dùng CI | Báo MAE/RMSE/macro-MAE và từng trạm; chỉ tuyên bố cải thiện khi bằng chứng hỗ trợ; baseline thắng vẫn là kết quả hợp lệ |
| E2E | Manifest → Bronze → Gold → SQL → dashboard | Đếm/đơn vị/time/filter khớp; nhãn không bị hiển thị như prediction |
| Recovery | Backup ngoài ổ, DB/S3/Grafana cô lập | Hash/số hàng/query/dashboard khớp, đo RTO/RPO thực; không suy ra DR hoàn chỉnh từ kiểm tra SQLite |

Đề xuất SLA batch local hoàn thành trong 30 phút trên dataset nghiệm thu đã chốt, peak RAM dưới 70% RAM được cấp; đây là mục tiêu cần đo sau S0, không phải kết quả đã đạt. Synthetic chỉ dành benchmark, có cờ và storage riêng, không đưa vào EDA môi trường/ML. Benchmark nhiều worker cùng host phải cố định tổng CPU/RAM để giải thích so sánh công bằng.

### Rủi ro

| Rủi ro | Nguyên nhân / ảnh hưởng | Giải pháp |
|---|---|---|
| Không lấy đủ dữ liệu thật | Hạn mức/lịch sử API, thiếu trạm; ảnh hưởng cao | Khảo sát availability/coverage, cache, scope theo dữ liệu thực; không bù bằng synthetic |
| Không đủ phơi nhiễm cháy/mùa | Cohort nhỏ; ảnh hưởng cao tới kết luận | Báo phân bố có/không phát hiện, mở rộng có tiêu chí; tránh chọn trạm theo kết quả test |
| Rò rỉ tương lai | ERA5 hồi cứu, nhãn vượt split; ảnh hưởng cao | Availability contract, purge nhãn, allowlist feature và protocol khóa |
| Khác khoảng cách giữa backend | CRS/đơn vị/Sedona; ảnh hưởng cao | Fixture ở biên bán kính, geodesic reference và tolerance rõ |
| Hết RAM hoặc Spark chậm hơn | Full scans, skew, file nhỏ; ảnh hưởng cao | Pruning/partition, đo RSS/shuffle; giảm scope benchmark có ghi lý do |
| Mất dữ liệu | Backup cùng ổ; ảnh hưởng cao | Bản ngoài ổ và drill độc lập |
| Thiếu thời gian/nhân lực | Chưa có deadline/team; ảnh hưởng cao | Giao việc theo vai trò và đường phụ thuộc, chốt mức tối thiểu ở S0 |
| Kết luận sai trạng thái | Tài liệu cũ trộn mốc; ảnh hưởng vừa | Kế hoạch mới là nguồn công việc, báo cáo cũ chỉ là lịch sử |

Kết luận giai đoạn 5: ưu tiên scope → lineage → dữ liệu → đúng đắn/scale → đánh giá → vận hành/hồ sơ. Không có số benchmark hoặc kết quả huấn luyện mới được tạo trong bản kế hoạch.

## Giai đoạn 6 Cấu trúc báo cáo và thuyết trình

| Chương | Nội dung cần viết | Hình/bảng cần có |
|---|---|---|
| 1 Giới thiệu | Bối cảnh cháy/PM2.5 và giá trị phân tích | Bản đồ vùng nghiên cứu |
| 2 Bài toán/mục tiêu | Câu hỏi, scope hồi cứu, tiêu chí nghiệm thu | Ma trận yêu cầu và phạm vi |
| 3 Cơ sở lý thuyết | Batch, lake, spatial/temporal joins, model, leakage | Bảng khái niệm và lựa chọn công nghệ |
| 4 Dữ liệu/tiền xử lý | Nguồn/license, cohort, coverage, quarantine, đơn vị | Data dictionary, missing heatmap, flow số dòng |
| 5 Yêu cầu hệ thống | Chức năng/phi chức năng và giả định | Use cases và traceability |
| 6 Kiến trúc/pipeline | Thành phần, storage, contract, triển khai, lỗi | Hai sơ đồ Mermaid và lineage |
| 7 Phương pháp | Geodesic, EDA, baseline, RF/XGB, ablation | Cửa sổ 24h/3h và sơ đồ chia tập |
| 8 Triển khai | Module thực tế, cấu hình/phiên bản, publish | Sơ đồ module, ảnh dịch vụ và manifest |
| 9 Thực nghiệm | Dataset, phần cứng, thời gian/RAM, split, metric | Benchmark curve, bảng model/theo trạm |
| 10 Kết quả | Trả lời từng câu hỏi bằng số đo thật | Actual/predicted, dashboard, ablation |
| 11 Hạn chế/phát triển | Cohort nhỏ, cảm biến, availability, scale | Bảng rủi ro và phần chưa đạt |
| 12 Kết luận | Mức đáp ứng rubric và sản phẩm bàn giao | Checklist có bằng chứng |

Slide trình bày theo mạch bài toán → dữ liệu → pipeline → phương pháp → thực nghiệm → hạn chế. Demo mở đúng cửa sổ lịch sử, chọn run, chứng minh traceability và chỉ ra baseline/ML thật. Không đưa secret hoặc dữ liệu synthetic vào biểu đồ khoa học.

Kết luận giai đoạn 6: báo cáo phải phân biệt thiết kế, triển khai và kết quả đo; ảnh chụp không thay thế report/config/raw log.

## Giai đoạn 7 Phương án cuối và quyết định thống nhất

Sản phẩm dự kiến gồm: pipeline batch tái lập có manifest; Bronze/Silver/Gold được kiểm chứng; DQ/EDA theo cohort thật; dashboard SQL có phiên bản; baseline/RF/XGB theo giao thức không leakage; benchmark xử lý mở rộng hoặc nhánh phân tán theo rubric; runbook và backup đã drill; báo cáo/slide/demo cùng danh mục bằng chứng.

| Quyết định | Lý do và điều kiện thay đổi |
|---|---|
| D01 Giữ batch và tận dụng code hiện có | Chưa có yêu cầu giây; chỉ đổi khi có SLA mới |
| D02 Lake có phiên bản là nguồn tái xử lý/ML, SQL là serving | Giải quyết khác biệt giữa hai đề xuất |
| D03 Giữ ngữ nghĩa cutoff cuối giờ, fire24h, target exact+3h | Có code/test; thay đổi phải tăng schema version và tính lại |
| D04 Chưa công bố dự báo online | Thiếu availability và model chưa vượt baseline |
| D05 Spark/Sedona có điều kiện và phải đối chứng | Không đánh đồng cài đặt công nghệ với xử lý dữ liệu lớn |
| D06 Synthetic tách riêng benchmark | Không dùng bù mục tiêu số mẫu thực hoặc kết luận môi trường |
| D07 Rubric chưa có thì không tính phần trăm hoàn thành môn | 5,672% chỉ là tỷ lệ số dòng Gold so với mục tiêu 100k trong đề xuất |

### Trả lời năm câu hỏi chính

1. **Đã đáp ứng bao nhiêu yêu cầu môn học?** Chưa thể tính phần trăm vì thiếu đề bài/rubric gốc. Có ingestion, DQ, lake, spatial-temporal integration, pilot ML/MLflow, dashboard và công cụ backup/monitor. Chưa có ETL phân tán/benchmark, dữ liệu còn xa mục tiêu thiết kế; không suy từ số dòng ra điểm môn học.
2. **Cần bổ sung gì để thể hiện Big Data Analytics?** Chốt câu hỏi nghiên cứu, cohort và phân bố dữ liệu; partition/incremental processing, benchmark có đối chứng; nhánh Spark/Sedona nếu được yêu cầu; EDA/ablation và ML có giao thức hợp lệ. Cần chứng minh workload và hiệu quả chứ không chỉ liệt kê stack.
3. **Pipeline phù hợp nhất?** Batch Medallion có manifest: nguồn → Bronze bất biến → Silver chuẩn hóa/DQ → join thời gian/không gian → Gold có phiên bản → SQL/Grafana và MLflow/ML. Giữ nhánh phân tán thay phần compute khi cần.
4. **Công nghệ bắt buộc/tùy chọn?** Để tái sử dụng hệ thống: Python/Pandas/PyArrow/pyproj, S3-compatible storage, PostgreSQL, MLflow/sklearn/XGB và Grafana theo phạm vi hiện tại. Đó là nhu cầu của phương án, chưa phải danh sách bắt buộc của giảng viên. Spark/Sedona/Mongo phụ thuộc rubric; Kafka/Flink/Airflow/cloud/API riêng chỉ khi có nhu cầu rõ.
5. **Ưu tiên gì?** S0 chốt tiêu chí, S1 ghim lineage và contract, S2 kiểm chứng dữ liệu, S3 đo đúng đắn/scale, S4 đánh giá mới, rồi vận hành và hoàn thiện hồ sơ. Không bỏ hàng rào dữ liệu/ML để chạy demo nhanh.

### Dọn tài liệu trong đợt này

Giữ `README.md`, `HUONG_DAN_CHAY_DU_AN.md`, `PYTHON_SETUP.md`, `MODEL_EVALUATION.md`, `BACKUP_RESTORE.md`, báo cáo chi tiết 16/10, tài liệu pipeline hợp nhất và bản kế hoạch này. Giữ hướng dẫn Python riêng vì launcher đang dẫn tên file này khi thiếu môi trường.

Xóa sáu Markdown pipeline cũ sau khi gom quy tắc/lệnh/schema vào `docs/PIPELINE_DU_LIEU.md`; xóa `TIEN_DO_VA_KE_HOACH.md` vì kế hoạch này thay thế nội dung tiến độ nhiều mốc. Các bản gốc của toàn bộ 13 Markdown đã được lưu tại `backups/docs-before-cleanup-20261030.zip`. Không xóa source, dữ liệu, tài liệu Word hoặc chỉnh các thay đổi Git đã có của người dùng. Báo cáo 16/10 được giữ làm lịch sử và cập nhật đường dẫn để tránh link hỏng.

Thông tin còn cần khi thực hiện S0: rubric gốc, hạn nộp, vai trò/thành viên và giới hạn phần cứng. Trong khi chưa có, kế hoạch dùng vai trò thay vì tên người, ngày làm việc tương đối thay vì lịch cam kết.
