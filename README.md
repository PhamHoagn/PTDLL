# Dự báo nguy cơ phát hiện điểm nóng trên khu vực rừng trong 24 giờ

Hướng đề tài từ 30/10/2026: FIRMS + WorldCover + ERA5 + địa hình → Gold ô rừng–ngày
→ mô hình xác suất → đánh giá theo thời gian/không gian → bản đồ và báo cáo.
Gold rừng hiện là snapshot hồi cứu 2022–2025. Model/inference trên snapshot này
chỉ phục vụ nghiên cứu hồi cứu; chưa đủ vintage/availability để phát cảnh báo
vận hành. Nhãn là điểm nóng vệ tinh trên lớp phủ cây, không phải xác nhận cháy.

Dashboard pilot cũ: [Dự báo điểm nóng 24 giờ](http://127.0.0.1:3000/d/ptdll-wildfire-v1).
Trợ lý hỏi đáp/báo cáo cục bộ: `http://127.0.0.1:8080` (chạy
`CHAY_AI_WEB.cmd`). Response ở tab `18082` thiếu một số trường projection;
response ở tab `8080` có nhiều trường hơn nhưng vẫn báo capture identity thiếu.
Trạng thái đọc trực tiếp từ checkout `D:\PTDLL` đã nhận sidecar đối soát và
không còn trường identity thiếu. Vì vậy chưa xác nhận tab nào đang đọc trạng thái
của checkout hiện tại. Khi cần kiểm tra đúng bản này, chạy launcher từ thư mục
dự án trên một cổng trống rồi mở URL mà launcher in ra; không dừng process lạ.
Thiết kế và giới hạn pipeline: [Pipeline dự báo cháy](docs/DU_BAO_CHAY_RUNG.md).

```powershell
cd D:\PTDLL
# Lệnh này chạy pilot land-only cũ; lệnh dưới tạo thí nghiệm mới.
.\.venv\Scripts\python.exe wildfire_pipeline.py run --publish
```

Gold rừng mới nằm trong `wildfire_risk_gold.py`; model hồi cứu tương ứng là
`wildfire_risk_model.py`. Luồng PM2.5 được giữ lại làm kết quả giai đoạn trước.

### Audit đối chiếu nhãn Gold

Để kiểm tra dữ liệu Silver phát hiện hotspot có tái tạo đúng số đếm và nhãn
grid-day Gold hay không, chạy lệnh chỉ đọc:

```powershell
.\.venv\Scripts\python.exe audit_wildfire_gold_label_parity.py --gold-run-id risk_2022_2025_20261030T183240Z_762904c1
```

Audit xác minh manifest/hash, đủ tổ hợp ô đủ điều kiện × ngày UTC, số đếm
detection và nhãn weak-proxy. Lệnh không gọi provider, không ghi Gold, không tạo
nhãn prospective và không bật training gate. Bằng chứng hiện tại:
`docs/evidence/wildfire_gold_label_parity_risk_2022_2025_20261030T183240Z_762904c1.json`.

## Hỏi đáp và báo cáo trên web

Chạy ứng dụng Python nội bộ từ thư mục repository:

```powershell
cd D:\PTDLL
.\CHAY_AI_WEB.cmd
```

Mở `http://127.0.0.1:8080`. Ứng dụng chạy ngoại tuyến, chỉ đọc report/metadata đã
hoàn thành và không có quyền truy vấn SQL, chạy lệnh hoặc sửa dữ liệu. Mặc định,
Q&A dùng intent cục bộ và cả Q&A/báo cáo được dựng xác định từ report đã lưu. Có thể bật sinh câu trả lời và báo cáo AI cục bộ
bằng máy chủ llama.cpp đã cài sẵn trên cùng máy. Đặt GGUF trên ổ D trước khi chạy.
Giao diện có câu hỏi gợi ý cho chỉ số, baseline, giới hạn/bằng chứng, maturity và
trạng thái pipeline; chọn câu hỏi sẽ điền vào ô để người dùng xem lại rồi gửi.
Mỗi phản hồi có thể mở phần nguồn/giới hạn riêng; báo cáo tải xuống kèm nguồn,
giới hạn, blocker và phạm vi kiểm tra mà API trả về.

Nếu cần khởi động checkout hiện tại bằng launcher, chỉ chạy khi chưa có server
đang phục vụ cổng đích. Mặc định launcher dùng cổng `8080`:

```powershell
.\RUN_WILDFIRE_ASSISTANT.ps1
```

Launcher luôn bind `127.0.0.1`, chọn đúng checkout của script và tắt model cục bộ
theo mặc định để dùng fallback xác định. Nếu RAM đã qua preflight và llama.cpp
đang chạy ở `127.0.0.1:8081`, thêm `-UseLocalModel`. Launcher không sửa `.env`,
không dừng process khác, không đăng ký lịch và không gọi provider ngoài. Nếu cổng
đang được process khác giữ, không khởi chạy bản thứ hai trên cổng đó; chọn một
cổng trống. URL loopback chỉ mở được từ trình duyệt cùng môi trường mạng với
launcher; browser ở host không truy cập được loopback của shell sandbox khác.

### Staging file nguồn đã có sẵn (offline)

Nếu có file nguồn thật đã được lưu sẵn trên ổ D, có thể đưa chúng vào vùng
staging cách ly. Lệnh mặc định chỉ quét kế hoạch, không sao chép file:

```powershell
.\.venv\Scripts\python.exe .\stage_local_wildfire_artifacts.py `
  --input-dir .\data\wildfire_refresh\manual_inbox\firms_export `
  --stage-id firms_export_20261101 `
  --source-kind firms_observation `
  --provider-claim "NASA FIRMS" `
  --product-claim "ghi tên sản phẩm nguồn"
```

Sau khi xem kế hoạch, thêm `--execute` nếu muốn sao chép file và ghi SHA-256 vào
`data\wildfire_refresh\import_staging\`. Lệnh chỉ nhận input nằm trong checkout
D:, không gọi provider, không sửa file nguồn, không gán nhãn và không tạo
operational archive. Kết quả luôn là `staged_unverified`; pipeline/trainer không
dùng nó cho đến khi có bước kiểm tra schema, lineage, maturity và opportunity
riêng. Giới hạn intake là 10.000 file, 10 GiB/file, 20 GiB tổng, 50.000
mục thư mục, 5.000 thư mục và độ sâu 32. Trong lúc chạy, không thay/ghi đồng
thời vào thư mục nguồn hoặc vùng staging; manifest ghi rõ giả định này.
Trước khi sao chép, lệnh kiểm tra dung lượng trống trên volume chứa checkout
(hiện là D:), yêu cầu đủ dung lượng theo kế hoạch cộng 1 GiB dự trữ và kiểm tra
lại ngay trước khi thực thi. Đây là preflight, không phải reservation; tránh chạy
đồng thời các tác vụ ghi dữ liệu lớn trên cùng volume.

Sau khi có một gói stage, có thể kiểm tra lại manifest và từng SHA-256 đã lưu
mà không sửa gói hoặc kích hoạt pipeline:

```powershell
.\.venv\Scripts\python.exe .\wildfire_operational_pipeline.py inspect-staged `
  --stage-id firms_export_20261101
```

Kết quả `recorded_bytes_match` chỉ có nghĩa byte trong stage khớp manifest cục bộ;
vòng đời vẫn là `staged_unverified`. Lệnh không xác minh nhà cung cấp, schema,
availability theo thời điểm, maturity, opportunity hoặc nhãn, và luôn để
`training_ready=false`. Với gói lớn, `--metadata-only` bỏ qua việc đọc lại nội
dung nên không xác nhận SHA-256 hiện tại. Không thay đổi thư mục staging trong
lúc kiểm tra; đây là snapshot đọc có giới hạn, không khóa filesystem và không
bảo đảm trạng thái giữ nguyên sau khi lệnh kết thúc.

Có thể gọi cùng ranh giới staging qua coordinator bằng `stage-local`; lệnh vẫn
chỉ lập kế hoạch nếu chưa thêm `--execute`. Để lập inventory quan sát FIRMS NRT
riêng, dùng lệnh ngoại tuyến dưới đây với manifest Bronze cục bộ:

```powershell
.\.venv\Scripts\python.exe .\wildfire_operational_pipeline.py reference-inventory `
  --manifest ".\data\bronze\NASA_FIRMS\year=YYYY\month=MM\day=DD\BATCH_ID\manifest.json"
```

Lệnh mặc định chỉ kiểm tra và lập kế hoạch. Thêm `--execute` sau khi xem kế
hoạch sẽ ghi inventory riêng dưới `data\wildfire_reference_imports\firms_nrt`;
đây là detection hồi cứu đã đối chiếu không gian với Gold, không phải nhãn cháy,
nhãn âm, backtest dự báo hay dữ liệu cho trainer. Hash xác minh tính toàn vẹn
byte theo manifest cục bộ, không xác minh tính xác thực từ provider.

Có thể kiểm tra lại một gói inventory đã ghi mà không tạo lại hoặc sửa gói:

```powershell
.\.venv\Scripts\python.exe .\wildfire_operational_pipeline.py verify-reference-inventory `
  --inventory-id firms_nrt_reference_3212b3d2_he_e2e_20261101_03
```

`integrity_verified` còn yêu cầu dựng lại đủ 41 cột từ CSV Bronze và Gold đã ghim
rồi so sánh từng dòng theo `(source_file, source_file_data_row_number)`. Spatial
flags được tính lại qua shared builder/Gold transform; null và NaN được xem tương
đương. Đây là replay để xác nhận parity/tái lập với code hiện hành, không phải
kiểm định thuật toán độc lập và không xác minh tính xác thực của NASA. Lệnh không
gán nhãn; maturity, opportunity và `training_ready` luôn giữ đóng. Không thay đổi
inventory, Bronze hoặc Gold trong lúc kiểm tra; snapshot không atomic.

Mã nguồn ưu tiên run hồi cứu SRS-03 v2 `forest_model_srs03v2_20261101_g3_01` trên
Gold G3 hiện hành khi run đó có sẵn; các run hoàn tất khác vẫn chọn được trong
danh sách. Run `forest_model_srs03v2_20261031_02` được giữ làm lineage lịch sử
trên Gold cũ. Có thể đổi run mặc định bằng
`WILDFIRE_ASSISTANT_DEFAULT_RUN_ID` trong `.env`; nếu ID đó không tồn tại, ứng
dụng dùng run hoàn tất mới nhất.

Qwen là tùy chọn. Q&A và báo cáo vẫn hoạt động ngoại tuyến bằng fallback xác định
khi llama.cpp chưa chạy. Lượt đo trước đó cho thấy model + assistant + Edge đạt
peak Working Set khoảng 5.90 GiB trên máy 23.7 GiB; chưa có xác nhận capacity
trên máy 16 GiB. Giao diện báo fallback, không coi model chưa chạy là lỗi của
trợ lý. Hãy kiểm tra RAM máy đích trước khi bật model. Sau khi xác nhận máy đủ
tài nguyên, chạy:

```powershell
.\CHAY_AI_LOCAL_MODEL.cmd
```

Script dùng model/runtime đã có trong `data\local_llm`, tạo API key ngẫu nhiên
nếu chưa có, bind loopback `127.0.0.1:8081`, giới hạn CORS về web companion và
tắt Web UI riêng của model server. Đặt `OFFLINE_LLM_ENABLED=1` trong `.env`, rồi
chạy `CHAY_AI_WEB.cmd`:

Trước khi tạo API key, launcher chạy `check_local_llm_resources.py`. Nếu RAM khả
dụng thấp hơn peak tổng 5.90 GiB đã đo trước đây, launcher hỏi xác nhận và mặc
định dừng khi người dùng nhấn Enter hoặc chọn `N`. Đây là cảnh báo dựa trên một
lần đo, không phải ngưỡng RAM tối thiểu đã nghiệm thu; capacity trên máy 16 GiB
vẫn chưa được xác minh.

Chạy riêng bước kiểm tra, không tạo API key và không khởi chạy Qwen:
`.\CHAY_AI_LOCAL_MODEL.cmd --preflight-only`. Exit code `2` nghĩa là RAM khả
dụng thấp hơn peak tham chiếu; chế độ này kết thúc trước prompt xác nhận. Lượt
đo ngoại tuyến gần nhất lúc 16:44 +07 ngày 01/11/2026 ghi nhận 2.38/23.73 GiB
RAM khả dụng (89% tải), nên Qwen tiếp tục tắt. Không có prompt, thay đổi khóa,
yêu cầu mạng hoặc model server được khởi chạy. Preflight mới lúc 13:30Z ghi nhận
2.11/23.73 GiB (91% tải), thấp hơn cả kích thước model; Qwen tiếp tục tắt.
Tham khảo [bằng chứng RAM cũ](docs/evidence/local_llm_ram_preflight_20261101T0943Z.json)
và [bằng chứng mới](docs/evidence/local_llm_ram_preflight_20261101T1330Z.json).

Adapter chỉ gọi địa chỉ cố định `127.0.0.1:8081`, xác thực bằng key local,
không hỗ trợ URL/provider tùy ý; timeout mặc định 120 giây, có thể đặt từ 1 đến
180 giây để phù hợp suy luận CPU. Nếu runtime local lỗi, trợ lý tự dùng câu trả
lời xác định. Báo cáo AI dùng llama.cpp khi bật cục bộ; nếu tắt hoặc lỗi, báo cáo xác định được dùng. Runtime/model không có sẵn trong
clone mới; cần đặt binary llama.cpp và model GGUF trên ổ D. Ứng dụng không tải
model hay package.
Health endpoint kiểm tra port model trên loopback mà không gửi API key; nếu
server chưa chạy, giao diện báo rõ rằng Q&A/report dùng fallback ngoại tuyến.
Sau khi tạo báo cáo, nút tải Markdown lưu nội dung của run đang chọn kèm run ID,
chế độ và bộ máy đã tạo câu trả lời (AI llama.cpp cục bộ hay fallback xác định);
đổi run sẽ khóa báo cáo cũ. Báo cáo pipeline cũng ghi rõ bộ máy trạng thái ngoại
tuyến và thời điểm tạo snapshot trạng thái. Câu hỏi ngoài phạm vi sẽ nhận câu
trả lời thận trọng từ dữ liệu hiện có. API cục bộ chỉ bind vào IP loopback IPv4
ghi trực tiếp, nhận JSON loopback và kiểm tra Origin/Host.
Khi chọn model run, trợ lý có thể hiển thị GeoJSON ngày cuối của test 2025 thành
bản đồ SVG ngoại tuyến. Bản đồ ghi rõ đây là kết quả hồi cứu, kèm issue time,
cửa sổ 24 giờ, ngưỡng validation và trạng thái integrity; nó không phải forecast hiện tại.

Giao diện cũng có bảng **Trạng thái pipeline ngoại tuyến**. Nút làm mới chỉ đọc
manifest cục bộ của source vintage, candidate, outcome và cycle; cycle mới nhất
hiển thị mode, `offline_only`, trạng thái chặn provider và collection stage để
phân biệt một cycle đã ghi audit với training đã sẵn sàng. Các câu hỏi về
thu thập/lịch poll được trả lời xác định kể cả khi chưa có model run; câu hỏi gợi ý
về lần chạy gần nhất trả lời ngắn gọn trạng thái chặn API, trainer invocation và
blocker của training preflight; nếu cycle dùng `offline_execute`, câu trả lời cũng
nêu audit đã được ghi cục bộ trong khi stage phụ thuộc provider bị bỏ qua. Câu hỏi gợi ý
“Vì sao chưa train?” tách blocker đã lưu trong cycle khỏi tối đa hai thiếu hụt ở lần quét
source readiness hiện tại, có thời điểm quét, rồi cho biết cycle có yêu cầu auto-train hay đã gọi trainer; cờ thiếu hiển thị “chưa ghi”. Báo cáo pipeline tải được
dưới dạng Markdown. Hỏi đáp trạng thái chỉ đọc,
không gọi provider hoặc trainer. Status route rehash các artifact đủ điều kiện đang hiển thị trong giới
hạn 1 MiB/file và 8 MiB/lượt; mismatch bị hạ xuống `unverified`, còn artifact bị
bỏ qua do giới hạn được báo riêng.
Q&A/report theo model vẫn cần một run đã hoàn thành.
Để giữ lượt đọc hữu hạn, bảng quét tối đa 5.000 directory entries, 100 manifest
source/candidate/VIIRS và 500 snapshot outcome trong tối đa 100 archive; mỗi
nhóm hiển thị tối đa 25 mục. Manifest thường tối đa 512 KiB, VIIRS tối đa 8 MiB.
Số `đã quét` và trạng thái tính trên các manifest đọc được trong phạm vi quét
đó; blocker được diễn đạt theo đúng phạm vi, không khẳng định toàn repository
không có dữ liệu.

## Thu thập Gold và huấn luyện hồi cứu

Trên Windows, chạy `CAP_NHAT_TRAIN_CHAY_RUNG.cmd` từ bất kỳ thư mục nào để xem
dry-run. Launcher tự chuyển về thư mục dự án, dùng `.venv` nếu có và giữ nguyên
các cờ được truyền vào. Mặc định không gọi mạng hoặc ghi dữ liệu; phải truyền
`--execute` mới bắt đầu xử lý.

Lệnh mặc định chỉ in kế hoạch, không gọi API hay ghi dữ liệu:

```powershell
.\CAP_NHAT_TRAIN_CHAY_RUNG.cmd
```

Huấn luyện trên một Gold run đã có, không tải dữ liệu:

```powershell
.\CAP_NHAT_TRAIN_CHAY_RUNG.cmd --execute --gold-run-id risk_2022_2025_20261030T183240Z_762904c1
```

Tạo Gold mới từ các nguồn rồi huấn luyện:

```powershell
.\CAP_NHAT_TRAIN_CHAY_RUNG.cmd --execute
```

Rebuild Gold từ nhiều run cache đã xác minh rồi train mà không gửi HTTP:

```powershell
.\CAP_NHAT_TRAIN_CHAY_RUNG.cmd --execute --reuse-source-run-id risk_<run_a>,risk_<run_b> --offline-only --models lr
```

`--offline-only` truyền guard xuống Gold builder; bất kỳ source cache miss nào
cũng kết thúc run trước khi gọi mạng. Tùy chọn này yêu cầu Gold hiện có hoặc ít
nhất một source-cache run. Thay `cache_run_1,cache_run_2` bằng các run ID hiện có;
dry-run sẽ in chính xác command dự kiến.

Lệnh tạo Gold mới cần `FIRMS_MAP_KEY` trong `.env`, có thể tải dữ liệu lớn và
chỉ chạy theo ngày cố định 2022–2025 của builder hiện tại. Artifact, run log,
Parquet và GeoJSON được ghi dưới `data/` trong repository trên ổ D. Script dùng
lock, quality gates, run ID bất biến và chỉ được phép huấn luyện mô hình hồi cứu;
nó không tự publish forecast vận hành. Đánh giá dùng baseline prevalence và
baseline tháng làm trơn, Logistic Regression/Random Forest/XGBoost, calibration,
chọn theo Average Precision trên validation, threshold theo ngân sách trung bình
5% ô/ngày, Recall@5%/20%, kết quả theo tháng/nhóm lịch sử cháy, ablation và
paired weekly-block bootstrap trên test 2025. Spatial-block holdout được báo riêng.

Đã chạy thử nhánh `--execute --gold-run-id` ngoại tuyến ngày 31/10/2026 trên Gold
`risk_2022_2025_20261030T183240Z_762904c1`: orchestrator hoàn tất, chọn XGBoost,
xác minh 8 model artifacts và ghi integrity sidecar. Run mới
`forest_model_wrapper_gold_20261031_01` vẫn là kết quả hồi cứu, không phải forecast
đang vận hành. Chi tiết ở [run manifest](data/wildfire_refresh/refresh_wrapper_gold_20261031_01/run.json)
và [báo cáo model](data/wildfire_risk_models/forest_model_wrapper_gold_20261031_01/report.json).

Ngày 01/11, cache-only full rebuild/train `refresh_offline_cache_e2e_20261101_03`
đã dùng bốn source runs, resolve cả 314/314 source inputs từ verified cache
(313 file entries ghi `reused_from_run_id`, GADM reuse nằm trong region metadata), dựng Gold
3.243.420 ô-ngày rồi train LR. Gold gồm 20 verified outputs; model lineage khớp
Gold và 7 artifacts qua integrity checks. `operational_asof_gate` vẫn fail do
nguồn hồi cứu; run này chứng minh pipeline tái lập từ cache, không phải forecast mới.

`--operational` là cổng riêng: script cần source vintage, `available_at` theo từng
dòng của thời tiết/rừng/địa hình/lịch sử FIRMS không muộn hơn issue time; label
phải khớp đúng khóa ô-thời gian, phân vùng năm và cửa sổ 24 giờ, với settlement
`provider_verified_settled`. Vintage ID và hash file nguồn phải khớp giữa Gold và
source manifest. Gold hiện tại thiếu các bằng chứng này nên chế độ đó dừng trước
bước train. Resume từ chối builder con còn chạy hoặc trạng thái PID không rõ.

Collector vintage thời tiết/FIRMS là prototype có staged coordinator, vẫn chưa tích hợp Gold,
trainer, dashboard hay trợ lý. Dry-run mặc định chỉ đọc Gold run và in kế hoạch:

```powershell
.\.venv\Scripts\python.exe archive_operational_vintages.py --issue-time-utc 2026-11-01T00:00:00Z --run-time-utc 2026-10-31T00:00:00Z
```

Muốn thu thập thật phải thêm `--execute`. Lệnh đó gửi 46 tọa độ thời tiết của
Gold tới Open-Meteo Single Runs và dùng `FIRMS_MAP_KEY` trong `.env` để gọi NASA
FIRMS Data Availability; raw response và Parquet chuẩn hóa được lưu thành run
mới dưới `data/wildfire_refresh/operational_sources/` trên ổ D. Khóa không được
in hoặc ghi vào manifest. Timestamp availability là thời điểm máy nhận response,
không phải thời điểm provider công bố dữ liệu; FIRMS availability chỉ là snapshot
khoảng ngày, không xác nhận nhãn đã settle. Một vintage đơn lẻ không đủ huấn luyện
và collector luôn ghi `training_ready=false`. Cờ thời tiết chỉ có nghĩa dữ liệu
đủ trường và máy nhận trước issue time, không xác minh giờ provider công bố.
Nếu provider trả model echo khác
`ecmwf_ifs`, collector từ chối response; nếu trường echo vắng mặt, ghi rõ chưa
xác minh độc lập. Kiểm thử offline mới nhất: 17 test collector passed, gồm retry giới hạn và một lượt hoàn chỉnh với response provider giả lập; staged coordinator có 13 test riêng. Không có network.
Lượt fetch thử bị chặn ở kết nối mạng trong sandbox; chưa có response thu thập được.

Khi có archive vintage hoàn tất, có thể kiểm tra và dựng bảng ứng viên ngoại
tuyến:

```powershell
.\.venv\Scripts\python.exe build_operational_candidate.py --archive-id "ARCHIVE_ID"
```

Thay ARCHIVE_ID bằng ID của một archive đã hoàn tất.
Mặc định chỉ xác minh hash/lineage và in số hàng dự kiến. Thêm `--write` để lưu
Parquet riêng dưới `data/wildfire_refresh/operational_candidates/`. Bảng ghép
forecast với lưới rừng tĩnh nhưng để nhãn `pending_observation` và
`training_ready=false`; nó không được trainer hiện tại dùng làm dữ liệu huấn
luyện. FIRMS availability chỉ là metadata độ phủ. Repository hiện chỉ có archive
lỗi, chưa có archive provider hoàn tất để dựng candidate thật.

Sau khi có forecast archive hoàn tất và cửa sổ dự báo đã kết thúc, có thể lập kế
hoạch lưu raw FIRMS outcome CSV riêng:

```powershell
.\.venv\Scripts\python.exe archive_operational_outcomes.py --archive-id "ARCHIVE_ID"
```

Lệnh mặc định chỉ kiểm tra archive, bbox, ngày cần truy vấn và fingerprint; thêm
`--execute` mới gọi FIRMS và ghi snapshot bất biến dưới
`data/wildfire_refresh/operational_outcomes/`. Bản ghi lưu response, checksum,
ngày dữ liệu được response đề cập và giờ máy nhận. Nó đồng thời ghi CSV sự kiện
đã lọc vào đúng cửa sổ `[issue_time, issue_time + 24h)` và gắn `grid_id` theo ô
5 km của Gold; bản CSV giữ một dòng mỗi khóa detection FIRMS và manifest ghi rõ
số dòng raw/unique. Khóa dedupe là heuristic của Gold, không phải event ID từ
provider; dùng raw CSV cho FRP/confidence và phân tích số event. Grid assignment
đồng thời kiểm tra điểm bằng polygon vùng nghiên cứu, pixel WorldCover class 10
và forest-fraction threshold của ô Gold; manifest ghi checksum của region, source manifest, các tile raster và request sidecar. Cột `observation_meets_gold_positive_conditions`
chỉ mô tả một detection có thỏa các điều kiện không gian của positive Gold hay
không, không phải nhãn ô-ngày. Đây vẫn chỉ là quan sát FIRMS: không gán nhãn âm
cho response rỗng, không xác minh độ phủ hoặc thời điểm provider chốt dữ liệu,
không sửa candidate và luôn để `training_ready=false`. Request lấy trọn các ngày
UTC giao với cửa sổ; raw rows được giữ nguyên để đối chiếu.

### Lưu inventory swath VIIRS Level-2

`archive_operational_viirs_swaths.py` là stage riêng cho VIIRS Level-2, không
ghép vào FIRMS snapshot. Mặc định lệnh chỉ đọc manifest/Gold đã ghim để lập kế
hoạch ngoại tuyến:

```powershell
.\.venv\Scripts\python.exe archive_operational_viirs_swaths.py --archive-id "ARCHIVE_ID"
```

Chỉ thêm `--execute` sau khi source archive hoàn tất và cửa sổ 24 giờ đã đóng;
lệnh mới tìm granule qua CMR, phân trang toàn bộ inventory theo thời gian và
bbox study region, rồi ghi manifest bất biến dưới
`data/wildfire_refresh/operational_viirs_swaths/` trên ổ D. Bbox chỉ tìm swath
ứng viên, chưa chứng minh có pixel hợp lệ phủ một ô Gold. `--download` yêu cầu
thêm biến môi trường `NASA_EARTHDATA_DOWNLOAD_TOKEN`; giới hạn mặc định là 10
GiB tổng cộng, 1 GiB mỗi granule và chừa 2 GiB dung lượng đĩa. Không đặt token
trong Git hoặc log.

Stage dò VJ114/VJ214 cùng VJ103MODLL/VJ203MODLL làm geolocation candidates, lưu
collection version, granule ID, thời gian, kích thước, URL LAADS và SHA-256 của
artifact đã tải. Quan hệ companion VJ214 hiện chưa được xác minh, nên manifest
luôn ghi `pairing_status=unverified_until_product_metadata_review`. Không có
gridding pixel, coverage/maturity verification, gán nhãn hay huấn luyện; file
thiếu, mây, QA/geolocation không hợp lệ vẫn không thể được coi là nhãn âm.
Trạng thái source hiện có là `failed`, nên chỉ có thể lập plan bị chặn; chưa có
VIIRS inventory hoặc raw granule nào được thu thập.
API dùng theo tài liệu chính thức NASA về [CMR Search](https://cmr.earthdata.nasa.gov/search/site/docs/search/api.html)
và [LAADS API-V2](https://ladsweb.modaps.eosdis.nasa.gov/tools-and-services/api-v2/quick-start-guide/);
trang sản phẩm [VJ114](https://ladsweb.modaps.eosdis.nasa.gov/missions-and-measurements/products/VJ114)
và [VJ214](https://ladsweb.modaps.eosdis.nasa.gov/missions-and-measurements/products/VJ214)
ghi thông tin platform/collection hiện hành.

### Điều phối pipeline vintage theo giai đoạn

`wildfire_operational_pipeline.py` nối collector và candidate builder trong một
lệnh, rồi hỗ trợ lưu outcomes ở lần chạy sau. Mặc định mọi lệnh chỉ lập kế hoạch
hoặc đọc manifest; không có API call hay ghi dữ liệu:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py collect --issue-time-utc 2026-11-03T00:00:00Z --run-time-utc 2026-11-02T18:00:00Z
```

Thêm `--execute` để gọi Open-Meteo/FIRMS availability, lưu archive mới và tự tạo
candidate riêng nếu dữ liệu đến trước issue time, vượt kiểm tra toàn vẹn và
readiness. `--forecast-hours` là tổng horizon kể từ giờ khởi tạo model; cửa sổ
mục tiêu luôn là 24 giờ. Dùng `status` để kiểm checksum lineage:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py status --archive-id "ARCHIVE_ID"
```

Sau khi hết cửa sổ mục tiêu, `outcomes` lập kế hoạch lưu snapshot; thêm `--execute`
mới cho phép poll NASA FIRMS. Worker chờ tối thiểu 60 ngày sau target trước lần
poll đầu, sau đó dùng chung một availability snapshot và poll lại tối đa mỗi 14
ngày. Chỉ gọi Area API khi dải ngày của sản phẩm `VIIRS_NOAA20_SP` phủ mọi ngày
UTC của target; nếu chưa phủ, lệnh trả `waiting_for_standard_processing`, không
tạo outcome snapshot và không gọi Area API. Raw availability response được lưu
bất biến kèm hash dưới `data/wildfire_refresh/operational_outcomes/_availability_checks/`.
Poll lỗi có cooldown 24 giờ; nếu date range vẫn chưa phủ sau 150 ngày, audit đánh
dấu cần người vận hành rà lại. Các khoảng 60/14 ngày là giới hạn tần suất kiểm tra,
không phải bằng chứng maturity.
Lệnh từ chối snapshot lặp lại sau khi đã có outcome; chỉ thêm
`--allow-additional-snapshot` khi cần giữ thêm response bất biến:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py outcomes --archive-id "ARCHIVE_ID"
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py outcomes --archive-id "ARCHIVE_ID" --execute
```

Khoảng ngày NASA chỉ cho phép thử truy vấn; nó không chứng minh response đầy đủ,
thời điểm provider hoàn tất dữ liệu, nhãn âm, hay maturity. Pipeline luôn giữ
`training_ready=false`: outcome observations chưa được chuyển thành nhãn row-level
và trainer chưa nhận schema candidate/outcome. Thu thập hồi cứu rồi train vẫn dùng
`CAP_NHAT_TRAIN_CHAY_RUNG.cmd --execute`; cổng `--operational` tiếp tục yêu cầu
evidence maturity và as-of đầy đủ.

Sau khi có candidate và outcome snapshot đã xác minh, có thể xem kế hoạch nối
observation vào candidate bằng chế độ chỉ đọc:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py evidence --archive-id "ARCHIVE_ID" --snapshot-id "SNAPSHOT_ID"
```

`--execute` ở subcommand `evidence` chỉ ghi một Parquet/manifest cục bộ bất biến;
nó không gọi provider hoặc trainer. Chỉ các observation dương qua đủ Gold spatial
checks được ghi nhận; ô không có observation phù hợp vẫn là unknown, không phải
nhãn âm. Timestamp cần có timezone UTC tường minh. Worker tự đưa evidence còn
thiếu vào chu kỳ sau sau khi outcome đã xác minh. Cặp candidate/outcome provider
thật hiện chưa có, nên chưa tạo artifact evidence thực nghiệm.

### Hợp đồng prospective và preflight huấn luyện

Candidate mới khai báo schema feature cố định trong
`contracts/wildfire_operational_forecast_24h_v1.json`; hợp đồng nhãn riêng ở
`contracts/firms_matured_cell_window_event_24h_v1.json`. Predictor allowlist chỉ
gồm 8 thống kê forecast 24h và 3 thuộc tính tĩnh của Gold; key, tọa độ, lineage,
availability và nhãn bị loại khỏi predictor. Candidate Parquet lưu predictor ở
`float32` và manifest ghim ID/version/hash của hai contract. Hợp đồng nhãn quy
định `positive_settled`, `negative_settled`, `unknown`; thiếu observation luôn là
unknown. Nhãn âm cần maturity và cơ hội quan sát đầy đủ theo từng ô/cửa sổ, không
thể suy ra từ response rỗng hay date range toàn sản phẩm FIRMS.

Có thể chạy preflight ngoại tuyến bất cứ lúc nào:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py training-plan
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py training-plan --archive-id "ARCHIVE_ID"
```

Lệnh chỉ đọc, kiểm contract/schema Parquet, candidate lineage, outcome/evidence
đã xác minh và báo blockers. Nó không ghi dữ liệu, gọi provider, tạo nhãn hay
invoke trainer. Prospective trainer đã nối với planner và worker; chỉ
`--execute --auto-train` mới cho phép fit khi settled-label bundle qua toàn bộ
gate. Nếu planner thấy đúng reservation `reserved` và model run hoàn chỉnh có
manifest/artifact khớp, trạng thái `reconciliation_available` cho phép execute
auto-train chỉ hoàn tất registry, không fit lại. Trạng thái khác vẫn fail-closed.
Registry production chưa được khởi tạo; verifier maturity/observability chưa
được duyệt/pin và settled-label dataset chưa được materialize. Vì vậy hiện tại
`training_ready=false`; positive-observation evidence đơn lẻ không mở gate.
Registry không tự khởi tạo từ preflight hoặc cycle.
Khi nhãn/verifier và policy đã được duyệt, người quản trị mới chạy
`python wildfire_holdout_registry.py initialize-empty` để khởi tạo registry
trên D:. Lệnh này chưa được chạy trong repository hiện tại.

Lệnh `scoring-plan` là preflight riêng cho inference prospective:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py scoring-plan `
  --candidate-id "CANDIDATE_ID" --model-id "MODEL_RUN_ID"
```

Lệnh chỉ đọc. Khi candidate/model tồn tại, nó kiểm tra lại nguồn archive và Gold,
dựng lại candidate để so sánh dữ liệu, xác nhận 11 predictor float32, row-level
UTC/as-of/window/label gates, coverage và hash artifact. Model check gồm manifest,
report, selection lock, toàn bộ artifact cùng completion event của holdout registry.
Model chưa được deserialize; lệnh không tính hoặc ghi score. Policy được kiểm tra
bằng validator đầy đủ của trainer; policy/model thiếu
approval vẫn bị chặn. Hashes xác nhận tính nhất quán với artifact cục bộ, không
phải chữ ký mật mã hoặc xác thực độc lập từ nhà cung cấp.
Lượt chỉ đọc ngày 03/11 trả `blocked`: candidate và model operational không tồn tại,
scorer còn pin v1 trong khi output đòi v2; policy còn `draft_inactive`. Model hồi cứu
không được dùng làm fallback. Exit code 1 thể hiện preflight bị chặn.
[Evidence ban đầu](docs/evidence/offline_scoring_plan_preflight_20261103.json),
[evidence sau audit contract](docs/evidence/offline_scoring_plan_contract_audit_20261103.json),
[evidence theo combined v2](docs/evidence/offline_scoring_plan_combined_contract_20261103.json).

`output-contract-plan` kiểm tra riêng contract output và policy mà không đọc candidate
hay model:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py output-contract-plan
```

Người dùng đã chốt kết hợp thời tiết quan trắc quá khứ với dự báo: feature contract
v2 trong `contracts/wildfire_operational_forecast_24h_v2_combined.json` tách rõ
`[t−24h,t)`, `[t−7d,t)` và forecast `[t,t+24h)`, với 26 predictor cốt lõi.
Đã có `wildfire_combined_v2_features.py`: phép biến đổi DataFrame thuần trong bộ
nhớ, có coverage giờ 90%, gate as-of, provenance thành phần và `insufficient_data`
cho snapshot fire-history đã xác minh nhưng chưa đầy đủ. Transformer kiểm tra row
issue time của forecast, cửa sổ 24 giờ và weather ID theo Gold. `wildfire_combined_v2_sources.py`
và `combined-v2-source-plan` hiện có bounded row scans: tối đa 1.000.000 forecast/
weather rows và 250.000 fire rows; coverage history được đếm theo biến/lưới tại
ngưỡng 22/24 và 152/168 giờ. Fire scan xác minh tọa độ thuộc đúng cell `grid_id`
theo grid EPSG:6933 đã ghim; độ đầy đủ vùng vẫn chưa được chứng minh và không tạo
zero detections từ file rỗng. As-of vẫn `unproven` nếu
thiếu verifier nguồn/đồng hồ độc lập. Forecast verifier yêu cầu provenance theo
từng hàng như transformer; collector hiện chỉ ghi receipt cục bộ, chưa đáp ứng
contract và không được suy diễn publication time hoặc clock attestation từ receipt.
Các scan chưa có bundle thật để chạy; chưa tạo candidate và chưa nối vào trainer/scorer.
Một dòng Gold có sentinel `no_valid_classified_pixel`, nên Gold vẫn
`coverage=incomplete` và null không được đổi thành 0.
Builder/scorer phục vụ hiện hành vẫn dùng v1.
Contract tách trạng thái hiện diện, integrity, as-of và coverage; mapping ô rừng Gold
được ghim theo hash, CRS/phiên bản lưới và thời điểm phát hành bảo thủ.
Các preflight còn `blocked`: ERA5 hiện có chỉ `retrospective_assumed`, forecast
vintage cục bộ `failed` và không có artifact, root historical-weather/fire-history
v2 chưa tồn tại, nhãn mature thiếu, policy chưa
active và revision catalog chưa triển khai. Preflight không đọc forecast input,
load model, tính điểm hoặc ghi operational data.
[Evidence contract](docs/evidence/offline_prediction_output_contract_plan_combined_20261103.json)
· [scoring preflight](docs/evidence/offline_scoring_plan_combined_contract_20261103.json)
· [inventory nguồn kết hợp](docs/evidence/offline_combined_feature_input_inventory_20261103.json)
· [source preflight lịch sử, chỉ quét Gold trước khi bật row scans](docs/evidence/offline_combined_v2_source_plan_20261103.json).

`combined-v2-plan` kiểm tra manifest cục bộ cho Gold, forecast archives, các root
history/candidate/model v2 tách riêng, outcome/evidence và label bundles:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py combined-v2-plan
```

`combined-v2-source-plan` nhận ID nguồn tường minh và kiểm tra manifest, đường dẫn
được giới hạn trong repository, SHA-256/kích thước, metadata và row-level Parquet.
Gold scan đọc tối đa 100.000 dòng, kiểm tra ID duy nhất, grid/version, giá trị tĩnh,
số ô eligible và spatial/weather mapping hash, gồm cell index và grid definition.
Forecast/history scans kiểm tra issue/event windows, duplicate keys, membership theo
Gold, finite values và coverage theo từng biến. Fire scan và feature transformer đã
kiểm tra tọa độ FIRMS chiếu EPSG:4326→EPSG:6933 có ánh xạ đúng `grid_id` theo lưới
Gold đã ghim; snapshot completeness theo toàn vùng/cửa sổ vẫn chưa được chứng minh.
Nguồn as-of vẫn cần verifier độc lập cho publication time hoặc UTC clock. Root history
chưa có và forecast vintage duy nhất thất bại, nên chưa có row-scan results từ bundle
thật; Gold cũng còn một vùng không quan sát được. Lệnh không gọi mạng hay ghi dữ liệu
vận hành. Ví dụ:

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py combined-v2-source-plan `
  --issue-time-utc "2026-11-03T00:00:00Z" `
  --gold-run-id "GOLD_RUN_ID" `
  --forecast-vintage-id "FORECAST_VINTAGE_ID" `
  --historical-weather-bundle-id "WEATHER_BUNDLE_ID" `
  --fire-history-bundle-id "FIRE_BUNDLE_ID"
```

Lệnh hiện hỗ trợ bounded scans cho Gold và các Parquet nguồn đã ghim. File source-plan
evidence được liên kết phía trên là ảnh chụp cũ, chỉ có Gold scan, tạo trước khi bật
row scans; nó không chứng minh forecast/history row scans đã chạy. Hash trong manifest
cục bộ không xác thực nhà cung cấp hoặc chứng minh nguồn đã khả dụng tại issue time.

`wildfire_combined_v2_assembler.build_features_from_local_bundles(...)` là API riêng
để lắp ghép source-to-transform trong bộ nhớ. Nó thu rows trên cùng file handle đã
kiểm tra hash trước/sau lượt scan, đòi callback verifier availability/completeness độc lập, và không ghi candidate, nhãn,
điểm hay dữ liệu vận hành. Callback nhận defensive copies của source plan/proof
context; đối chiếu pin dùng plan gốc để callback không thể tự sửa căn cứ kiểm tra.
Assembler còn so method/timestamp/attestation/coverage với manifest và row-scan
summary khi các khai báo đó có mặt. Các kiểm tra này chỉ bắt mâu thuẫn nội bộ, không
xác thực provider hoặc đồng hồ và không thay thế trusted verifier. Hiện chưa có
verifier callback hay nguồn đạt gate; API không có CLI tích hợp và chưa tạo feature
rows.

`wildfire_combined_v2_candidates.py` bổ sung biên bundle riêng cho candidate v2:
`create_candidate_bundle(...)` mặc định dry-run, kiểm tra contract/hash/snapshot,
schema 26 predictor, lineage, trạng thái hàng và giữ nguyên cả hàng `insufficient_data`.
Chỉ khi caller bật `execute=True` mới ghi Parquet/manifest bất biến vào
`data/wildfire_refresh/operational_candidates_v2`; manifest được công bố cuối cùng
sau artifact. `read_candidate_bundle(...)` kiểm tra lại đường dẫn, contract, hash,
schema và tính nhất quán lineage; manifest chưa ký, reader không đọc lại source
manifests hay xác thực lại provider/clock evidence. Bundle vẫn không có nhãn và luôn
`training_ready=false`.
Module không chứa provider client; verifier callback do caller truyền vào không được
API kiểm soát hay quan sát, nên caller phải chỉ dùng evidence cục bộ. Chưa có nguồn đạt
gate, chưa tạo candidate thật và chưa chạy chức năng ghi/đọc. `ready_row_count` chỉ đếm
hàng có đủ predictor hữu hạn; `status=complete` chỉ có nghĩa artifact đã được ghi, không
có nghĩa model sẵn sàng train. CLI `combined-v2-candidate-audit --candidate-id ...`
chỉ đọc một bundle đã có để xác minh artifact/schema; nó giữ các cổng as-of, train,
score và forecast ở false. Hiện chưa có bundle để chạy lệnh này. Chưa có CLI xây candidate:
assembler vẫn cần verifier cục bộ độc lập, hiện chưa được cấu hình.

```powershell
.\.venv\Scripts\python.exe wildfire_operational_pipeline.py `
  combined-v2-candidate-audit --candidate-id "candidate_v2_REPLACE_WITH_REAL_ID"
```

Thay `candidate_v2_REPLACE_WITH_REAL_ID` bằng ID của bundle thực đã tạo; hiện chưa
có bundle cục bộ để audit.

Đây là inventory giới hạn, chỉ đọc manifest JSON trong checkout; quét tối đa 512 thư
mục, 5.000 entries và 128 manifests, tối đa 1 MiB mỗi manifest và 16 MiB tổng,
rồi fail-closed nếu chạm giới hạn. Các số đếm chỉ mô tả metadata manifest; contract ID
chỉ được so theo ID, không xác minh artifact hash/as-of/maturity hoặc đọc forecast
Parquet, và không tự chọn source để train. Outcome
sau target và positive-only evidence không được coi là FIRMS fire-history trước issue
time. Kết quả hiện `blocked`: ERA5 hồi cứu, vintage forecast lỗi, thiếu history
snapshot/nhãn/candidate/model v2, và pipeline vẫn pin v1.
[Current preflight evidence](docs/evidence/offline_combined_v2_readiness_plan_20261103_post_audit.json).

Không train/score operational từ ERA5 hồi cứu. Để mở gate, cần nguồn lịch sử
thời tiết hourly có bằng chứng `available_at ≤ t` và coverage theo 24/168 mẫu,
forecast đủ đúng 24 mốc giờ liên tục/đủ biến hợp lệ, FIRMS fire-history as-of
snapshot, nhãn settled cùng maturity và negative-opportunity proof; sau đó triển khai
builder/trainer/scorer v2 riêng, giữ v1 cho các model hiện có.

### Thu thập vintage theo lịch trên Windows

`wildfire_operational_cycle.py` là worker cho Task Scheduler. Mặc định worker chỉ
lập kế hoạch và quét archive cục bộ mà không gọi API hoặc ghi operational archive/cycle. Lần chạy đầu launcher có thể tạo thư mục tạm rỗng trên D:. Khi chạy
`--execute`, worker xử lý riêng VIIRS inventory cho tối đa 5 source vintage đã
hoàn tất và đóng target window, không phụ thuộc FIRMS SP gate; CMR inventory đã
hoàn tất được tái sử dụng theo source-manifest hash. Chỉ thêm `--download-viirs`
mới tải raw granules, cần `NASA_EARTHDATA_DOWNLOAD_TOKEN`; các download dùng cap
10 GiB mỗi vintage và giữ lại 2 GiB trống. Snapshot tải lỗi dừng để rà soát, không
được lặp tự động tạo bản tải trùng:

```powershell
.\RUN_WILDFIRE_OPERATIONAL_CYCLE.ps1
.\RUN_WILDFIRE_OPERATIONAL_CYCLE.ps1 -Execute
.\RUN_WILDFIRE_OPERATIONAL_CYCLE.ps1 -OfflineOnly -Execute
.\INSTALL_WILDFIRE_CAPTURE_TASK.ps1
```

Launcher RUN_WILDFIRE_OPERATIONAL_CYCLE.ps1 giữ TEMP/TMP của riêng tiến trình
trong D:\PTDLL\.codex_runtime_tmp; không đổi biến môi trường Windows toàn cục.
Mặc định chỉ dry-run. Chỉ truyền -Execute mới gọi Open-Meteo/NASA và ghi archive.
Nếu đang làm ngoại tuyến, `-OfflineOnly -Execute` chỉ đọc/kiểm tra archive cục bộ,
có thể dựng lại candidate từ source archive đã xác minh, tạo observation evidence
từ outcome đã lưu và ghi cycle audit trên D:. Cờ này bỏ qua thu thập weather,
outcome FIRMS và VIIRS inventory/download; nó không tự train. Chỉ thêm
`-AutoTrain` nếu chủ động muốn chạy fit cục bộ sau khi toàn bộ preflight label,
policy và holdout đều đạt. `-OfflineOnly` không kết hợp với `-DownloadViirs`.
Worker và batch launcher đặt OPENBLAS_NUM_THREADS=1 nếu biến chưa có sẵn; giá trị
OpenBLAS do người vận hành cấu hình trước đó được giữ nguyên.

Worker chọn issue time ít nhất 90 phút sau lúc chạy, làm tròn lên giờ UTC kế
tiếp; run ECMWF IFS được chọn từ chu kỳ 6 giờ đã khởi tạo ít nhất 8 giờ trước.
Đây là tham số khởi đầu cần xác nhận với provider. Sau target 24 giờ, worker chờ
đến lần kiểm tra standard-processing đầu tiên sau 60 ngày; nếu dải ngày chưa phủ,
nó tiếp tục kiểm tra dùng chung mỗi 14 ngày và không gửi Area request. Lỗi poll
được giới hạn một lần mỗi 24 giờ; sau 150 ngày audit yêu cầu review. Sau khi
dải ngày phủ target, worker lưu một outcome snapshot bất biến. Snapshot vẫn không
được xem là settled; task không tự lấy snapshot thứ hai sau khi đã có outcome.
Worker cũng kiểm tra archive trùng issue/run đã hoàn tất để tránh tải lặp khi
chạy lại cùng chu kỳ.

Installer đề xuất lịch 6 giờ, nhưng yêu cầu chọn rõ cadence, issue lead và model
run delay trước khi đăng ký:

```powershell
.\INSTALL_WILDFIRE_CAPTURE_TASK.ps1 -Install -Execute -IntervalHours 6 -IssueLeadMinutes 90 -ModelRunDelayHours 8
```

Thêm `-DownloadViirs` khi đăng ký task nếu muốn tải raw granules; biến token phải
được đặt trong environment mà task chạy. Nếu bỏ tùy chọn này task chỉ lập CMR
inventory, không tải tệp swath. Task chạy dưới tài khoản Windows hiện tại, cần người dùng đăng nhập và máy thức;
nó ghi audit JSON dưới `data/wildfire_refresh/operational_cycles/`. Gỡ task bằng
`-Install` bắt buộc đi cùng `-Execute` vì scheduled run gửi request ra Open-Meteo,
NASA FIRMS và CMR; chạy script không cờ chỉ in kế hoạch ngoại tuyến. `-Unregister`
gỡ task. Task chỉ thu thập và lưu outcome quan sát, **không gán nhãn,
không huấn luyện và không publish forecast**. Chỉ cài lịch sau khi xác nhận
provider/cấu hình phù hợp: worker gửi 46 tọa độ Gold tới Open-Meteo, dùng
`FIRMS_MAP_KEY` từ `.env` cho NASA FIRMS và truy vấn CMR metadata khi có vintage
đến hạn. Lần gọi upstream trước chưa có response thành công.
Training hồi cứu tự động-fetch vẫn là lệnh riêng ở `CAP_NHAT_TRAIN_CHAY_RUNG.cmd`;
không dùng dữ liệu vintage này để train trước khi maturity gate được chứng minh.

## Chẩn đoán threshold theo mùa

`diagnose_wildfire_seasonal_threshold.py` dùng Gold thật để so split retrospective
train 2022/calibration 2023/full-year validation 2024; kiểm tra mỗi ngày đủ 2,220
ô rừng; so fixed probability threshold với danh sách capacity top-5%/top-20% mỗi
ngày. Mặc định chỉ đọc và in kế hoạch, không train, ghi file hay gọi mạng:

```powershell
.\.venv\Scripts\python.exe diagnose_wildfire_seasonal_threshold.py --gold-run-id risk_2022_2025_20261030T183240Z_762904c1 --run-id seasonal_diag_20261101_01
```

Thêm `--execute` để fit LR/RF/XGBoost, bootstrap chênh lệch policy và ghi report
metrics-only dưới `data/wildfire_risk_models/diagnostics/` trên ổ D; không lưu model
hay prediction và không tính metric 2025. Shared Gold loader vẫn đọc/hash 2025 để
kiểm tra integrity. Kết quả 2024 dùng chọn model/ngưỡng nên là selection diagnostics,
không phải đánh giá độc lập; nhãn chưa có settlement/availability as-of đã xác minh,
nên thí nghiệm không chứng minh an toàn vận hành.

Benchmark chỉ đọc nạp, ghép, kiểm tra và hash Gold hiện có; kết quả in ra stdout,
không ghi artifact mới:

```powershell
.\.venv\Scripts\python.exe benchmark_wildfire_gold.py --gold-run-id risk_2022_2025_20261030T183240Z_762904c1
```

Benchmark inference chỉ đọc model đã lưu, xác minh hash, chấm split test thời gian,
đo RSS và so sánh với prediction artifact; kết quả in stdout, không ghi file hay
gọi mạng:

```powershell
.\.venv\Scripts\python.exe benchmark_wildfire_inference.py --gold-run-id risk_2022_2025_20261030T183240Z_762904c1 --model-run-id forest_model_srs03v2_20261031_02
```

Hai benchmark chưa đo publish, tải đồng thời trên dashboard hoặc chạy trên máy
tham chiếu 16 GiB. Chỉ thêm PySpark/Sedona nếu benchmark đầy đủ trên máy tham chiếu
cho thấy Python không đáp ứng giới hạn thời gian hoặc RAM.

Tiếp tục một orchestration run đã lỗi bằng một run ID mới. Gold hoàn chỉnh chỉ
được dùng lại offline khi refresh state cũ có manifest digest và digest đó còn
khớp; nếu thiếu/lệch digest thì run cũ chỉ có thể làm cache nguồn sau khi builder
xác minh request fingerprint/checksum:

```powershell
.\CAP_NHAT_TRAIN_CHAY_RUNG.cmd --execute --resume-from-refresh-run-id refresh_<id>
```

Trước khi train, script xác minh các output được liệt kê trong Gold manifest,
đối chiếu quality với manifest và so manifest digest nếu resume; trước khi đánh dấu
thành công, script xác minh model report, quan hệ Gold ID, artifact evaluation và
prediction được tham chiếu, reproducibility flag, inventory SHA-256 và hash model
chính. Orchestrator ghi hash report/evaluation vào run state và sidecar để trợ lý
ngoại tuyến kiểm tra tính nhất quán trước khi đọc metrics. Các run cũ không bị ghi đè.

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
Sao lưu PostgreSQL, MLflow, Grafana, kèm ba thư mục local wildfire và kiểm tra phục hồi: [BACKUP_RESTORE.md](BACKUP_RESTORE.md). Snapshot system ngày 31/10/2026, PostgreSQL restore cô lập, Grafana SQLite 84 bảng và Grafana khởi động riêng từ bản sao với `/api/health=ok` đều đã pass; S3 restore drill 4 bucket/369 object trên SeaweedFS cô lập cũng đạt; backup chưa lưu offsite.

## Trạng thái dự án

Cập nhật ngày 03/11/2026. Tiến độ quản lý ước tính **78% (sai số chủ quan khoảng ±5 điểm)** theo baseline hiện có; đây không phải điểm môn học. Người dùng xác nhận chưa có rubric chính thức, chỉ làm ngoại tuyến và chỉ thêm PySpark nếu benchmark chứng minh cần.

### Phần đã có bằng chứng

- Gold G3 và mô hình v2 đã hoàn tất theo hướng **hồi cứu**. Run hiện hành có 3,243,420 ô-ngày; model dùng 27 feature. Contract prospective v1 có 11 predictor; contract thiết kế v2 kết hợp có 26 predictor. Model hiện tại chưa tương thích với cả hai để dự báo prospective.
- Trợ lý bản đồ, hỏi đáp và báo cáo có chế độ ngoại tuyến; pipeline có preflight, staging cách ly `staged_unverified` và lệnh chỉ đọc `inspect-staged`.
- Diễn tập API ngoại tuyến trên checkout hiện tại: health/runs, Q&A ngưỡng, report, operations và prediction route đều phản hồi; Q&A nêu `0.0025669192`, `28.80%` và `259/365`. Operations là `offline_read_only`, training `blocked`, forecast `no_operational_model`; prediction chỉ là held-out test hồi cứu và trả `artifact_integrity_verified=false`. Đây chưa phải nghiệm thu giao diện trình duyệt. [Evidence API demo](docs/evidence/offline_assistant_demo_api_current_checkout_20261103T044227Z.json).
- Training gate hiện từ chối khóa JSON trùng, yêu cầu schema version đúng kiểu số nguyên ở các manifest/proof/verifier result, và giới hạn settled-label manifest ở 512 KiB cả khi dò lẫn khi preflight đọc trực tiếp; JSON lồng quá sâu cũng bị chặn theo đường lỗi. Hai agent rà code độc lập. Đây là hardening đã rà tĩnh, chưa chạy test và không mở gate khi thiếu dữ liệu.
- Inventory FIRMS NRT cục bộ gồm 81.401 detection từ 06–08/10/2026. Verifier chỉ đọc dựng lại 41 cột từ CSV Bronze và Gold đã ghim bằng builder hiện hành, rồi đối chiếu đủ 81.401 dòng theo file nguồn và số dòng. Một phép tính độc lập ở mức implementation đọc tọa độ trực tiếp từ byte CSV Bronze và tính lại 12 trường không gian bằng grid/region/raster math riêng; cả 81.401 dòng khớp, với 12 spatial-positive flags trên 6 ô. Đây là kiểm tra chéo cách cài đặt, chưa phải ground truth khoa học hay xác thực nguồn NASA; parity builder coi null và NaN tương đương. Inventory vẫn hồi cứu, không có candidate/source vintage/outcome, không phải nhãn training; provider authenticity, maturity, opportunity và training vẫn false/unverified. [Evidence inventory](docs/evidence/offline_historical_nrt_observation_inventory_20261102.json) · [Evidence verifier](docs/evidence/offline_reference_inventory_verify_20261102.json) · [Manifest](data/wildfire_reference_imports/firms_nrt/firms_nrt_reference_3212b3d2_he_e2e_20261101_03/manifest.json).

### Phần còn mở

**Cập nhật hiện hành 03/11:** Contract v3 tại `contracts/wildfire_operational_forecast_24h_v3_combined.json` dùng 26 predictor, kết hợp weather quan trắc `[t−24h,t)`/`[t−7d,t)` với forecast `[t,t+24h)`, và chỉ cho phép impute train-only ba predictor quan trắc 7 ngày; candidate giữ `insufficient_data`, coverage từng biến, tổng mưa 7 ngày chỉ tạo khi đủ 168 giờ. Feature hash hiện là `78cb662b…3fb4cce`; issue time phải theo lịch hằng ngày 00:00 UTC; validator chung chặn timestamp ngoài lịch tại transformer, source plan, candidate writer/reader, inventory và split verifier. Điều này không chứng minh issue thành công mỗi ngày; cần run-ledger/scheduler evidence. `wildfire_combined_v3_candidate_inventory.py` quét bundle v3 cục bộ ở chế độ chỉ đọc, kiểm tra lại manifest và artifact, giới hạn 2.048 bundle/64 MiB manifest/4 GiB artifact/8 triệu dòng; imputer so inventory nhóm với scan mới và ghi riêng receipt/hash cục bộ. Receipt `computed` chỉ chứng minh tự nhất quán trong thư mục, không phải xác thực nguồn hay đầy đủ cohort; hash này được giữ riêng với `complete_candidate_issue_inventory_sha256` của split verifier. `wildfire_combined_v3_split_purge.py` tính hash membership/purge từ issue groups, cutoff và candidate hashes, còn trạng thái là `computed`. `wildfire_combined_v3_candidate_label_crosswalk.py` kiểm tra hash/JSON/khóa và bind cấu trúc crosswalk với candidate issue/source vintage cục bộ; kết quả vẫn `computed`, source/label/proof/completeness flags false, và không xác nhận hash manifest bundle. Fit/apply chặn nhãn quá cutoff train/calibration/validation; test rows cần explicit `test_label_evaluation_as_of_utc` sau khi test đóng và imputer giữ timestamp đó trong output. Adapter ma trận hiện không chiếu test rows. As-of vẫn là tham số caller, chưa bind vào verifier/evaluation result; không dùng để tuyên bố test metrics hợp lệ. Split verifier code hash còn null; source verifier đã được code/dependency hash-pin nhưng activation chỉ là `local_diagnostic_only`, nên chưa xác thực nguồn/as-of/completeness; settled-label diagnostic verifier cũng được pin `local_diagnostic_only`, chỉ kiểm tra manifest/artifact hashes/crosswalk và không đọc hàng Parquet hay xác minh maturity/opportunity; vì vậy nhãn chưa được xác thực độc lập và cutoff validation còn null. Imputer không chạy source/settlement verifiers và khóa fit/apply đến khi candidate-label adapter được review; caller status/hash chưa đủ làm bằng chứng. Policy/cohort vẫn inactive. Adapter ma trận v3 chỉ chuẩn bị train/calibration/validation sau preflight, chưa nối trainer; preflight nay có gate chẩn đoán fail-closed được hash-pin, nhưng không cấp quyền train/score và trainer v3 vẫn chưa triển khai. Chưa có candidate hoặc nhãn thật, train, score hay dự báo mới. Giữ 78% (±5) như ước tính quản lý; G4 prospective chưa hoàn thành. Các commit chức năng A–F đã push lên `main`, mới nhất là `a359218`. Commit F thêm helper kiểm tra semantics hàng nhãn/proof v3 ở trạng thái `computed_unverified`; helper chưa pin vào cohort hoặc nối vào gate. Gate trainer đã được commit và pin ở chế độ `local_diagnostic_only`, không có quyền train/score. Preflight hiện hành vẫn `blocked`.

- Preflight lịch sử lúc 00:01:20 +07 ngày 03/11 vẫn `blocked`: không có candidate vintage, snapshot outcome/proof hoặc settled-label rows; archive nguồn duy nhất bị lỗi. [Evidence preflight 03/11](docs/evidence/offline_training_plan_preflight_20261103.json).
- Preflight combined v3 mới nhất lúc 13:17:53Z ngày 03/11 chạy bằng `.venv`: `blocked`, 34 blockers; source và settled-label receipt audits đều hợp lệ, source dependencies đã nạp, nhưng candidate/settled-label roots chưa có. Không scan source rows, không đọc label/proof rows; trainer, score, provider, network và writes đều false. Gate trainer là `blocked_diagnostic_only` với 41 lý do chi tiết, quyền train/score vẫn false. [Evidence preflight v3](docs/evidence/offline_combined_v3_training_plan_20261103T131753Z.json).
- [Hướng dẫn bundle ngoại tuyến combined v3](docs/HUONG_DAN_BUNDLE_NGOAI_TUYEN_COMBINED_V3.md) ghi các root, layout, dữ liệu cần có và thứ tự preflight; bundle chưa làm readiness tự mở.
- [Đặc tả nháp model bundle/scoring plan combined v3](docs/THIET_KE_MODEL_BUNDLE_COMBINED_V3.md) tách rõ các pin 26 predictor, lineage, preprocessing, evaluation và threshold; trạng thái vẫn `draft_blocked` vì validation cutoff, threshold-policy ID/schema/hash riêng và medium tier, policy/receipts, bundle thật và trainer/scorer chưa sẵn sàng.
- Contract kết hợp v2 đã thống nhất ở mức thiết kế, transformer 26 predictor, bounded row scanner và API assembler trong bộ nhớ đã có. `wildfire_combined_v2_candidates.py` thêm writer/reader candidate riêng; mặc định dry-run, chưa có nguồn đạt gate nên chưa tạo feature rows hoặc candidate thật. API assembler vẫn cần trusted availability/completeness verifier; chưa có CLI tích hợp. Chưa có bundle lịch sử hourly/FIRMS hay forecast Parquet thành công để chạy scan row-level; forecast hiện có chưa tương thích provenance fields. Mapping tọa độ FIRMS→grid được kiểm tra theo Gold đã ghim, nhưng chưa có FIRMS-history rows để thực thi và completeness vùng/cửa sổ chưa được chứng minh. Trainer/scorer v2 chưa triển khai; không nối candidate này vào runtime v1. Draft [v2 cohort-binding contract](contracts/wildfire_combined_v2_cohort_binding_v1.json) nay định nghĩa bundle layout và crosswalk riêng, giữ nguyên hash của candidate/outcome gốc trong nhãn/proof rồi mới bind sang candidate v2; adapter và trusted verifier vẫn chưa được tích hợp. [Policy đánh giá v2](contracts/operational_wildfire_evaluation_policy_v2.json) đang inactive: tách calibration khỏi validation trong năm 2024, cutoff chưa chốt, ablation dùng feature-contract riêng, và schema 26 cột không impute predictor thiếu; đây là khác biệt chưa duyệt với điều khoản SRS-03 về imputer thời tiết fit trên train, nên policy vẫn inactive. ERA5 là hồi cứu, nhãn maturity chưa có nên chưa thể train/đánh giá/score v2. [Recheck readiness v2 (chỉ dành cho cohort v2 đã superseded)](docs/evidence/offline_combined_v2_current_recheck_20261103T052440Z.json) vẫn blocked; đây không phải preflight hiện hành của hướng v3. API demo hiện đã được rà trên checkout, nhưng browser UI, hash re-verification cho prediction artifact, inference mới, threshold drift và lịch chạy vẫn chưa nghiệm thu.
- `/api/operations` và dashboard có projection metadata read-only để phân biệt model/policy với forecast prospective đang phục vụ; trạng thái vẫn `not_served`, không dùng model hồi cứu fallback. UI chưa được nghiệm thu lại trên browser sau cập nhật.
- Rà soát read-only các thư mục trên D: trong lượt hiện tại: `manual_inbox`, `import_staging`, `operational_candidates`, `operational_outcomes`, `operational_observation_evidence`, `operational_viirs_swaths`, `operational_settled_labels` và `data/wildfire_risk_models/operational` chưa có; `operational_sources` chỉ có một vintage `failed`. Riêng v3, preflight đúng runtime cũng xác nhận `operational_candidates_v3` và `operational_settled_labels_v3` chưa có bundle. Vì vậy chưa có artifact offline để mở cổng dự báo vận hành.
- Đầu vào để hoàn tất G4 và tiến lên G5: (1) bundle lịch sử hourly `[t−24h,t)`/`[t−7d,t)`, forecast 24 giờ `[t,t+24h)` và FIRMS history lưu cục bộ, đã ghim vào Gold mapping 46 điểm; history cần tối thiểu 22/24 và 152/168 finite hourly samples theo từng biến/lưới; mọi record phải qua as-of/provenance gates; (2) outcome sau khi cửa sổ đóng, maturity cùng bằng chứng opportunity/QA cấp ô để phân biệt không quan sát với không có detection; (3) verifier đã review và ghim hash, product guide/QA pins, cùng evaluation policy được kích hoạt với cutoff chronological, class-support floors và threshold policy cụ thể. Sau đó mới chạy preflight, dựng candidate theo 26 predictor, train/evaluate đúng cohort và tích hợp inference prospective có provenance; không dùng model hồi cứu làm fallback forecast mới.
- Chưa nghiệm thu kiểm thử trên checkout ngày 02/11. Bằng chứng full-suite mới nhất được lưu là **390 passed trong 47,61 giây trên 31 file ngày 01/11**, trước các chỉnh sửa ngày 02/11. [Evidence](docs/evidence/full_suite_current_20261101.json).
- `inspect-staged` chưa chạy với gói thật vì thư mục staging chưa có package. Backup offsite và diễn tập demo còn mở. Host snapshot ngày 03/11 có 23,73 GiB RAM, khác máy tham chiếu 16 GiB; [capacity evidence](docs/evidence/offline_host_capacity_snapshot_20261103T0020.json) nên NFR05 chưa nghiệm thu.

Các blocker, trọng số tiến độ và tiêu chí thoát từng mốc được theo dõi trong [báo cáo điều phối](docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md) và [ma trận nghiệm thu](docs/MA_TRAN_VET_NGHIEM_THU_BIG_DATA.md). Không gọi provider, tạo dữ liệu thực nghiệm, train hoặc bật scheduler trong lựa chọn ngoại tuyến hiện tại.
Báo cáo điều phối, source/requirements crosswalk, thiết kế, đánh giá và roadmap: [BAO_CAO_DIEU_PHOI_BIG_DATA.md](docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md).
Ma trận FR/NFR tới test, artifact và phần còn thiếu: [MA_TRAN_VET_NGHIEM_THU_BIG_DATA.md](docs/MA_TRAN_VET_NGHIEM_THU_BIG_DATA.md).
Ngân sách RAM/SLA dự kiến cho máy 16 GiB và ngưỡng quyết định Spark: [KE_HOACH_DUNG_LUONG_16GIB.md](docs/KE_HOACH_DUNG_LUONG_16GIB.md).
Kịch bản trình diễn: [KICH_BAN_DEMO_BIG_DATA.md](docs/KICH_BAN_DEMO_BIG_DATA.md).
Deck báo cáo tiến độ 11 slide, cập nhật preflight và capacity snapshot ngoại tuyến ngày 03/11/2026: [BAO_CAO_TIEN_DO_BIG_DATA_CHAY_RUNG_20261103_v3.pptx](deliverables/BAO_CAO_TIEN_DO_BIG_DATA_CHAY_RUNG_20261103_v3.pptx).

Dashboard dữ liệu: http://127.0.0.1:3000/d/ptdll-history-v1

Dashboard đánh giá hồi cứu: http://127.0.0.1:3000/d/ptdll-evaluation-v1

## Stop services

```bash
docker compose down
```

Do not add `--volumes` unless persistent project data should also be deleted.

Cập nhật ngoại tuyến lúc 11:12Z ngày 01/11/2026 (snapshot trước đối soát identity): mốc full suite trước cập nhật capture identity (09:41Z) đạt 387 passed in 29.21s trên 31 file test, với pytest temp trên D: ([evidence](docs/evidence/full_suite_after_integrity_status_contract_20261101.json)). Hai module collector/catalog đạt 47 focused tests, test trợ lý đạt 58; các kiểm tra dùng fixture/mock, không gọi provider hay train. Chi tiết: `docs/evidence/full_suite_after_integrity_status_contract_20261101.json`, `docs/evidence/capture_identity_index_module_tests_20261101.json` và `docs/evidence/offline_operations_route_contract_20261101.json`. Tại thời điểm snapshot, collector báo `migration_required` và chưa chạy `backfill --execute`. Source và .env.example ưu tiên run G3 `forest_model_srs03v2_20261101_g3_01` hồi cứu trên Gold G3 hiện hành nếu artifact có sẵn; worker dry-run không gọi provider, không train và còn bị chặn do chưa có settled-label bundle. Chi tiết: `docs/evidence/offline_default_run_current_g4_20261101.json`, `docs/evidence/offline_default_run_selection_20261101.json` và `docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md`.

Cập nhật 01/11/2026 11:31Z: đối soát identity ngoại tuyến đã ghi sidecar được ràng buộc với hash manifest và xác minh Gold manifest/weather/grid; manifest nguồn vẫn nguyên trạng `failed`. Backfill cục bộ giữ nguyên source row và đưa capture identity index thành `ready` (1/1). Assistant nhận diện `legacy_core`, liệt kê sidecar hiện có và không còn yêu cầu đối soát trường identity; status web chỉ kiểm tra sidecar/hash manifest, không rehash file Gold lớn ở mỗi request; catalog backfill/reservation vẫn xác minh Gold đầy đủ. Archive vẫn hiển thị `unverified` do manifest cũ có `schema_version=1`. Training tiếp tục `blocked` vì chưa có settled-label bundle; không gọi provider hay trainer. Reviewer xác nhận các guard mới, còn giới hạn file bị ghi đồng thời theo cách giữ nguyên inode/kích thước/mtime trong lúc hash; full test suite chưa chạy lại sau thay đổi này. Bằng chứng: [offline identity reconciliation và backfill](docs/evidence/offline_identity_reconciliation_and_catalog_backfill_20261101.json).

Cập nhật 01/11/2026 12:58Z: process trợ lý hiện tại đã khởi chạy trên `127.0.0.1:18082` bằng checkout D:; log xác nhận `offline-only`, và phiên chạy còn hoạt động khi kiểm tra handle. Không thực hiện provider request hoặc training. Sandbox chặn HTTP loopback; Computer Use dừng trước khi thao tác trang do Cốc Cốc không hỗ trợ URL policy enforcement, nên chưa có bằng chứng endpoint/browser trực quan cho process mới. Evidence: [assistant process start](docs/evidence/offline_assistant_process_start_20261101.json).

Cập nhật 01/11/2026 13:00Z: cycle planner `--offline-only` thấy identity mới `ready` (0 duplicate, 0 legacy ambiguity) cho 46 điểm; provider stage được bỏ qua, không ghi/request. VIIRS có 0 archive đến hạn. Training vẫn bị chặn với 0 candidate/settled rows và thiếu settled-label bundle, maturity/opportunity proof, cùng evaluation split policy. Evidence: [offline cycle sau identity backfill](docs/evidence/offline_cycle_after_identity_backfill_20261101.json).

Installer Task Scheduler nay có cờ `-OfflineOnly` để truyền chế độ suppress provider tới launcher; plan-only xác nhận không ghi hoặc đăng ký task. Task offline-only không thể kết hợp raw VIIRS download; `-AutoTrain` vẫn opt-in riêng. Không cài task trong lượt này. Lịch thu thập provider vẫn cần `-Install -Execute` khi được người vận hành cho phép. Evidence: [offline task installer plan](docs/evidence/offline_task_installer_plan_20261101.json).

Đã chạy `RUN_WILDFIRE_OPERATIONAL_CYCLE.ps1 -OfflineOnly` lúc 13:05Z: cờ đi tới worker, identity `ready` cho 46 điểm, provider stage được bỏ qua, không có write/request; training vẫn `blocked`. [Evidence launcher cycle](docs/evidence/offline_launcher_cycle_20261101.json).

Mốc nghiệm thu offline lúc 11:12Z ngày 01/11/2026: full repository suite đạt 390 passed, 0 failed trên 31 file test; sau đó assistant/catalog focused suite đạt 85 passed. Checkout `127.0.0.1:8080` trả health/runs/operations/web 200; default run G3 có trong 10 run; local LLM chưa chạy nên Q&A/report dùng deterministic fallback. Operations vẫn `offline_read_only`, không gọi provider và hiển thị ba field identity thiếu của source archive đang lỗi. Training-plan lúc đó có 0 candidate, 0 settled bundle, 1 source failed; trainer/provider không được gọi. Scheduled task chưa cài; installer plan-only xác nhận không request hoặc đăng ký tác vụ. Chưa nghiệm thu browser visual trên checkout 8080. Các kết quả này có trước các thay đổi identity/assistant tiếp theo, không phải nghiệm thu hiện tại. Evidence: [full suite](docs/evidence/full_suite_current_20261101.json), [assistant runtime](docs/evidence/offline_assistant_current_checkout_20261101.json), [training/schedule preflight](docs/evidence/offline_training_and_schedule_current_20261101.json), [identity reconciliation draft](docs/evidence/source_capture_identity_reconciliation_draft_20261101.json).
