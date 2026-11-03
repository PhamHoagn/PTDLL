# Kịch bản demo dự án Big Data

- **Thời lượng:** 4–5 phút
- **Chế độ:** chạy cục bộ, ngoại tuyến
- **Model run:** `forest_model_srs03v2_20261101_g3_01`

## Chuẩn bị

1. Đảm bảo thư mục project và model nằm trên ổ D.
2. Trong cửa sổ terminal thứ nhất, chạy `CHAY_AI_WEB.cmd`.
3. Qwen3 local là tùy chọn. `CHAY_AI_LOCAL_MODEL.cmd` tự kiểm tra RAM trước khi tạo key; nếu hiện cảnh báo, giữ mặc định `N` trên máy demo này. Khi model không chạy, ứng dụng vẫn hỏi đáp và lập báo cáo ngoại tuyến bằng fallback xác định.
4. Mở `http://127.0.0.1:8080` trong Edge. Không dùng địa chỉ public hay gửi prompt ra dịch vụ bên ngoài.

Launcher mặc định đã được kiểm tra từ working directory `D:\`: run `refresh_20261031T104132Z_604bb222` trả `dry_run`, exit code 0 và không thay đổi snapshot trong các thư mục Gold/model/refresh.

## Luồng trình bày

| Thời lượng | Thao tác | Điểm cần nói |
|---|---|---|
| 0:00–0:40 | Khởi động web từ checkout hiện hành, rồi xác nhận giao diện tự chọn model run G4 `forest_model_srs03v2_20261101_g3_01` khi artifact có sẵn. Nếu trang còn dùng server cũ, khởi động lại server rồi tải trang lại. | Đây là kết quả đánh giá hồi cứu trên Gold G3 mới, dữ liệu 2022–2025; nhãn là điểm nóng FIRMS trên khu vực có cây phủ, không phải xác nhận cháy thực địa. |
| 0:40–1:20 | Xem bản đồ và chọn một ô | Bản đồ gồm 2.220 ô rừng; màu/ngưỡng được giải thích trong UI. Dữ liệu bản đồ là ngày cuối của test 2025, không phải forecast hiện tại. |
| 1:20–2:10 | Hỏi: “Ngưỡng và tỷ lệ cảnh báo trên test là bao nhiêu?” | Kết quả phải nêu threshold validation khoảng `0.0025669192`, alert fraction trung bình test `28.80%`, và `259/365` ngày vượt 5%. Nêu rõ threshold không được bật làm cảnh báo vận hành. |
| 2:10–3:00 | Bấm tạo báo cáo, rồi tải Markdown | Báo cáo xác định hiển thị AP, Brier, Recall@5%, baseline và paired weekly bootstrap 95% CI. Tệp tải về ghi run ID, chế độ ngoại tuyến và bộ máy tạo báo cáo; đây là cùng run/model, không chạy lại train. |
| 3:00–4:10 | Chọn hai gợi ý “Lần chạy gần nhất có gọi API hay chạy trainer không?” và “Vì sao hệ thống chưa sẵn sàng train vận hành?”, rồi chạy `CAP_NHAT_TRAIN_CHAY_RUNG.cmd` trong terminal | Trả lời phân biệt provider bị chặn, trainer không được gọi và audit cycle đã lưu cục bộ; câu hỏi thứ hai tách blocker đã lưu trong cycle khỏi thiếu hụt source/candidate ở lần quét hiện tại, đồng thời nêu trạng thái auto-train. Lệnh refresh mặc định chỉ in dry-run plan; không thêm `--execute` trong demo. |
| 4:10–4:40 | Kết luận bằng trạng thái gate | Gold hiện thiếu source vintage/maturity để qua operational as-of gate; pipeline dừng trước train operational. Vì vậy chưa công bố live forecast. |

## Câu trả lời mong đợi cho câu hỏi threshold

> Threshold chọn trên validation là `0.0025669192`. Trên test 2025, alert fraction trung bình là `28.80%`; có `259/365` ngày vượt ngưỡng 5%. Vì vậy threshold này chỉ dùng cho nghiên cứu hồi cứu, chưa dùng làm cảnh báo vận hành.

Nếu Qwen3 local phản hồi chậm hoặc không sẵn sàng, app chuyển sang câu trả lời xác định. Khi đó xác nhận trường `engine=deterministic_offline` trên UI/API; không trình bày đó là kết quả sinh bởi model.

## Câu trả lời mong đợi cho trạng thái cycle

Cycle audit gần nhất có `mode=offline_execute` và `provider_calls_suppressed=true`: provider bị chặn, trainer không được gọi, còn training preflight `blocked` vì thiếu settled-label bundle. Audit được ghi cục bộ; cycle này không thu response provider hay huấn luyện model.

Với câu hỏi “Vì sao hệ thống chưa sẵn sàng train vận hành?”, trợ lý lấy blocker và trạng thái auto-train/trainer từ preflight cycle gần nhất. Nếu chưa có cycle audit, câu trả lời phải ghi rõ chưa có preflight lưu để xác nhận.

Snapshot ngoại tuyến sau identity backfill ghi catalog capture-identity index `ready` (1/1); dry-run tiếp theo ghi identity `ready` cho 46 điểm. Provider stages được bỏ qua, không có response mới; training preflight vẫn `blocked` vì chưa có settled-label bundle, candidate vintage đã xác minh hoặc maturity/opportunity proof. Nếu giao diện đang hiển thị cycle cũ, hãy nêu thời điểm của snapshot đó. Không chạy `backfill --execute` trong demo và không khẳng định provider đã thu thập dữ liệu.

## Điều kiện kết thúc demo

- Cả bản đồ, câu trả lời và báo cáo đều chỉ ra đúng model run.
- Câu trả lời threshold có đủ ba facts và nêu hạn chế test.
- Câu hỏi cycle phân biệt rõ provider bị chặn, trainer không chạy và preflight còn blocker.
- Câu hỏi readiness nêu blocker nhãn/policy và thời điểm snapshot; phân biệt capture-identity index `ready` với việc chưa có source vintage/outcome đủ điều kiện. Không gọi dry-run là bằng chứng provider hoặc cho phép migration trong demo.
- Dry-run hiển thị kế hoạch mà không tạo run/data mới.
- Người xem hiểu rõ ứng dụng chạy offline và bản đồ là kết quả test hồi cứu.

## Dữ liệu tham chiếu

- Model report/evaluation: `data/wildfire_risk_models/forest_model_srs03v2_20261101_g3_01/`.
- Run lịch sử trên Gold cũ: `data/wildfire_risk_models/forest_model_srs03v2_20261031_02/`.
- Model/threshold gate và số liệu test: `docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md`.
- Mã ứng dụng: `wildfire_assistant.py`, `web/wildfire_assistant.html`.
- Launcher: `CHAY_AI_WEB.cmd`, `CHAY_AI_LOCAL_MODEL.cmd`, `CAP_NHAT_TRAIN_CHAY_RUNG.cmd`.
- Catalog identity readiness: `docs/evidence/offline_catalog_backfill_review_20261101.json` và `docs/evidence/offline_assistant_catalog_identity_status_20261101.json`.
