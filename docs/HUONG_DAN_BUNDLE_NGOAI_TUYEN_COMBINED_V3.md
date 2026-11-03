# Nạp bundle ngoại tuyến cho wildfire combined v3

Tài liệu này mô tả cách chuẩn bị dữ liệu thật để tiếp tục preflight combined v3. Không tạo dữ liệu mẫu, không gọi provider/API và không tự nâng trạng thái bundle lên `verified`. Đưa bundle vào đúng thư mục chỉ làm cho reader kiểm tra được; chưa đủ để train hoặc tạo dự báo.

## Dữ liệu cần có

Mỗi issue time cần các thành phần có lineage và thời điểm khả dụng rõ ràng:

1. Gold grid rừng/địa hình và mapping grid đã dùng cho cohort.
2. Quan trắc thời tiết theo giờ đủ cho `[t−24h,t)` và `[t−7d,t)`; từng nguồn phải có `available_at_utc <= issue_time_utc`.
3. Forecast vintage cho `[t,t+24h)` được phát hành/khả dụng không muộn hơn issue time. Forecast thiếu hoặc thất bại không được thay bằng số 0 hoặc forecast lấy sau issue time.
4. FIRMS fire-history trước issue time có bằng chứng coverage toàn vùng/cửa sổ. Chỉ được diễn giải số detection bằng 0 khi coverage đầy đủ đã được verifier tin cậy xác nhận.
5. Outcome sau khi target window đóng, kèm nhãn settled, maturity proof, positive observation proof và per-cell opportunity proof. Không có detection hoặc response rỗng không phải nhãn âm; trường hợp thiếu bằng chứng phải giữ `unknown`.

## Thư mục canonical trong repository

Các reader hiện dùng đường dẫn cố định dưới `data/wildfire_refresh`:

```text
operational_sources/<forecast_vintage_id>/
operational_weather_history/<history_bundle_id>/
operational_fire_history/<fire_bundle_id>/
operational_candidates_v3/<candidate_id>/
  manifest.json
  features.parquet
operational_settled_labels/<source_label_bundle_id>/
operational_settled_labels_v3/<bundle_id>/
  manifest.json
  candidate_label_crosswalk.json
  settled_labels.parquet
  maturity_proof_manifest.json
  maturity_proofs.parquet
  opportunity_proofs.parquet
  positive_proofs.parquet
```

Candidate bundle phải theo manifest/schema của writer và reader hiện có; không tự tạo manifest bằng cách đổi hash hoặc sửa lineage. Bundle label v3 giữ nguyên hash/lineage của candidate/outcome nguồn và chỉ bind sang candidate v3 bằng crosswalk theo `(issue_time_utc, source_vintage_id)`. Layout label/proof chính thức nằm trong [cohort binding v3](../contracts/wildfire_combined_v3_cohort_binding_v1.json); semantics nhãn ở [label contract](../contracts/firms_matured_cell_window_event_24h_v1.json).

## Thứ tự tiếp nhận và kiểm tra

1. Giữ bản gốc bundle bất biến; không ghi đè bundle đã có, không đổi nội dung Parquet để khớp hash.
2. Đưa các artifact đã được chuẩn bị vào canonical roots ở trên. Không đưa khóa API, token hoặc thông tin xác thực vào manifest.
3. Chạy preflight ngoại tuyến từ môi trường dự án:

   ```powershell
   .\.venv\Scripts\python.exe -B wildfire_combined_v3_training_plan.py
   ```

   Preflight có thể đọc manifest, kiểm tra candidate artifacts và hash artifact nhãn/proof; settled-label verifier hiện không giải mã Parquet nhãn/proof rows. Lệnh không train, score, gọi mạng hoặc ghi kết quả vận hành. Trạng thái `blocked` được giữ cho đến khi các verifier tin cậy, policy, cutoff và cohort được duyệt.

4. Lưu preflight JSON cùng bundle ID, issue-time range, contract hashes và code revision. Receipt/hash nội bộ chỉ xác nhận tính nhất quán của bytes; không chứng minh provider authenticity, as-of completeness, maturity hay cơ hội quan sát.

## Điều kiện trước khi mở huấn luyện

- Source verifier đã xác nhận as-of availability, issue schedule, vùng và fire-history completeness bằng bằng chứng độc lập.
- Settled-label verifier đã đọc và kiểm tra hàng nhãn/proof theo key `(grid_id, issue_time_utc, source_vintage_id)`, target window, lineage hash và quy tắc positive/negative.
- Nhãn âm có proof cơ hội quan sát toàn cửa sổ 24 giờ ở cấp ô; nhãn muộn bị loại và đếm riêng; `unknown` không chuyển thành âm.
- Crosswalk, split/purge, support lớp/mùa, cutoff validation, policy và cohort đều được duyệt; test chỉ mở sau khi model/ngưỡng đã khóa.

Preflight hiện tại ghi nhận các root candidate và settled-label v3 chưa tồn tại. Vì vậy hướng dẫn này chỉ chuẩn bị đầu vào cho lần tiếp theo; nó không tuyên bố có dataset hay kết quả forecast.
