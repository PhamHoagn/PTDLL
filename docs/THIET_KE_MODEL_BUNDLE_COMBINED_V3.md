# Đặc tả nháp model bundle và scoring plan combined v3

**Trạng thái:** `draft_blocked`. Tài liệu này không phê duyệt training/scoring, không đổi policy/cohort contract và không cho phép dùng model hồi cứu v1 thay cho v3.

## 1. Mục tiêu

Định nghĩa metadata cần có để ghép một candidate combined v3 với đúng model, phép hiệu chỉnh, ngưỡng và bằng chứng đánh giá trước khi triển khai scorer 26 predictor. Scoring preflight phải fail-closed nếu thiếu bất kỳ pin nào. Nó không deserialize model, đọc test label/proof rows, tính score, ghi prediction hay gọi provider; verifier có thể đọc artifact bytes chỉ để xác minh hash.

## 2. Hiện trạng đã xác minh

- Feature contract combined v3 định nghĩa 26 predictor theo thứ tự cố định và dtype `float32`; contract vẫn ở `design_only` (`contracts/wildfire_operational_forecast_24h_v3_combined.json`).
- Candidate builder hiện giữ candidate không nhãn, ghi feature contract ID/SHA, ordered predictor columns, issue/target window, snapshot lineage, artifact hash và row/data-status counts (`wildfire_combined_v2_candidates.py`). Manifest tự khai các giá trị này; cần receipt verifier độc lập trước khi coi là bằng chứng nguồn.
- Trainer/scorer đang dùng contract v1 và 11 predictor. Trainer v1 lưu estimator/calibrator cùng `feature_columns` trong `model.joblib`, predictor list và metrics trong report, rồi pin artifact sizes/SHA trong manifest (`train_operational_wildfire_model.py`). Không được nhận bundle v1 làm model v3.
- V3 training plan chủ yếu kiểm tra readiness nguồn, nhãn, split, đồng thời audit contract/inventory/crosswalk và trainer gate; nó vẫn trả `scoring_ready=false` và chưa nhận model bundle v3 (`wildfire_combined_v3_training_plan.py`). Scorer v1 từ chối feature-contract ID combined do runtime chưa hỗ trợ (`wildfire_operational_scoring.py`).
- Evaluation policy v3 còn `draft_inactive`; `validation_start_utc` chưa đóng băng; training/scoring/operational flags đều false (`contracts/operational_wildfire_evaluation_policy_v3.json`). Evaluation policy v3 đã có quy tắc chọn threshold, nhưng threshold-policy artifact hiện có thuộc v1 và không thể tái sử dụng cho v3.

## 3. Trường manifest v3 đề xuất

Các trường dưới đây là yêu cầu cho thiết kế; tên key và canonical hash chưa được chốt. Không tạo giá trị giả để lấp manifest.

| Nhóm | Nội dung cần bind | Trạng thái |
|---|---|---|
| Identity/lifecycle | model run ID, model version, bundle schema version; SRS-03 §6 OP-01 lifecycle `candidate | approved | retired`; bundle completeness, training readiness và operational approval là các trạng thái riêng | ID/schema cần chốt; lifecycle/approval evidence chưa có |
| Feature | feature contract ID+SHA, đúng 26 predictor theo thứ tự, dtype/schema, feature snapshot/build receipt | 26 cột và `float32` đã chốt; quy tắc hash schema cần chốt |
| Label/cohort | label contract ID+SHA, cohort binding ID+SHA; outcome manifest/artifact-set; issue→snapshot mapping; candidate inventory/verifier; crosswalk; source/settled-label/proof verifier receipts; canonical split-membership/purge hashes; test-label evaluation-as-of sau khi test đóng | các pin có trong cohort contract nhưng verifier/receipts chưa đạt `verified`; test as-of phải đến từ verifier tin cậy, không phải caller claim |
| Evaluation policy | policy ID+SHA, evaluation generation, frozen cutoff UTC, issue-time split membership và purge hashes | chưa active; `validation_start_utc=null` |
| Model | family, selected parameters, seed, training key/payload, row-order hash, model artifact bytes+SHA | LR/RF bắt buộc, XGBoost tùy chọn, seed 42; exact params/serializer chưa chốt |
| Preprocessing/calibration | train-only weather imputer artifact/code/fit partition/fit-row-key hash/support/strategy; fit period, per-feature imputed counts, trusted-input-bindings hash, partition-membership/purge hashes, inventory/verifier pins và processed-matrix hash; calibration artifact, method, partition và support | imputer chỉ áp dụng cho 3 aggregate weather 7 ngày; sigmoid và minimum support trong draft policy, chưa active |
| Threshold | versioned policy ID+SHA/artifact, evaluation generation, selection method, selected threshold value/support | policy v3 đã quy định chọn trên validation để tối đa recall dưới mean daily alert fraction ≤5%, tie chọn threshold cao; chưa có threshold-policy ID/schema/hash artifact riêng; medium tier chưa được quyết định |
| Evaluation report | report artifact bytes+SHA, holdout completion receipt, AP, precision/recall/F1, confusion matrix, Recall@5%, mean daily alert fraction, support/coverage theo tháng và mùa, baselines, weather variants trên cùng eligible examples/splits và fire-history ablation; Brier score + reliability diagram khi calibrated/probability output bật | metric set có trong draft policy/SRS; chưa có model/evidence. Calibration cần ≥20 positive/negative rows và ≥5 issue times mỗi lớp; validation selection cần ≥100 rows và ≥10 issue times mỗi lớp; heldout cần ≥100 positive/negative rows, ≥30 issue times, ≥10 issue times mỗi lớp và ≥5 issue times/lớp/mùa wet+dry. Thiếu support thì chỉ exploratory, không chọn model/threshold/claim acceptance |
| Reproducibility | code revision/dirty-tree hash, per-file hashes, dependency snapshot, Python/packages, OS/build/architecture, BLAS/OpenMP, thread settings và CPU count | các giá trị runtime phải được lưu theo cohort contract; chưa có v3 trainer |
| Artifact inventory | allowlisted relative paths cùng bytes+SHA cho source, candidate, model, imputer, calibration, threshold và evaluation artifacts; detached manifest digest do verifier tính | loại artifact/hash-byte requirements đã chốt; filename/serialization còn chờ trainer design; không tự chứa manifest hash trong chính manifest |

Lineage theo từng issue, gồm issue→snapshot mapping và split membership, nên để trong artifact riêng đã pin bằng SHA, không nhúng toàn bộ row/key list vào manifest. Manifest digest là detached verifier result để tránh hash tự tham chiếu. Manifest và report không được chứa raw row values hoặc credentials.

## 4. Hợp đồng hành vi của `combined-v3-scoring-plan`

Preflight tương lai phải:

1. Nhận một `model_id` tường minh; không tự chọn `latest`, không fallback sang `operational` v1.
2. Xác thực feature contract ID/SHA, thứ tự đủ 26 predictor và dtype/schema; so khớp candidate manifest, model manifest, report và output contract.
3. Xác thực artifact inventory, kích thước và SHA bằng verifier đã pin; candidate manifest tự khai không đủ để cấp quyền. Hash source/candidate/model/calibration/threshold/evaluation artifacts phải khớp inventory/receipt gốc.
4. Kiểm tra evaluation/threshold policy ID+SHA, holdout/evaluation receipt và lifecycle approval. Không tự chạy lại threshold search hoặc mở test labels mỗi lần score.
5. Trả `blocked` nếu thiếu candidate/model, policy chưa active, receipt chưa verified, schema/lineage không khớp hoặc output runtime chưa implement. Nếu validation support thấp hoặc không có threshold hữu ích, không chọn model/ngưỡng và giữ risk categories unpublished.
6. Không deserialize model, đọc label/proof/test rows, fit preprocessing, tính điểm, ghi/publish bundle hoặc gọi network. Ngay cả khi preflight đạt, `execution_disabled=true` cho đến khi scorer riêng được review và cấp quyền.

`wildfire_prediction_output_v1` chỉ là nguồn tham khảo cho danh sách trường; nó đã pin feature contract combined-v3 ID/SHA nhưng vẫn tham chiếu threshold policy v1 gắn với evaluation policy v1. Chữ `v1` là phiên bản output schema, không phải feature version. Scoring v3 cần output/threshold contract đã version riêng, gắn evaluation policy v3 đang được duyệt. Output hiện buộc scored rows có risk level `low/medium/high`, còn v3 policy yêu cầu không công bố categories khi không có threshold hữu ích; contract mới phải giải quyết mâu thuẫn này trước khi `ready`.

## 5. Quyết định còn thiếu

- Freeze `validation_start_utc` trước mọi model comparison; không tự suy ra calibration/validation boundary.
- Tạo threshold-policy ID/schema/hash artifact riêng theo quy tắc validation đã có, và quyết định medium threshold/risk-level mapping. Ngân sách mean daily alert tối đa 5% không phải hard cap 5% ở từng issue time. Hiện output contract đòi `low/medium/high`, trong khi v3 policy cấm công bố categories khi không có ngưỡng hữu ích.
- Chốt model packaging/serialization, calibration interface và artifact names sau khi thiết kế trainer; không mặc định dùng `joblib` hoặc API `predict_proba` của v1.
- Chốt lifecycle/approval evidence cho operational serving; `training_ready` không đồng nghĩa `approved_for_operational_use`.
- Cung cấp bundle dữ liệu offline đã xác minh. ERA5 lịch sử cục bộ có tồn tại nhưng là `retrospective_assumed`/`operational_usable=false`; operational weather-as-of, forecast vintage đủ chuẩn và fire-history chưa có bundle được xác minh. Direct path check cho thấy canonical candidate-v3 và settled-label-v3 roots vắng mặt; inventory chưa có bundle được xác minh. Runtime/training plan chưa định nghĩa model bundle v3 và chưa có model v3 để preflight.

## 6. Điều kiện chuyển khỏi draft

Chỉ nâng schema/preflight sau khi các boundary ở mục 5 được chốt, policy và cohort được review/approve riêng, verifier receipts có trạng thái hợp lệ, và implementation được technical review. Khi đó mới tạo model bundle từ dữ liệu thật, chạy temporal evaluation và xác minh scoring trên forecast vintage; không dùng synthetic/placeholder data làm bằng chứng.
