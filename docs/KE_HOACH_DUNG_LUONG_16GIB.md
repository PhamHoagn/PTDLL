# Kế hoạch capacity và SLA dự kiến cho máy 16 GiB

**Trạng thái: kế hoạch đề xuất, chưa nghiệm thu trên máy 16 GiB.** Không có SLA chính thức từ giảng viên hoặc chủ thiết bị. Các mốc dưới đây là tiêu chí thử nghiệm ban đầu, không phải kết quả đã đạt.

Snapshot host chỉ đọc ngày 03/11/2026 ghi nhận RAM vật lý 23,73 GiB và ổ D còn 54,63 GiB; đây không phải máy tham chiếu 16 GiB, nên không dùng để nghiệm thu NFR05. Snapshot không chạy workload hoặc benchmark và đồng hồ host chưa được attestation độc lập. [Evidence](evidence/offline_host_capacity_snapshot_20261103T0020.json).

## Số đo đã có

| Workload | Kết quả đã đo | Phạm vi đo |
|---|---:|---|
| Gold read/merge/QC/hash | 3.243.420 rows; 7,386 s; 439.151 rows/s; RSS tăng 1,82 GB (~1,70 GiB) | Python trên host 23,73 GiB; không gồm Compose, Edge hoặc Qwen. |
| Inference held-out | 810.300 rows; 0,489 s; 1.657.267 rows/s; peak Python RSS 1.954.439.168 byte (~1,82 GiB), tăng 1.786.060.800 byte (~1,66 GiB) | Python trên cùng host; batch Parquet, không gồm DB/API. |
| Cache-only refresh + train | Gold 2m41s; train/evaluate 6m41s; tổng 9m23s, LR với 4 workers | 4 verified source runs, 20 Gold outputs và 7 model artifacts hash-verified; retrospective only. |
| Qwen3 + assistant + Edge, một client | peak tổng WorkingSet64 5.900,8 MiB | Host 24.299,9 MiB; một lượt Q&A Edge khoảng 33,1 s. |
| Qwen3 + assistant + Edge, hai client xếp hàng | peak tổng WorkingSet64 6.054,2 MiB; Private Bytes 3.488,8 MiB; free RAM thấp nhất 3.302,8 MiB | Server `-np 1`; hai lượt 32,4 s và 62,5 s; không gồm Grafana/PostgreSQL. Working set cộng tiến trình có thể đếm lặp trang dùng chung. |

Nguồn phép đo là `docs/BAO_CAO_DIEU_PHOI_BIG_DATA.md`, output lưu dưới `.codex_*_20261031/` và [run manifest cache-only](../data/wildfire_refresh/refresh_offline_cache_e2e_20261101_03/run.json). Số đo Qwen dùng workload thật trên Gold/report hiện có, không tạo dataset thực nghiệm mới. Đây chưa phải so sánh Python/Spark hoặc phép đo trên máy 16 GiB.

## Ngân sách RAM đề xuất

| Thành phần trên máy 16 GiB | Ngân sách ban đầu | Cách nghiệm thu |
|---|---:|---|
| Windows và tiến trình nền | 4 GiB reserve | Đo `Available MBytes` trước và trong tải; đây là giả định lập kế hoạch, chưa đo trên máy tham chiếu. |
| PostgreSQL/Timescale, SeaweedFS, MLflow, Grafana và Docker | tối đa 4 GiB | Đo tổng process/container memory khi đủ bốn service healthy; hiện chưa có số đo đồng thời với Qwen. |
| Qwen3 + assistant + một Edge client | mục tiêu tối đa 6 GiB | Đo toàn bộ cây process, committed/private bytes và available memory; quan sát cũ 5.91 GiB trên host khác chỉ là đường cơ sở. |
| Headroom | tối thiểu 2 GiB | Yêu cầu còn ít nhất 2 GiB `Available MBytes` ở peak; không paging kéo dài, không process bị kill. |
| **Tổng** | **16 GiB** | **Ngân sách dự kiến; từng hạng mục phải được đo cùng một lượt để xác nhận.** |

Ngưỡng 6 GiB cho assistant chỉ cách số đo hai client khoảng 90 MiB; vì vậy hiện được xem là **sát ngưỡng**, chưa chứng minh an toàn trên 16 GiB. Nếu full stack khiến available memory xuống dưới 2 GiB, giữ local Qwen tắt trong batch training hoặc giảm model/context rồi đo lại. Không bật concurrent training và inference chỉ dựa trên từng benchmark tách rời.

## SLA ứng dụng thử nghiệm

Đây là ngưỡng đề xuất để chạy trên máy tham chiếu, không phải SLA đã thống nhất:

- Q&A local, một client: p95 ≤ 45 giây trên 10 câu hỗ trợ; chạy ba vòng và giữ transcript đã khử thông tin nhạy cảm.
- Hai client đồng thời: server có thể xếp hàng một request; Q&A thứ hai ≤ 75 giây, không timeout hoặc trả lời thiếu facts bắt buộc.
- Báo cáo local: p95 ≤ 90 giây cho một report; report xác định ngoại tuyến phải còn dùng được khi llama-server tắt.
- Peak toàn máy ≤ 14 GiB committed/working-set accounting đã thống nhất trong phép đo, đồng thời còn ≥ 2 GiB Available RAM. Báo riêng working set, private/commit và Available RAM; không cộng working set như thể không có shared pages.
- Cache-only refresh trên Gold 3,24M rows: tổng build + train ≤ 15 phút; Gold read/merge/QC throughput ≥ 300k rows/s và inference ≥ 1M rows/s. Đây là guardrail cho máy tham chiếu; phép đo hiện có vượt throughput floor nhưng chưa chạy trên máy 16 GiB.

## Protocol nghiệm thu trên máy tham chiếu

1. Ghi cấu hình CPU/RAM, Windows, Docker limits, nhiệt độ/nguồn điện và trạng thái paging; đo idle baseline sau khi bốn Compose service healthy.
2. Chạy riêng cache-only Gold build, inference và train; ghi thời gian, peak process/container memory, available memory, throughput và hashes.
3. Bật Qwen3 local, assistant và Edge; đo cold-start, warm single-client Q&A, report và hai client xếp hàng. Lặp 10 prompt thật từ report đã lưu, không dùng fixture để tuyên bố chất lượng thực nghiệm.
4. Thử batch và Qwen lần lượt trước. Chỉ đo chạy đồng thời khi lượt riêng đạt ngưỡng RAM; dừng nếu available RAM <2 GiB hoặc paging kéo dài.
5. Đối chiếu artifact/hashes và xác nhận UI vẫn hiện `mode=offline`; không gửi request ra Internet.

## Quyết định về Spark

Chưa thêm PySpark. Gold ETL và inference Python đã vượt guardrail throughput ở host hiện tại. Chỉ mở một benchmark Spark riêng nếu phép đo trên máy 16 GiB khiến peak vượt 14 GiB, available RAM dưới 2 GiB, ETL vượt 15 phút, hoặc có rubric chính thức bắt buộc xử lý phân tán. Khi đó phải so kết quả/hashes và tính cả chi phí khởi động/chuyển định dạng Spark.

**NFR05 vẫn chưa đạt hoàn toàn** cho đến khi có số đo đồng thời trên máy 16 GiB. Kế hoạch này chỉ định nghĩa phép nghiệm thu; nó không được tính là benchmark pass.
