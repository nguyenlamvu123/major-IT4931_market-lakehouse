# Số liệu đo đạc

PDF mục 9: "Ghi ngay khi đo vào docs/metrics.md (ngày, cấu hình, kết quả). Cuối kỳ không
phải đo lại." Mỗi dòng gồm **ngày (UTC)**, **cấu hình** (máy, số broker/executor, tốc độ
replay…) và **kết quả**. Số liệu chi tiết của từng vai có thể nằm trong
`docs/metrics/<vai>.md` trên nhánh của vai đó; bảng dưới đây là bản tổng hợp cho báo cáo.

## Chỉ tiêu cần đo (theo thẻ việc trong PDF)

| Vai | Chỉ tiêu | Định nghĩa | Mục tiêu | Lấy số ở đâu |
|---|---|---|---|---|
| A | Thông lượng mỗi topic | tin nhắn/giây vào Kafka | Có số cho cả 4 nguồn | Panel "Tin nhắn vào Kafka / giây theo topic", `market_producer_messages_total` |
| A | Độ ổn định | 4 nguồn chạy 1 giờ liền trên K8s, không lỗi | 0 restart | `market_producer_errors_total`, Pod khởi động lại |
| A | Tin trùng / dead-letter | % bản ghi bị bỏ trùng; số bản ghi vào `dead-letter` | Ghi rõ | `market_producer_duplicates_total`, `market_producer_dead_letter_total` |
| B | Độ trễ end-to-end | từ `event_time` đến khi ghi `ohlcv_1m` (`updated_at - last_event_time`) | dưới ~10 s | Panel "Độ trễ giao dịch → Cassandra" |
| B | Exactly-once | số dòng trùng sau khi xoá driver giữa chừng | 0 | Kịch bản thử lỗi #2 + công cụ đếm của B |
| B | Tốc độ xử lý | dòng xử lý/giây, thời gian micro-batch | Xử lý ≥ dòng vào | `market_speed_*` |
| C | Tối ưu hiệu năng | thời gian job trước/sau: số partition, broadcast join, cache, AQE | Bảng trước/sau | `docs/metrics/C-batch.md` trên nhánh C |
| C | DAG ổn định | 3 đêm liên tiếp chạy thành công | 3/3 | Giao diện Airflow |
| D | Dựng cụm | `make up` trên máy sạch | Thành công, ghi thời gian | Log của `make up` |
| D | Thử lỗi | thời gian phát hiện/phục hồi, message mất/trùng | Ghi đủ 6 kịch bản | `docs/lessons/D-fault-injection.md` |
| D | market-api | p95 độ trễ | dưới 300 ms trên cụm | Panel "market-api: p95" |
| D | Tài nguyên | RAM/CPU toàn cụm lúc đủ tải | Vừa 16 GB của minikube | Panel CPU/RAM theo pod, RAM còn trống |

## Kết quả

### A: Thu thập dữ liệu

| Ngày | Cấu hình | Kết quả |
|---|---|---|
| 2026-11-12 | Laptop, không Kafka (`ingest/tools/bench_publish.py`) | Đường publish (validate + định tuyến + chống trùng) ≈ 204 nghìn bản ghi/s; chi tiết ở `docs/metrics/A-ingest.md` trên nhánh A |
| _chưa đo trên cụm_ | 4 nguồn chạy 1 giờ trên minikube | tin nhắn/giây mỗi topic (`ingest/tools/topic_rates.py`), % trùng/muộn (`feed_quality.py`) |

### B: Speed layer

| Ngày | Cấu hình | Kết quả |
|---|---|---|
| 2026-11-12 | Spark local[2], nguồn file, trigger 5 s (`streaming/tools/local_latency_run.py`) | Độ trễ giao dịch → nến 1m: p50 0,48 s, p95 2,10 s; xấu nhất ước tính ≈ 9,3 s; ~940 dòng/s; chi tiết ở `docs/metrics/B-speed.md` trên nhánh B |
| 2026-12-10 14:42–14:46 UTC | MacBook M1 Max, Docker Kafka + Cassandra, `MODE=live` (Binance, Yahoo, Treasury, Alpaca) | Binance 131–172 tin/s; độ trễ nến 1m p50 1,97 s, p95 5,2 s; max 664 s là nến Yahoo trễ sẵn từ nguồn |
| 2026-12-14 | Docker demo (Linux 4 CPU), replay ×100, `infra/fault_injection/demo/run.sh` | Kill -9 driver, Cassandra dừng 30 s, Kafka dừng 30 s: cả 3 lần 0 nến thiếu, 0 nến lệch `trade_count`/`volume` |
| _chưa đo trên cụm_ | Kafka + Cassandra trên minikube | độ trễ `updated_at - last_event_time`, thời gian phục hồi khi xoá pod driver |

### C: Batch layer

| Ngày | Cấu hình | Kết quả |
|---|---|---|
| 2026-11-12 | Spark local[2], dữ liệu giả lập (`batch/jobs/benchmark.py`) | Partition pruning ×2,44; shuffle 200→8 ×5,60; AQE ×2,09; broadcast ×1,04; cache ×1,83; bảng đầy đủ ở `docs/metrics/C-batch.md` trên nhánh C |

### D: Hạ tầng và dashboard

| Ngày | Cấu hình | Kết quả |
|---|---|---|
| 2026-11-12 | Laptop i5-13400 (16 luồng); không Docker/cluster; Python 3.12 venv | Test của nhánh D xanh (`python -m pytest`); `kustomize build` + kubeconform: 36/37 resource hợp lệ, 1 bỏ qua (K8ssandraCluster chưa có schema công khai) |
| 2026-11-12 | Như trên; market-api ở chế độ demo, gọi trong tiến trình qua TestClient, 200 lần mỗi endpoint | Khởi động nguội (dựng dữ liệu demo) 0,67 s. p50/p95 (ms): ohlcv 5,8/7,5; indicators 4,6/6,1; alerts 4,8/6,1; daily/compare 12,4/20,1; correlation matrix 7,4/20,0; yield-curve 365 ngày 5,9/20,3. Chưa gồm mạng và Cassandra |
| 2026-12-13 | Nhánh tích hợp A+B+C+D, không cụm | kustomize + kubeconform: 58 resource hợp lệ, 0 lỗi |
| 2026-12-14 | Docker demo (Linux 4 CPU/15 GB), `make demo-up` replay | Nến 1m có sau ~1 phút; batch + KMeans xong sau ~5 phút; 243/243 test pass |
| 2026-12-14 | Như trên, thử lỗi | Phát hiện/phục hồi: kill driver → nến mới 16 s sau khi bật lại; Cassandra dừng 30 s → API 503 sau ≤ 2 s, 200 lại sau 54 s; Kafka dừng 30 s → 0 tin mất, nến mới 6 s sau. Chi tiết `docs/lessons/D-fault-injection.md` |
| _chưa đo_ | minikube 6 CPU/16 GB trên MacBook M1 Max | Thời gian `make up` trên máy sạch; RAM toàn cụm lúc đủ tải |
