# Nhật ký thử lỗi (vai D)

PDF việc D.6: "tắt broker Kafka, xoá executor Spark, ghi lại hệ thống phản ứng thế nào".
Kịch bản và lệnh: `infra/fault_injection/README.md`. Ghi ngay khi đo, không để đến cuối kỳ.

## Kịch bản

| # | Sự cố | Lệnh | Quan sát trên Grafana | Phục hồi | Số liệu cần ghi |
|---|---|---|---|---|---|
| 1 | Broker Kafka chết | `infra/fault_injection/k8s/kill_kafka_broker.sh` | Producer: lỗi/kết nối lại; Tin nhắn vào Kafka/giây; Pod khởi động lại | Strimzi tạo lại pod | Thời gian phục hồi; message mất = `market_producer_messages_total` so với số dòng bronze cùng khoảng |
| 2 | Driver Spark bị kill | `APP=speed-layer infra/fault_injection/k8s/kill_spark_driver.sh` | Spark: dòng xử lý/giây, offsets chưa đọc; Độ trễ giao dịch → Cassandra | `restartPolicy: Always` + checkpoint MinIO | Thời gian phục hồi; số dòng trùng trong `ohlcv_1m` (phải = 0) |
| 3 | Executor Spark mất | `APP=speed-layer infra/fault_injection/k8s/kill_spark_executor.sh` | Thời gian micro-batch; CPU theo pod | Driver xin executor mới | Micro-batch dài nhất (ms) |
| 4 | Cassandra chết | `infra/fault_injection/k8s/kill_cassandra.sh` | Ô Nguồn dữ liệu = none (503); market-api p95 | cass-operator dựng lại pod | Thời gian phục hồi; dashboard có tự hồi phục không |
| 5 | MinIO ngừng | `infra/fault_injection/k8s/stop_minio.sh` → `restore.sh` | Kafka consumer lag (`connect-s3-sink-bronze*`) | Bật lại MinIO, Connect tự retry | Lag lớn nhất; thời gian lag về 0; file bronze thiếu hoặc trùng |
| 6 | Replay 100x vượt sức | `SPEED=100 infra/fault_injection/k8s/flood_replay.sh` → `restore.sh` | Tin nhắn vào/giây; Spark vào > xử lý; offsets chưa đọc; RAM | Tăng partition/executor hoặc hạ tốc độ | Throughput tối đa ổn định (msg/s) theo số executor |
| 7 | Máy ngủ, operator mất lease (đã gặp, slide "Sự cố về hệ thống") | — | Pod khởi động lại (operator) | Operator tự khởi động lại; giữ máy thức (`caffeinate -dims`) | Số lần xảy ra; thời gian cụm ổn định lại |

## Kết quả

| Ngày (UTC) | Kịch bản | Cấu hình | Phát hiện sau (s) | Phục hồi sau (s) | Message mất | Dòng trùng | Thao tác tay | Ghi chú |
|---|---|---|---|---|---|---|---|---|
| 2026-12-14 02:43 | #2 Driver Spark bị kill (`kill -9`) | Docker demo, xem dưới | ngay (tiến trình mất) | nến mới sau 16 s kể từ lúc bật lại (46 s kể từ lúc kill, gồm 30 s chờ) | 0 | 0 (48/48 nến 1m, 12/12 nến 5m khớp `trade_count`, `volume`) | không (script đóng vai `restartPolicy`) | `infra/fault_injection/demo/run.sh speed-kill` |
| 2026-12-14 02:51 | #4 Cassandra dừng 30 s | Docker demo | API trả 503 ngay lần thăm dò đầu (2 s) | API 200 lại sau 54 s; nến mới sau 31 s kể từ khi bật Cassandra | 0 | 0 (48/48, 12/12) | không | Speed layer chết 3 lần vì `foreachBatch` ghi Cassandra lỗi, được bật lại, đọc tiếp từ checkpoint. Producer không bị ảnh hưởng |
| 2026-12-14 06:05 | #2 Driver Spark bị xoá (`kill_spark_driver.sh`) | **minikube**, Binance live | pod bị xoá lúc 06:05:25 | driver mới tạo lúc 06:05:29, chạy lúc 06:05:30 (≈ 5 s); SparkApplication `ATTEMPTS` 1 → 2 | chưa đếm | 40/40 nến 1m liên tục 05:31–06:10, không thiếu phút nào | không | Script gốc chờ mãi vì driver mới trùng tên `speed-layer-driver`; đã sửa để so UID |
| 2026-12-14 02:55 | #1 Broker Kafka dừng 30 s | Docker demo | producer log `Disconnected` ngay | nến mới sau 6 s kể từ khi bật Kafka | 0 (560 bản ghi, bằng đúng lần chạy không lỗi cùng thời lượng) | 0 (48/48, 24/24) | không | librdkafka giữ message trong bộ đệm (timeout 300 s > 30 s) rồi gửi lại; speed layer không chết, chỉ chờ |

Cấu hình "Docker demo": `make demo-up` trên máy Linux 4 CPU/15 GB của Claude, 1 broker
`apache/kafka:3.9.0`, `cassandra:4.1`, Spark 3.5.10 `local[*]`, trigger 5 s, watermark 30 s,
replay `contracts/samples` tốc độ 100 (khoảng 3 bản ghi/s, thấp: kiểm tính đúng, không kiểm
tải). Mỗi lần chạy: xoá `ohlcv_1m/5m`, checkpoint mới, so nến trong Cassandra với nến tính
lại từ toàn bộ bản ghi Kafka của lần thử (`streaming.tools.exactly_once_check`). Kịch bản
#3, #5, #6, #7 cần cụm K8s (`make up`), chưa đo. Trên K8s mới đo #2.

## Bài học

Theo mẫu 4 phần: **vấn đề** → **các cách đã thử** → **giải pháp kèm số liệu** → **bài học**.

### 1. Speed layer chết khi Cassandra ngừng

- **Vấn đề:** Cassandra dừng 30 s làm `foreachBatch` ném lỗi, query dừng, driver thoát (3 lần).
- **Cách khác (chưa thử):** bắt lỗi và retry ngay trong `foreachBatch`; giữ được tiến trình
  nhưng micro-batch kéo dài không giới hạn và lỗi bị che khỏi Grafana.
- **Giải pháp:** để driver chết và cho bên ngoài bật lại (K8s: `restartPolicy: Always` của
  SparkApplication, `onFailureRetryInterval: 10`). Offset Kafka chỉ được commit vào checkpoint
  sau khi batch ghi xong, nên batch lỗi được làm lại từ đầu. Số liệu: 0 nến thiếu, 0 nến đếm
  trùng; nến mới 31 s sau khi Cassandra lên lại.
- **Bài học:** exactly-once ở đây = checkpoint (offset + state) + ghi idempotent (upsert theo
  khoá chính `symbol, day, window_start`). Bỏ một trong hai là mất tính chất này.

### 2. Kafka ngừng ngắn không làm mất dữ liệu

- **Vấn đề:** broker dừng 30 s.
- **Giải pháp:** producer `acks=all` + idempotent, bộ đệm librdkafka giữ message tới 300 s.
  Số liệu: 560 bản ghi, bằng lần chạy không lỗi; speed layer không chết, nến mới 6 s sau khi
  broker lên.
- **Bài học:** với 1 broker (cấu hình dev) thì dừng lâu hơn `message.timeout.ms` (300 s) mới
  mất dữ liệu; bản 3 broker RF3 ISR2 (README `infra/k8s`) không có khoảng dừng này.

### 3. Dashboard thấy lỗi Cassandra ngay

- market-api trả 503 từ lần thăm dò đầu (2 s), ô "Nguồn dữ liệu" của dashboard đổi theo; trở
  lại 200 sau 54 s (Cassandra cần khoảng 50 s để nhận kết nối CQL sau khi khởi động).
