# Chương D: Hạ tầng, triển khai và dashboard

> Mẫu 4 phần của PDF: vấn đề → giải pháp → số liệu → bài học. Số liệu lấy từ
> `docs/metrics.md` và `docs/lessons/D-fault-injection.md`.

## 1. Vấn đề

- Một laptop (MacBook M1 Max 32 GB, chip ARM64) phải chạy cùng lúc Kafka, Cassandra, MinIO,
  Spark streaming và batch, Airflow, Prometheus và Grafana.
- Bốn vai viết code trên bốn nhánh. Phải ghép lại thành một hệ thống chạy được bằng một lệnh,
  vừa trên Docker (demo nhanh), vừa trên Kubernetes (yêu cầu của đề).
- Dashboard dễ hiện số giả mà không ai biết (API trả dữ liệu demo khi Cassandra hỏng).
- Hệ thống phải chịu lỗi: broker, driver Spark, Cassandra có thể chết bất kỳ lúc nào; cần
  chứng minh bằng số liệu, không chỉ bằng lý thuyết.

## 2. Giải pháp và các cách đã thử

| Thành phần | Quyết định | Phương án đã bỏ và lý do |
|---|---|---|
| Kubernetes | minikube (driver docker), Helm + operator: Strimzi (Kafka KRaft), K8ssandra, Spark Operator, kube-prometheus-stack, Airflow chart | Manifest tự viết cho Kafka/Cassandra (nhánh `feature/D-k8s`): phải tự lo khởi tạo cụm, nâng cấp, sức khoẻ; operator làm sẵn |
| Một lệnh dựng cụm | `make up` (`infra/scripts/up.sh`): kiểm tra RAM → minikube → build image arm64 → operator → CR → chờ sẵn sàng → Airflow → workload của A, B | Build image ở cuối: Helm Airflow `--wait` treo 15 phút vì thiếu image `btl/airflow:dev` |
| Phiên bản | Ghim chart (`helm/versions.env`) và Kubernetes v1.31.4 | Để minikube tự chọn: bản mới (1.37) chưa ai thử với các chart này |
| Image | Multi-arch, build `linux/arm64`; MinIO dùng `pgsty/minio` | `minio/minio`, `minio/mc` đã bị gỡ khỏi Docker Hub (pull lỗi) |
| Demo nhanh | `make demo-up`: Kafka + Cassandra trên Docker, producer, Spark, batch, API, Grafana chạy trên máy | Dựng cả cụm K8s cho mỗi lần demo: 30–45 phút, quá chậm để thử nhanh |
| Phục vụ | FastAPI `market-api` đọc Cassandra; Grafana + plugin Infinity | Grafana đọc Cassandra trực tiếp: không có datasource chính thức |
| Chống số giả | `DEMO_FALLBACK=false` trên cụm, header `X-Data-Source`, ô "Nguồn dữ liệu" trên dashboard | |
| Grafana | 12.1.0 | 11.1 (mặc định của chart) không nạp được Infinity 4.x: panel trống |
| Giám sát | Dashboard "giám sát hệ thống": lag Kafka, tin/giây theo topic, producer lỗi/retry, Spark dòng vào/xử lý, offsets chưa đọc, thời gian micro-batch, độ trễ trade → Cassandra, CPU/RAM theo pod, restart, p95 API | |
| Thử lỗi | Script gây lỗi + kiểm tra exactly-once tự động (`infra/fault_injection/demo/run.sh`) so nến trong Cassandra với nến tính lại từ mọi bản ghi Kafka | Đếm dòng trùng bằng tay: Cassandra upsert theo khoá nên không bao giờ "trùng dòng"; phải so `trade_count` và `volume` |

## 3. Số liệu

| Chỉ số | Kết quả | Ngày, cấu hình |
|---|---|---|
| Kiểm tra manifest không cần cụm | 58 resource hợp lệ (kustomize + kubeconform), 0 lỗi | 2026-12-13, nhánh tích hợp A+B+C+D |
| Test tự động | 243/243 pass (A, B, C, D, contracts) | 2026-12-14, Java 17, Python 3.12 |
| `make demo-up` (replay) | nến 1m có trên API sau ~1 phút; batch C (150 ngày bronze → gold → Cassandra) + KMeans xong sau khoảng 5 phút | 2026-12-14, Linux 4 CPU/15 GB |
| Kill -9 speed layer | 0 nến thiếu, 0 nến lệch `trade_count`/`volume` (48/48 nến 1m, 12/12 nến 5m); nến mới 16 s sau khi bật lại | 2026-12-14, Docker demo |
| Cassandra dừng 30 s | API 503 sau ≤ 2 s, 200 lại sau 54 s; speed layer chết 3 lần, bật lại từ checkpoint; 0 nến thiếu/lệch | như trên |
| Kafka dừng 30 s | 0 bản ghi mất, 0 nến thiếu/lệch; nến mới 6 s sau khi broker lên; speed layer không chết | như trên |
| `make up` trên minikube | Chạy hết 9 bước; ≈ 1 giờ tính cả 4 lần dừng sửa lỗi (lần chạy sạch chưa đo); build + nạp 6 image ≈ 15 phút | 2026-12-14, minikube 6 CPU/16 GB, K8s v1.31.4, MacBook M1 Max |
| RAM/CPU cụm lúc đủ tải | 11,21 GiB/16 GiB (70 %), ≈ 1,77 core | như trên, `docker stats` |
| Xoá driver speed layer trên K8s | driver mới chạy sau ≈ 5 s; 40/40 nến 1m liên tục, không thiếu phút | 2026-12-14 06:05 UTC, như trên |
| Batch một lần (`make batch-once`) | silver 160 ngày 112 s, gold 91 s, Cassandra 61 s, KMeans 71 s (≈ 6 phút) | như trên |
| market-api p95 | 5–20 ms trong tiến trình, chưa gồm mạng/Cassandra; *[đo trên cụm]* | 2026-11-12 |

## 4. Bài học

1. Exactly-once của speed layer đến từ hai thứ đi cùng nhau: checkpoint (offset + state) và
   ghi idempotent (upsert theo khoá `symbol, day, window_start`). Thử lỗi Cassandra cho thấy
   để driver chết rồi bật lại còn an toàn hơn cố retry bên trong batch.
2. Chỉ test tĩnh (kubeconform) không bắt được lỗi thứ tự triển khai (image build sau Helm) và
   lỗi image bị gỡ khỏi registry. Cần chạy thật ít nhất một lần trên máy sạch. Lần chạy thật
   đầu tiên trên Mac (2026-12-14) lộ thêm 5 lỗi mà 243 test không bắt được: script đọc `.env`
   thoát im lặng khi thiếu biến (`set -o pipefail`); Helm 4 từ chối chart Spark Operator vì
   mã sha256 trong index lệch với file release; chart Airflow kẹt khi cài với `--wait` (job
   migrate là hook chạy sau, scheduler lại chờ migrate); plugin S3 10.5.17 gọi hàm Kafka 3.9
   đã bỏ (`Utils.join`); script thử lỗi chờ driver mới khác tên trong khi Spark Operator dùng
   lại tên cũ. Mỗi lỗi đều sửa được trong vài phút khi đọc đúng log.
3. Ghim phiên bản ở mọi tầng (chart, Kubernetes, image Grafana/MinIO). Hai trong bốn lỗi tìm
   thấy khi ghép hệ thống là do "latest" thay đổi bên ngoài nhóm.
4. Có một đường demo nhẹ (Docker, 1 lệnh) bên cạnh đường K8s đầy đủ giúp cả nhóm thử nhanh và
   đo được exactly-once trước khi có cụm.
