# Báo cáo BTL IT4931: Nền tảng giám sát thị trường tài chính thời gian thực

> File sinh tự động bằng `python scripts/build_report.py` từ `docs/report/`. Sửa các file chương, không sửa file này.

## Mục lục

- Chương 1. Đặt vấn đề và phạm vi
- Chương 2. Kiến trúc Lambda
- Chương 3. Thu thập dữ liệu và Kafka (A)
- Chương 4. Xử lý thời gian thực: speed layer (B)
- Chương 5. Batch layer và data lake (C)
- Chương 6. Hạ tầng, triển khai và dashboard (D)
- Chương 7. Kết quả phân tích
- Chương 8. Lessons learned
- Chương 9. Demo và kết luận

## Chương 1. Đặt vấn đề và phạm vi

Giá cổ phiếu, vàng, crypto và lợi suất trái phiếu thay đổi từng giây. Người theo dõi thị
trường cần hai thứ cùng lúc:

- **cảnh báo trong vài giây** khi một tài sản biến động bất thường;
- **phân tích lịch sử nhiều tháng**: tài sản nào đi cùng chiều, đi ngược chiều với lợi suất
  trái phiếu Mỹ, đường cong lợi suất có đảo ngược không.

Đề tài xây một nền tảng giám sát thị trường tài chính thời gian thực theo kiến trúc Lambda,
chạy trên Kubernetes, dùng Kafka, Spark (streaming và batch), MinIO (thay HDFS) và Cassandra.

**Phạm vi dữ liệu**

| Nhóm tài sản | Mã | Nguồn | Nhịp |
|---|---|---|---|
| Cổ phiếu và ETF Mỹ | SPY, AAPL, MSFT, NVDA; GLD; TLT/IEF/SHY | Alpaca IEX (WebSocket), Finnhub | Giao dịch trong phiên 21:30–04:00 giờ VN |
| Vàng | GC=F | Yahoo Finance (poll) | 1 phút, trễ sẵn ~10 phút |
| Crypto | BTCUSDT, ETHUSDT | Binance WebSocket | 24/7, 130–170 tin/giây |
| Chỉ số USD | DXY | Yahoo Finance | 1 phút |
| Lợi suất trái phiếu Mỹ | US2Y, US10Y, REAL10Y | Treasury CSV / FRED | Mỗi ngày |

**Ngoài phạm vi:** không đặt lệnh thật, không tư vấn đầu tư; chỉ dùng nguồn miễn phí (feed
IEX của Alpaca chỉ có một phần khối lượng toàn thị trường).

**Yêu cầu đo được** (chi tiết ở `docs/metrics.md`): nến 1 phút có trong Cassandra chậm dưới
khoảng 10 giây; không mất, không đếm trùng giao dịch khi một thành phần chết; batch chạy mỗi
đêm; toàn hệ thống dựng được bằng một lệnh trên một laptop.

## Chương 2. Kiến trúc Lambda

Hệ thống theo kiến trúc Lambda (bài giảng L09), bám PDF *Kiến trúc – Phân công*
(09/11/2026). Một luồng dữ liệu vào Kafka, sau đó tách làm hai:

- **Tầng tốc độ:** độ trễ vài giây.
- **Tầng khối:** chạy mỗi đêm.

Hai tầng gặp nhau ở Cassandra, rồi được hiển thị trên Grafana. Mọi thành phần chạy trên
Kubernetes (minikube).

Nguồn sự thật cho tên topic, schema, đường dẫn, bảng và hạ tầng nằm ở `contracts/`
(`topics.yaml`, `schemas/`, `paths.yaml`, `cassandra.cql`, `infra.yaml`).

### Sơ đồ

```text
 A  Thu thập & Kafka           B  Speed layer              C  Batch layer             D  Hạ tầng & Dashboard

 Binance (crypto 24/7) ─┐
 Alpaca/Finnhub (cổ     │   ┌────────────── Kafka "market" (Strimzi, ns kafka) ──────────────┐
  phiếu, GLD, TLT/IEF/  ├──►│ crypto.trades  stocks.trades  stocks.bars  gold.quotes  fx.dxy │
  SHY)                  │   │ rates.yields   alerts (B ghi)  dead-letter                     │
 Yahoo (GC=F, DXY,      │   └───────┬───────────────────────────────────────┬─────────────────┘
  backfill 1Day)        │           │                                       │ KafkaConnect S3 sink (A)
 Treasury CSV / FRED ───┘           ▼                                       ▼
 Replay 1x..100x              Spark Structured Streaming (B)     MinIO s3a://lake (ns minio)
                              ns spark, SparkApplication         bronze/<topic>/dt=YYYY-MM-DD/
                              nến 1m/5m, VWAP, chỉ báo,                 │  Airflow 01:00 UTC (C)
                              cảnh báo, watermark, checkpoint           ▼  KubernetesExecutor
                              s3a://checkpoints/<job>/          Spark batch (C, ns spark)
                                    │                           silver/ → kiểm tra chất lượng → gold/
                                    │                           ngày, tương quan + lợi suất,
                                    │                           đường cong lợi suất, MLlib KMeans
                                    ▼                                       │
                     ┌──────── Cassandra keyspace market (K8ssandra, ns cassandra) ────────┐
                     │ realtime ← B: ohlcv_1m, ohlcv_5m, indicators_latest, alerts_by_day  │
                     │ batch    ← C: daily_summary, correlation_matrix, yield_curve,       │
                     │              asset_clusters                                         │
                     └──────────────────────────────┬──────────────────────────────────────┘
                                                    ▼
                          market-api (D, ns market) ──Infinity──► Grafana (ns monitoring)
                          Prometheus: kafka-exporter, producer :8001, driver :9108, cAdvisor ─┘
```

Đọc từ trái sang phải. Chữ cái A–D là thành viên phụ trách. Cassandra là điểm gặp nhau
của hai luồng (PDF mục 2).

### Thành phần

| Tầng | Thành phần | Vai | Namespace | Ghi chú |
|---|---|---|---|---|
| Thu thập | Producer Python (Binance, Alpaca, Finnhub, Yahoo, Treasury/FRED, replay, backfill) | A | `market` | Key = `symbol` (`tenor` cho lợi suất); `trade_id` tất định; metric ở cổng 8001 |
| Hàng đợi | Kafka `market` (Strimzi, KRaft, 3.9.0) | D dựng, A dùng | `kafka` | `market-kafka-bootstrap.kafka.svc:9092`; topic sinh từ `contracts/topics.yaml` |
| Đổ về hồ dữ liệu | KafkaConnect `market-connect` + S3 sink | A | `kafka` | Ghi `bronze/<topic>/dt=…` theo `event_time` |
| Tầng tốc độ | Spark Structured Streaming | B | `spark` | Nến 1m/5m, VWAP, chỉ báo, cảnh báo, checkpoint trên MinIO, metric ở cổng 9108 |
| Hồ dữ liệu | MinIO (S3, thay HDFS) | D | `minio` | Bucket `lake`, `checkpoints` |
| Tầng khối | Spark batch + MLlib | C | `spark` | bronze → silver → gold, tương quan, đường cong lợi suất, KMeans |
| Điều phối | Airflow (KubernetesExecutor) | C (DAG), D (cài đặt) | `airflow` | `0 1 * * *` UTC, `dt = {{ ds }}` |
| Phục vụ | Cassandra (K8ssandra `market`, dc1) | D dựng, B/C ghi | `cassandra` | `market-dc1-service.cassandra.svc:9042` |
| Hiển thị | market-api → Grafana (Infinity) | D | `market`, `monitoring` | `DEMO_FALLBACK=false` trên cụm |
| Giám sát | kube-prometheus-stack | D | `monitoring` | Kafka lag, tốc độ Spark, CPU/RAM |

### Ngữ nghĩa dữ liệu

- **Chống trùng ở đầu vào:** producer idempotent (`acks=all`). Gửi lại cùng một sự kiện
  cho ra cùng `trade_id`/`bar_id`. Silver bỏ trùng theo id.
- **Luồng nhanh:**
  - Xử lý theo event time, có watermark.
  - Offset Kafka lưu trong checkpoint `s3a://checkpoints/<job>/` (Spark không commit offset
    vào Kafka).
  - Ghi Cassandra là upsert theo khóa chính, nên chạy lại một micro-batch không tạo dòng
    trùng. Kịch bản kiểm chứng ở `docs/lessons/D-fault-injection.md` (#2).
- **Luồng chậm:** mỗi đêm ghi đè đúng phân vùng `dt` đang xử lý, nên chạy lại DAG cho cùng
  một ngày cho ra cùng kết quả.
- **Hai luồng lệch nhau:** bảng realtime có TTL 7 ngày. Số liệu theo ngày lấy từ batch
  (chính xác hơn, tính lại trên toàn bộ dữ liệu) là con số cuối cùng.
- **Lịch giao dịch khác nhau:**
  - Lịch chuẩn là các ngày SPY giao dịch.
  - Crypto chạy 24/7, nên bỏ các ngày cuối tuần khi join.
  - Lợi suất được forward-fill tối đa 3 ngày vào các ngày thị trường trái phiếu nghỉ riêng.

### Môi trường chạy

| Chế độ | Lệnh | Cần | Dùng khi |
|---|---|---|---|
| Demo local | `make demo`, `make api` | Python | Phát triển logic, không cần Docker |
| Compose dev | `make dev-up && make topics` | Docker, khoảng 6 GB RAM | A/B/C phát triển trên laptop (PDF việc D.4) |
| Compose full | `docker compose -f infra/docker-compose.full.yml up -d` | Khoảng 12–16 GB RAM | Máy không có minikube |
| Kubernetes | `make up` | minikube 6 CPU / 16 GB (MacBook M1 Max) | Cụm chính, demo, đo số liệu |

### Giới hạn đã biết

- Cấu hình dev có 1 broker và 1 node Cassandra, chưa bật auth hay TLS. Cách nâng lên 3
  broker / 3 node có trong `infra/k8s/README.md`.
- Chưa có schema registry: hợp đồng được kiểm bằng JSON Schema và test (`tests/test_contracts.py`).
- Grafana đọc Cassandra qua market-api, vì không có datasource Cassandra chính thức.

**Vì sao chọn các thành phần này**

| Lựa chọn | Lý do |
|---|---|
| Lambda thay vì Kappa | Câu hỏi phân tích cần tính lại trên toàn bộ lịch sử (tương quan 90 ngày, KMeans); speed layer chỉ giữ vài giờ trạng thái |
| MinIO thay HDFS | API S3, một pod, chạy trên laptop; Spark đọc qua `s3a://` giống HDFS |
| Cassandra cho tầng phục vụ | Ghi nhiều, đọc theo khoá `(symbol, day)`; upsert theo khoá chính làm ghi lại idempotent, là nền của exactly-once |
| Kafka KRaft qua Strimzi | Không cần ZooKeeper; topic khai báo bằng CR sinh từ `contracts/topics.yaml` |
| Operator trên Kubernetes | Strimzi, K8ssandra, Spark Operator lo khởi tạo, khởi động lại, nâng cấp |
| Hợp đồng trong `contracts/` | 4 vai code song song từ tuần 1; test so code với hợp đồng |

## Chương 3. Thu thập dữ liệu và Kafka (A)

### 1. Vấn đề

- Bốn nhóm tài sản đến từ nguồn khác nhau, mỗi nguồn một giao thức, một định dạng và một
  nhịp dữ liệu:
  - crypto: Binance WebSocket, 24/7;
  - cổ phiếu Mỹ và ETF GLD/TLT/IEF/SHY: Alpaca IEX WebSocket, chỉ trong phiên;
  - vàng GC=F và chỉ số USD: Yahoo, poll;
  - lợi suất trái phiếu: Treasury CSV hoặc FRED, mỗi ngày một lần.
- B và C cần một định dạng duy nhất từ tuần 1, trước khi có dữ liệu thật.
- Phiên Mỹ diễn ra 21:30–04:00 giờ Việt Nam, nên ban ngày không có dữ liệu sống để demo.
- Kết nối hay rớt, API giới hạn tần suất, và sau khi kết nối lại thì tin bị gửi trùng.

### 2. Giải pháp

| Thành phần | Quyết định | Lý do |
|---|---|---|
| Hợp đồng v2 | 7 topic theo PDF, schema JSON, 20 dòng mẫu mỗi topic, `trade_id` tất định | B/C code song song từ tuần 1 |
| Định tuyến | Topic theo feed, `asset_class` theo tài sản gốc | GLD qua Alpaca nhưng vẫn là "vàng" khi phân tích |
| Key Kafka | `symbol` (lợi suất: `tenor`) | Giữ thứ tự theo từng mã trong một partition |
| Producer | Idempotent, `acks=all`, validate trước khi gửi, có dead-letter | Không mất tin, không âm thầm bỏ tin |
| Mất kết nối | Exponential backoff + jitter; circuit breaker cho REST | Không dội API khi nguồn đang lỗi |
| Trùng tin | Id của sàn + LRU trong tiến trình; silver bỏ trùng lần nữa | Hai lớp bảo vệ |
| Demo ban ngày | Replay 1x–100x từ bronze, `--rebase-time` | Speed layer coi như dữ liệu sống |
| Lịch sử | Backfill nến ngày yfinance nhiều năm vào `stocks.bars` | Tương quan 90 ngày có dữ liệu ngay |
| Lưu thô | Kafka Connect S3 sink → `bronze/<topic>/dt=…/` | C đọc lại toàn bộ mỗi đêm |
| Triển khai | Image `btl/ingest:dev`, Deployment mỗi nguồn, ServiceMonitor | "Chạy 1 giờ liền trên K8s, có số liệu tin/giây" |

### 3. Số liệu

| Chỉ số | Cách đo | Kết quả | Ghi chú |
|---|---|---|---|
| Tin/giây mỗi topic (broker) | `python -m ingest.tools.topic_rates --interval 60 --samples 60` | … | Trong phiên Mỹ và ngoài phiên |
| 4 nguồn chạy 1 giờ liền trên K8s | `kubectl -n market get pods` (restarts), `market_producer_errors_total` | … | Điều kiện "Xong" của PDF |
| % trùng | `ingest.tools.feed_quality` trên dump 1 giờ | … | Trước và sau khi bỏ trùng trong tiến trình |
| % đến muộn (> 30 s) | `ingest.tools.feed_quality --late-after-ms 30000` | … | Chính là phần speed layer phải bỏ qua |
| Độ trễ thu thập p50/p95 (`ingest_time − event_time`) | `feed_quality` | … | |
| Số lần kết nối lại / giờ | `increase(market_producer_reconnects_total[1h])` | … | |
| Số bản ghi vào dead-letter | `market_producer_dead_letter_total` | … | |
| Trần đường publish của 1 pod (không có Kafka) | `python -m ingest.tools.bench_publish --rows 100000` | ~200 nghìn bản ghi/s (đo local, xem metrics) | Producer không phải nút cổ chai khi replay 100x |
| Replay 10x / 100x: tin/giây đạt được | `topic_rates` khi bật `producer-replay` | … | Dùng cho phần "Mở rộng" |

### 4. Bài học

Ghi theo nhật ký `docs/lessons/A-ingest.md`. Đã có sẵn các bài học từ đợt rà soát
12/11/2026:

1. Poll REST mà không có con trỏ thời gian thì "chạy được" nhưng không bao giờ ra dữ liệu
   mới (Alpaca). Mọi poller cần một `start` cursor và một test với server giả.
2. Chỉ test parser thì không phát hiện được lỗi cấu hình hạ tầng. Cấu hình S3 sink thiếu
   khóa bắt buộc nằm im cho đến khi có test so cấu hình với hợp đồng.
3. Tên topic phải nằm ở một nơi duy nhất (`common/contracts.py`). Bản v1 có 3 bộ tên
   topic khác nhau trong code, tài liệu và PDF.
4. …

## Chương 4. Xử lý thời gian thực: speed layer (B)

### 1. Vấn đề

- Giao dịch của bốn nhóm tài sản (crypto 24/7, cổ phiếu/ETF Mỹ trong phiên, vàng GC=F, DXY)
  đến liên tục, có thể sai thứ tự, đến muộn, hoặc bị gửi lại khi producer kết nối lại.
- Dashboard cần nến 1 phút/5 phút, VWAP và chỉ báo chậm dưới ~10 giây; cảnh báo khi giá lệch
  hơn 3 độ lệch chuẩn so với 30 phút trước.
- Job phải chịu được việc pod Spark bị xoá giữa chừng mà không ghi trùng dòng nào.

### 2. Giải pháp

- Spark Structured Streaming đọc 4 topic trade; xử lý theo **event time**, watermark 30 s; bỏ
  trùng bằng `dropDuplicatesWithinWatermark(trade_id)`.
- Hai query (1 phút, 5 phút) ở output mode **update**, trigger 5 s; `foreachBatch` upsert vào
  Cassandra theo khóa chính `((symbol, day), window_start)`. Giải thích vì sao không dùng append:
  `streaming/README.md`.
- `IndicatorState` giữ 60 nến gần nhất mỗi mã qua các batch (nạp lại từ Cassandra khi khởi
  động lại) để tính SMA/EMA/MACD/RSI/z-score; ghi `indicators_latest`, `alerts_by_day` và topic
  `alerts`.
- Checkpoint trên MinIO, SparkApplication với `restartPolicy: Always`, metrics Prometheus cổng 9108.
- Kỹ năng Spark của môn (B phụ trách): streaming (window, watermark, state, update mode,
  checkpoint), aggregation (min_by/max_by, sum, count, VWAP), pandas trên driver cho chỉ báo
  (vai trò của UDF).

### 3. Số liệu

| Chỉ số | Local, nguồn file | Docker, Kafka + Cassandra | minikube (K8s), 2026-12-14 |
|---|---|---|---|
| Độ trễ trade → nến 1m, p95 | 2.10 s | 5.2 s (p50 1.97 s), dữ liệu thật, Mac M1, 2026-12-10 | |
| Độ trễ xấu nhất ước tính | ≈ 9.3 s | nến Yahoo (GC=F, DXY) tới ~11 phút: dữ liệu nguồn trễ sẵn, không phải do Spark | |
| Tốc độ xử lý | ~940 dòng/s (local[2]) | Binance 131–172 tin/s xử lý kịp | Binance live xử lý kịp (nến 1m liên tục trên Grafana) |
| Replay sau khi chết giữa batch | 0 nến trùng/lệch | kill -9 driver: 0 nến thiếu/lệch (48/48), 2026-12-14 | xoá pod driver: 40/40 nến 1m liên tục, không thiếu phút |
| Thời gian phục hồi sau khi driver chết | — | nến mới 16 s sau khi bật lại | Spark Operator dựng driver mới, chạy sau ≈ 5 s |
| Cassandra dừng 30 s / Kafka dừng 30 s | — | 0 nến thiếu/lệch cả hai lần | |

### 4. Bài học

Xem `docs/lessons/B-speed.md`. Tóm tắt:

- Phải đối chiếu cột ghi với CQL bằng test, nếu không lỗi chỉ lộ ra trên cụm.
- Chỉ báo cần trạng thái liên tục; tính trên từng micro-batch là sai về bản chất.
- Muốn đạt "dưới 10 s" thì output mode quan trọng hơn mọi tinh chỉnh khác.
- Watermark 30 s dùng chung cho mọi topic không làm rơi nến vàng/DXY đến trễ ~10 phút: ở
  update mode Spark 3.5 mở lại state cho cửa sổ cũ, ghi nến rồi xoá state ngay
  (`test_delayed_yahoo_quote_is_not_dropped_by_crypto_watermark`). Độ trễ lớn của các nến
  này là do Yahoo, nên đo độ trễ của speed layer phải tách theo nguồn.

## Chương 5. Batch layer và data lake (C)

### 1. Vấn đề

- Luồng realtime (B) chỉ thấy vài phút gần nhất và chấp nhận sai số: dữ liệu đến muộn quá
  watermark bị bỏ, và chỉ báo tính trên cửa sổ ngắn.
- Các câu hỏi phân tích trong PDF cần lịch sử nhiều tháng và **join nhiều nguồn khác lịch**:
  cổ phiếu (ngày giao dịch NYSE), trái phiếu (lịch SIFMA, nghỉ cả Columbus/Veterans Day),
  vàng/DXY (Yahoo), crypto (24/7).
- Dữ liệu thô có lỗi: trùng khi producer kết nối lại, giá âm, high < low, JSON hỏng, FRED
  công bố trễ một ngày và có sửa số.

### 2. Giải pháp

- Mô hình bronze → silver → gold trên MinIO (Parquet, phân vùng `dt` UTC), chạy lại một
  ngày là idempotent nhờ dynamic partition overwrite.
- Silver: luật hợp đồng cho từng dòng (`reject_reason`), bỏ trùng tất định theo
  `trade_id` / `bar_id` / `alert_id` / `(series_id, day)`, thống kê dòng bị loại.
- Cổng chất lượng giữa silver và gold: lỗi thì dừng DAG trước khi gold bị ghi đè.
- Gold bằng Spark:
  - daily theo thứ tự ưu tiên nguồn (nến ngày yfinance > trades > nến phút);
  - lịch chuẩn là các ngày SPY giao dịch, forward-fill lợi suất tối đa 3 ngày;
  - tương quan 90 ngày giữa lợi suất của giá và thay đổi của lợi suất trái phiếu;
  - đường cong lợi suất có spread và cờ đảo ngược.
- MLlib KMeans phân cụm 12 tài sản theo lợi suất, độ biến động và tương quan với 10Y.
- Ghi Cassandra theo đúng `contracts/cassandra.cql` (kiểm tra cột/kiểu bằng test).
- Airflow DAG lúc 01:00 UTC; mỗi bước là một SparkApplication trên Spark Operator.

Kỹ thuật Spark đã dùng (6 nhóm kỹ năng của môn, phần của C):

| Nhóm | Ở đâu |
|---|---|
| Join | lịch chuẩn × chuỗi giá/lợi suất, self-join theo ngày để tính tương quan, join correlation vào features |
| Transformation | `reject_reason` theo luật, `timestamp_millis`, pivot kỳ hạn lợi suất |
| Aggregation / window | `min_by`/`max_by` cho open/close, `lag`, `stddev_samp` trên window 20 dòng, `last(ignorenulls)` để forward-fill, `row_number` để bỏ trùng |
| Hiệu năng | partition pruning theo `dt`, AQE, số shuffle partition, broadcast join, cache |
| MLlib | VectorAssembler + StandardScaler + KMeans + ClusteringEvaluator |

### 3. Số liệu

| Số liệu | Giá trị | Nguồn |
|---|---|---|
| Spark gold so với bản tham chiếu pandas | khớp trong sai số 1e-6 | `batch/tests/test_gold.py` |
| Partition pruning | ×2,4 (local) / … (cụm) | `docs/metrics/C-batch.md` |
| 200 → 8 shuffle partition | ×5,6 (local) / … | như trên |
| AQE với 200 partition | ×2,1 (local) / … | như trên |
| Cache | ×1,8 (local) / … | như trên |
| Broadcast join | ×1,04 (local), SortMergeJoin 7 → 3 / … | như trên |
| Silhouette KMeans | 0,60 (dữ liệu giả lập) / … | log của `train_kmeans` |
| % dòng bronze bị chặn | … | `silver/_stats` |
| DAG chạy thành công 3 đêm liên tiếp | … | Airflow UI |

### 4. Bài học

Xem `docs/lessons/C-batch.md`. Tóm tắt:

- Phải chốt múi giờ của session Spark (UTC); `dt` sai một ngày là hỏng cả lịch.
- Cấu trúc thư mục bronze quyết định cách đọc. Spark không đọc được nhiều
  `<topic>/dt=` trong một lần đọc.
- Mỗi phép tính Spark cần một bản tham chiếu đơn giản để so sánh; cách này bắt được lỗi
  forward-fill và cửa sổ tương quan ngay khi viết.

## Chương 6. Hạ tầng, triển khai và dashboard (D)

### 1. Vấn đề

- Một laptop (MacBook M1 Max 32 GB, chip ARM64) phải chạy cùng lúc Kafka, Cassandra, MinIO,
  Spark streaming và batch, Airflow, Prometheus và Grafana.
- Bốn vai viết code trên bốn nhánh. Phải ghép lại thành một hệ thống chạy được bằng một lệnh,
  vừa trên Docker (demo nhanh), vừa trên Kubernetes (yêu cầu của đề).
- Dashboard dễ hiện số giả mà không ai biết (API trả dữ liệu demo khi Cassandra hỏng).
- Hệ thống phải chịu lỗi: broker, driver Spark, Cassandra có thể chết bất kỳ lúc nào; cần
  chứng minh bằng số liệu, không chỉ bằng lý thuyết.

### 2. Giải pháp và các cách đã thử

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

### 3. Số liệu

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

### 4. Bài học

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

## Chương 7. Kết quả phân tích

| Câu hỏi | Panel | Cách đọc | Kết quả (2026-12-14, cửa sổ 90 ngày) |
|---|---|---|---|
| Cổ phiếu và trái phiếu (SPY với TLT) đi cùng hay ngược chiều? | Ma trận tương quan 90 ngày | Hệ số SPY–TLT: âm = ngược chiều (trái phiếu là nơi trú ẩn), dương = cùng chiều (lạm phát chi phối) | *[chưa đọc: cột SPY, TLT nằm ngoài ảnh chụp]* |
| Đường cong lợi suất có đảo ngược không, từ khi nào? | Lợi suất 2Y, 10Y, spread 10Y−2Y | Spread < 0 là đảo ngược; ghi ngày bắt đầu/kết thúc | Đường cong mới nhất dốc lên (khoảng 4,2 % ở 1M đến 5,3 % ở 30Y): **không đảo ngược** tại 2026-12-14. Lịch sử spread mới có từ ngày cụm chạy, chưa đủ để nói từ khi nào |
| Vàng có ngược chiều lợi suất thực không? | Ma trận tương quan (GLD, GC=F với REAL10Y) | Hệ số âm rõ (< −0,3) xác nhận lý thuyết | *[chưa đọc REAL10Y]*. Đọc được: GC=F–GLD 0,91 (hai cách đo vàng khớp nhau); DXY âm với mọi tài sản đọc được (−0,19 đến −0,41), với GLD là −0,40 |
| Tài sản nào giống nhau về lợi suất/biến động? | Phân cụm KMeans | Cụm nào chứa crypto, cụm nào chứa trái phiếu; silhouette | k = 3: BTCUSDT, ETHUSDT cùng cụm 2 (cột "Biến động" ≈ 0,03); DXY ở cụm 0 (biến động ≈ 0,003). BTC–ETH tương quan 0,86. Cụm của cổ phiếu và trái phiếu *[đọc thêm trên bảng]* |
| Ngày có cảnh báo, tiền chạy về đâu? | Cảnh báo trong ngày + so sánh tài sản | Lấy 2–3 ngày nhiều cảnh báo, so thay đổi SPY, TLT, GLD, DXY cùng ngày | *[chưa làm: cảnh báo mới có từ 2026-12-14]* |

Nguồn số: dashboard trên minikube ngày 2026-12-14 sau `make batch-once` (bronze = backfill
yfinance 3 năm + Binance live). Ô *[...]* là chỗ chưa đọc được từ ảnh chụp, không phải kết quả.

## Chương 8. Lessons learned

Theo 11 mảng của PDF ý tưởng; nhật ký đầy đủ trong `docs/lessons/`. Mỗi bài học có số liệu.

| # | Mảng | Bài học | Số liệu | Vai |
|---|---|---|---|---|
| 1 | Thu thập dữ liệu | Poller REST cần con trỏ thời gian và test với server giả, nếu không "chạy được" mà không ra dữ liệu mới | Đường publish ≈ 204 nghìn bản ghi/s, không phải nút cổ chai | A |
| 2 | Xử lý Spark | Mỗi phép tính Spark cần một bản tham chiếu pandas để so | Gold khớp tham chiếu trong 1e-6 | C |
| 3 | Xử lý luồng | Output mode quan trọng hơn mọi tinh chỉnh khi cần < 10 s; watermark chung không làm rơi nến Yahoo trễ ở update mode | p95 2,1 s (file), 5,2 s (Kafka thật) | B |
| 4 | Lưu trữ | Chốt múi giờ UTC cho session Spark; `dt` sai một ngày hỏng cả lịch | | C |
| 5 | Tích hợp hệ thống | Ghim phiên bản mọi tầng; 2/4 lỗi khi ghép hệ thống do "latest" đổi bên ngoài (image MinIO bị gỡ, Grafana 11 hỏng plugin) | | D |
| 6 | Tối ưu hiệu năng | Giảm shuffle partition và partition pruning cho lợi nhiều nhất trên dữ liệu nhỏ | shuffle 200→8 ×5,6; pruning ×2,4; AQE ×2,1 | C |
| 7 | Giám sát, debug | API phải tự báo nguồn dữ liệu (`X-Data-Source`) để dashboard không hiện số giả | Cassandra chết: API 503 sau ≤ 2 s | D |
| 8 | Mở rộng | *[điền sau khi chạy replay 100x trên cụm]* | | D, A |
| 9 | Chất lượng, kiểm thử | Test so cột ghi với CQL, so cấu hình S3 sink với hợp đồng; lỗi hạ tầng không lộ qua test parser | 243 test tự động | C, D, A, B |
| 10 | Bảo mật, quản trị | Key API chỉ nằm trong `.env` và Secret K8s, không vào git; cấu hình dev chưa bật auth/TLS | | D |
| 11 | Chịu lỗi | Exactly-once = checkpoint + ghi idempotent; để driver chết rồi bật lại an toàn hơn retry trong batch | 3 kịch bản lỗi: 0 nến thiếu, 0 nến đếm trùng | D, B |

## Chương 9. Demo và kết luận

**Demo** theo `docs/demo_script.md` (khoảng 15 phút), trên cụm `make up`. Dự phòng khi cụm
không lên: `make demo-up` (Docker, ~1 phút có nến) và video quay sẵn.

**Đạt được**

- Đường dữ liệu đầy đủ A → B → C → D chạy trên Kubernetes (minikube, MacBook M1 Max) bằng
  `make up`, kiểm bằng 243 test tự động; cụm đủ tải dùng 11,2 GB RAM.
- Speed layer: nến 1 phút p95 5,2 s với dữ liệu thật; exactly-once qua 3 kịch bản lỗi trên
  Docker và xoá driver trên K8s (phục hồi ≈ 5 s, không thiếu nến).
- Batch layer: bronze → silver → gold, tương quan, đường cong lợi suất, KMeans; bảng tối ưu
  trước/sau; cả pipeline trên K8s ≈ 6 phút cho 160 ngày.
- Hai dashboard: thị trường (realtime + batch) và giám sát hệ thống.

**Giới hạn**

- Cấu hình dev 1 broker, 1 node Cassandra, chưa bật auth/TLS.
- Nguồn miễn phí: Yahoo trễ ~10 phút với vàng/DXY; IEX chỉ một phần khối lượng cổ phiếu.
- Một laptop: số liệu thông lượng là của một máy, chưa đo khi mở rộng nhiều node.

**Hướng phát triển:** 3 broker RF3 (README `infra/k8s`), schema registry, query riêng với
watermark dài cho nguồn trễ nếu nâng Spark làm thay đổi cách xử lý dữ liệu muộn.

## Phụ lục

- Runbook: `docs/runbook.md`
- Số liệu đầy đủ: `docs/metrics.md`, `docs/metrics/`
- Nhật ký sự cố: `docs/lessons/`
- Quy trình GitHub và bản đồ nhánh: `docs/github-workflow.md`, `docs/branching.md`
