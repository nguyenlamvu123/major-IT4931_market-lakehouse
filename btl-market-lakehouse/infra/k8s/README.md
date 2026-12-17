# Kubernetes (vai D)

Triển khai đầy đủ theo PDF *Kiến trúc – Phân công*: minikube trên máy nhóm trưởng (MacBook
M1 Max, khoảng 16 GB cho cụm), các operator Strimzi, K8ssandra, Spark Operator, Airflow,
cùng Prometheus/Grafana. Tên namespace, service, secret và image được chốt trong
`contracts/infra.yaml`.

```bash
make up        # dựng toàn bộ trên máy sạch (infra/scripts/up.sh)
make status    # pod/CR theo namespace
make down      # gỡ toàn bộ
```

## Lần đầu trên Mac M1 (32 GB)

1. Docker Desktop > Settings > Resources: Memory 20 GB, CPUs 8, Disk 100 GB. **Không** bật
   "Enable Kubernetes" của Docker Desktop (minikube tự dựng cụm riêng).
2. `brew install minikube kubectl helm kustomize`
3. Nếu đã có cụm minikube cũ (khác Kubernetes v1.31.4 hoặc ít RAM hơn 16 GB): `minikube delete`.
4. `caffeinate -dims &` rồi `make up 2>&1 | tee ~/k8s-up.log` (lần đầu 30–45 phút).
5. `make status`, `make port-forward`, mở Grafana :3000 (admin/admin).

Lỗi giữa chừng: chạy lại `make up` (idempotent). Máy chật: `SKIP_AIRFLOW=1 make up`.

## Thứ tự dựng (`infra/scripts/up.sh`)

0. Kiểm tra Docker Desktop đủ RAM, tạo cụm `minikube start --kubernetes-version v1.31.4 --cpus 6 --memory 16g`
1. Build 6 image `btl/*:dev` (arm64) và `minikube image load` (trước Helm, vì Airflow và market-api dùng các image này)
2. Helm (phiên bản chốt trong `helm/versions.env`; Strimzi 0.45 với Kafka 3.9.0, cùng
   version với compose và với KafkaConnect của A):
   - cert-manager
   - strimzi-kafka-operator (ns `kafka`)
   - k8ssandra-operator (ns `cassandra`, cluster-scoped)
   - spark-operator (ns `spark`)
   - kube-prometheus-stack (ns `monitoring`)
3. `make secrets`: tạo `minio-credentials` và `market-api-keys` từ `.env`.
4. `kustomize build --load-restrictor LoadRestrictionsNone infra/k8s | kubectl apply -f -`
   để tạo các CR (Kafka, KafkaTopic, K8ssandraCluster), MinIO, các Job khởi tạo,
   market-api, monitor và ConfigMap dashboard.
5. Helm Airflow (ns `airflow`) chạy sau, khi Postgres trong `airflow/postgres.yaml` đã lên.
6. Chờ các CR Ready: `kafka/market`, toàn bộ `kafkatopic`, Cassandra, job `minio-buckets`,
   job `cassandra-schema`. Topic `dead-letter` phải có trước khi apply connector của A.

## Bố cục

| Thư mục | Nội dung |
|---|---|
| `namespaces.yaml` | 7 namespace của hợp đồng |
| `kafka/kafka.yaml` | `KafkaNodePool` + `Kafka` `market` (KRaft, 1 node dev), `kafkaExporter` |
| `kafka/topics.yaml` | **Sinh tự động** bằng `python -m infra.scripts.gen_kafka_topics` từ `contracts/topics.yaml` |
| `minio/minio.yaml` | MinIO ns `minio` + Job tạo bucket `lake`, `checkpoints` |
| `cassandra/` | `K8ssandraCluster` `market` (dc1) + Job áp `contracts/cassandra.cql` (ConfigMap sinh bằng kustomize) |
| `spark/sparkapplication-template.yaml` | Mẫu SparkApplication cho B và C; không apply |
| `airflow/` | Postgres metadata + RBAC cho phép Airflow tạo SparkApplication ở ns `spark` |
| `market/market-api.yaml` | API vai D, `DEMO_FALLBACK=false` |
| `monitoring/monitors.yaml` | ServiceMonitor/PodMonitor: market-api, producer/streaming, kafka-exporter, MinIO |
| `helm/*.yaml` | Values cho từng Helm release, `versions.env` chốt version chart |

## Quy ước cho A, B, C

- Image `btl/<vai>:dev` dùng `imagePullPolicy: IfNotPresent`. `make images` build cho
  `linux/arm64` rồi chạy `minikube image load`.
- Kafka: `market-kafka-bootstrap.kafka.svc:9092`. MinIO: `http://minio.minio.svc:9000`.
  Cassandra: `market-dc1-service.cassandra.svc:9042`.
- SparkApplication đặt ở ns `spark` với `serviceAccount: spark-operator-spark`. Copy từ
  `spark/sparkapplication-template.yaml`.
- Để Prometheus thu metrics, pod producer/streaming cần label `btl.market/metrics: "true"`
  và một container port tên `metrics` (producer 8001, driver streaming 9108).
- Secret `minio-credentials` (key `MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`) có sẵn ở các
  ns `minio`, `kafka` (S3 sink của KafkaConnect), `spark`, `airflow`, `market`. Secret `market-api-keys` có ở ns `market`.

## Kiểm tra không cần cụm

```bash
python -m pytest infra/tests
python -m infra.scripts.gen_kafka_topics --check
kustomize build --load-restrictor LoadRestrictionsNone infra/k8s > /tmp/rendered.yaml
kubeconform -strict -summary -ignore-missing-schemas \
  -schema-location default \
  -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
  /tmp/rendered.yaml infra/k8s/spark/sparkapplication-template.yaml
```

`-ignore-missing-schemas` là cần thiết vì catalog CRD chưa có schema cho
`K8ssandraCluster`. Strimzi, SparkApplication và ServiceMonitor/PodMonitor đều được
kiểm tra đầy đủ.

## Kafka 3 broker (`infra/kafka-3`)

Overlay giữ node 0 (controller + broker) và thêm node pool `brokers` (id 1, 2, chỉ làm
broker), nên quorum KRaft không đổi (Strimzi 0.45 không scale được controller). Mọi topic
RF 3, `min.insync.replicas` 2: chịu được 1 broker chết mà vẫn ghi/đọc.

- Cụm đang chạy, giữ dữ liệu: `make kafka-3` (`infra/scripts/kafka-brokers.sh`). Script nâng
  RAM container minikube lên `KAFKA3_MEMORY` (mặc định 20g, Docker Desktop cần >= 22 GB;
  `RAISE_MEMORY=0` để bỏ qua), thêm 2 broker, chuyển replica bằng
  `kafka-reassign-partitions.sh` (Topic Operator không đổi được RF khi không có Cruise
  Control), rồi apply overlay. Lúc Strimzi khởi động lại node 0, Kafka ngừng khoảng 1 phút.
- Quay lại 1 broker: `make kafka-1`.
- Cụm mới: `KAFKA_BROKERS=3 make up` (minikube mặc định 20g).
- `make kafka-3` ghi `KAFKA_BROKERS=3` vào `.env`, nên `make apply` về sau vẫn dựng overlay.
- 3 broker cùng nằm trên 1 máy ảo minikube: chống được pod Kafka chết, không chống được
  máy hỏng. Cụm thật cần nhiều node và anti-affinity.
- Cassandra 3 node: đặt `size: 3` và `REPLICATION=3` trong `cassandra/schema-job.yaml`.

## Giới hạn

- Cấu hình dev mặc định có 1 broker (3 broker: `make kafka-3`) và 1 node Cassandra, chưa bật auth và TLS. Muốn bật thì xem
  `docs/lessons/` (mảng 10: bảo mật).
- Grafana dùng Infinity datasource đọc market-api. Lý do: Cassandra không có datasource
  Grafana chính thức.
