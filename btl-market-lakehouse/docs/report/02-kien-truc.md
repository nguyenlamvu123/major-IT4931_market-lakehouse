# Chương 2. Kiến trúc Lambda

<!-- include: ../architecture.md -->

**Vì sao chọn các thành phần này**

| Lựa chọn | Lý do |
|---|---|
| Lambda thay vì Kappa | Câu hỏi phân tích cần tính lại trên toàn bộ lịch sử (tương quan 90 ngày, KMeans); speed layer chỉ giữ vài giờ trạng thái |
| MinIO thay HDFS | API S3, một pod, chạy trên laptop; Spark đọc qua `s3a://` giống HDFS |
| Cassandra cho tầng phục vụ | Ghi nhiều, đọc theo khoá `(symbol, day)`; upsert theo khoá chính làm ghi lại idempotent, là nền của exactly-once |
| Kafka KRaft qua Strimzi | Không cần ZooKeeper; topic khai báo bằng CR sinh từ `contracts/topics.yaml` |
| Operator trên Kubernetes | Strimzi, K8ssandra, Spark Operator lo khởi tạo, khởi động lại, nâng cấp |
| Hợp đồng trong `contracts/` | 4 vai code song song từ tuần 1; test so code với hợp đồng |
