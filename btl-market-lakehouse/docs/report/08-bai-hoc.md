# Chương 8. Lessons learned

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
