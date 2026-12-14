# Chương 9. Demo và kết luận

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
