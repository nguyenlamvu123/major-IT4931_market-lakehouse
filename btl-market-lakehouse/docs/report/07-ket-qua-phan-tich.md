# Chương 7. Kết quả phân tích

> C chủ trì, cả nhóm điền. Số liệu lấy từ dashboard "Market Lakehouse: thị trường" (nửa dưới)
> sau khi Airflow đã chạy trên **dữ liệu thật**: `python ingest/backfill_yfinance.py` nạp nến
> ngày nhiều năm vào `stocks.bars`, rồi DAG của C tính gold. Dữ liệu `make demo-up` là giả lập
> (`demo_seed_bronze.py`), chỉ dùng để kiểm tra đường ống, **không dùng làm kết luận**.

| Câu hỏi | Panel | Cách đọc | Kết quả *[điền]* |
|---|---|---|---|
| Cổ phiếu và trái phiếu (SPY với TLT) đi cùng hay ngược chiều? | Ma trận tương quan 90 ngày | Hệ số SPY–TLT: âm = ngược chiều (trái phiếu là nơi trú ẩn), dương = cùng chiều (lạm phát chi phối) | |
| Đường cong lợi suất có đảo ngược không, từ khi nào? | Lợi suất 2Y, 10Y, spread 10Y−2Y | Spread < 0 là đảo ngược; ghi ngày bắt đầu/kết thúc | |
| Vàng có ngược chiều lợi suất thực không? | Ma trận tương quan (GLD, GC=F với REAL10Y) | Hệ số âm rõ (< −0,3) xác nhận lý thuyết | |
| Tài sản nào giống nhau về lợi suất/biến động? | Phân cụm KMeans | Cụm nào chứa crypto, cụm nào chứa trái phiếu; silhouette | |
| Ngày có cảnh báo, tiền chạy về đâu? | Cảnh báo trong ngày + so sánh tài sản | Lấy 2–3 ngày nhiều cảnh báo, so thay đổi SPY, TLT, GLD, DXY cùng ngày | |
