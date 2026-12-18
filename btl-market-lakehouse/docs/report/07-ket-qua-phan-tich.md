# Chương 7. Kết quả phân tích

> C chủ trì, cả nhóm điền. Số liệu lấy từ dashboard "Market Lakehouse: thị trường" (nửa dưới)
> sau khi Airflow đã chạy trên **dữ liệu thật**: `python ingest/backfill_yfinance.py` nạp nến
> ngày nhiều năm vào `stocks.bars`, rồi DAG của C tính gold. Dữ liệu `make demo-up` là giả lập
> (`demo_seed_bronze.py`), chỉ dùng để kiểm tra đường ống, **không dùng làm kết luận**.

| Câu hỏi | Panel | Cách đọc | Kết quả (2026-12-14, cửa sổ 90 ngày) |
|---|---|---|---|
| Cổ phiếu và trái phiếu (SPY với TLT) đi cùng hay ngược chiều? | Ma trận tương quan 90 ngày | Hệ số SPY–TLT: âm = ngược chiều (trái phiếu là nơi trú ẩn), dương = cùng chiều (lạm phát chi phối) | *[chưa đọc: cột SPY, TLT nằm ngoài ảnh chụp]* |
| Đường cong lợi suất có đảo ngược không, từ khi nào? | Lợi suất 2Y, 10Y, spread 10Y−2Y | Spread < 0 là đảo ngược; ghi ngày bắt đầu/kết thúc | Đường cong mới nhất dốc lên (khoảng 4,2 % ở 1M đến 5,3 % ở 30Y): **không đảo ngược** tại 2026-12-14. Lịch sử spread mới có từ ngày cụm chạy, chưa đủ để nói từ khi nào |
| Vàng có ngược chiều lợi suất thực không? | Ma trận tương quan (GLD, GC=F với REAL10Y) | Hệ số âm rõ (< −0,3) xác nhận lý thuyết | *[chưa đọc REAL10Y]*. Đọc được: GC=F–GLD 0,91 (hai cách đo vàng khớp nhau); DXY âm với mọi tài sản đọc được (−0,19 đến −0,41), với GLD là −0,40 |
| Tài sản nào giống nhau về lợi suất/biến động? | Phân cụm KMeans | Cụm nào chứa crypto, cụm nào chứa trái phiếu; silhouette | k = 3: BTCUSDT, ETHUSDT cùng cụm 2 (cột "Biến động" ≈ 0,03); DXY ở cụm 0 (biến động ≈ 0,003). BTC–ETH tương quan 0,86. Cụm của cổ phiếu và trái phiếu *[đọc thêm trên bảng]* |
| Ngày có cảnh báo, tiền chạy về đâu? | Cảnh báo trong ngày + so sánh tài sản | Lấy 2–3 ngày nhiều cảnh báo, so thay đổi SPY, TLT, GLD, DXY cùng ngày | *[chưa làm: cảnh báo mới có từ 2026-12-14]* |

Nguồn số: dashboard trên minikube ngày 2026-12-14 sau `make batch-once` (bronze = backfill
yfinance 3 năm + Binance live). Ô *[...]* là chỗ chưa đọc được từ ảnh chụp, không phải kết quả.
