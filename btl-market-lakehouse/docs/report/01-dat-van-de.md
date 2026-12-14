# Chương 1. Đặt vấn đề và phạm vi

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
