#!/bin/bash
# Demo toàn bộ hệ thống (A + B + C + D) bằng 1 lệnh, trên MacBook (Docker Desktop).
#
#   make demo-up                  # (= bash scripts/demo/demo-up.sh) dữ liệu phát lại từ file mẫu: chạy được mọi lúc, không cần Internet
#   MODE=live make demo-up        # dữ liệu thật: Binance (24/7), Yahoo (vàng, DXY), Treasury,
#                                 #   + Alpaca nếu file .env có ALPACA_API_KEY / ALPACA_SECRET_KEY
#   make demo-down                # tắt tất cả
#
# Chạy từ thư mục btl-market-lakehouse, cần .venv (Python 3.12), Java 17, Docker Desktop.
# Log của từng phần nằm trong thư mục logs/.
set -e
cd "$(dirname "$0")/../.."      # thư mục btl-market-lakehouse
MODE="${MODE:-replay}"
source .venv/bin/activate
mkdir -p logs data
[ -f .env ] && { set -a; source .env; set +a; }
PKG_KAFKA=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10
PKG_CASS=com.datastax.spark:spark-cassandra-connector_2.12:3.5.1

start_bg() {   # start_bg <tên> <lệnh...>: chạy nền, ghi log và pid
  local name=$1; shift
  nohup "$@" > "logs/$name.log" 2>&1 &
  echo $! > "logs/$name.pid"
  echo "    $name đang chạy (log: logs/$name.log)"
}

echo "0/6 Cài thư viện Python của A, D (code 4 vai đã có đủ trên nhánh tích hợp)"
pip install -q -r ingest/requirements.txt -r serving/requirements.txt "pandas<3" setuptools

echo "1/6 [D] Bật Kafka + Cassandra (Docker)"
docker compose -f infra/docker-compose.dev.yml up -d kafka cassandra cassandra-init
docker compose -f infra/docker-compose.dev.yml wait cassandra-init >/dev/null 2>&1 || sleep 20

echo "2/6 [D] Tạo 8 topic Kafka"
python -m infra.scripts.topics_contract --format cli | while read name parts ret; do
  docker compose -f infra/docker-compose.dev.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --create --if-not-exists --topic "$name" \
    --partitions "$parts" --replication-factor 1 --config "retention.ms=$ret" </dev/null 2>/dev/null
done

echo "3/6 [A] Producer đẩy dữ liệu vào Kafka (MODE=$MODE)"
export KAFKA_BOOTSTRAP=localhost:9092
if [ "$MODE" = "live" ]; then
  start_bg producer-binance  python -m ingest.run_producer --source binance  --metrics-port 0
  start_bg producer-yahoo    python -m ingest.run_producer --source yahoo    --metrics-port 0
  start_bg producer-treasury python -m ingest.run_producer --source treasury --metrics-port 0
  if [ -n "$ALPACA_API_KEY" ]; then
    start_bg producer-alpaca python -m ingest.run_producer --source alpaca --metrics-port 0
    echo "    (Alpaca chỉ có dữ liệu trong giờ giao dịch Mỹ: 21:30-04:00 giờ VN, thứ 2-6)"
  else
    echo "    Bỏ qua Alpaca: chưa có ALPACA_API_KEY trong file .env"
  fi
else
  start_bg producer python -m ingest.run_producer --source replay --file contracts/samples \
    --speed 100 --rebase-time --loop --metrics-port 0
fi

echo "4/6 [B] Spark Structured Streaming: Kafka -> nến 1m/5m, chỉ báo, cảnh báo -> Cassandra"
rm -rf data/checkpoints-kafka   # Kafka vừa tạo lại nên bỏ checkpoint cũ
start_bg speed spark-submit --packages $PKG_KAFKA,$PKG_CASS streaming/job.py \
  --bootstrap localhost:9092 --cassandra-host 127.0.0.1 \
  --checkpoint-root data/checkpoints-kafka --starting-offsets earliest

echo "5/6 [D] market-api (cổng 8000) + Grafana 12.1.0 (cổng 3000)"
CASSANDRA_HOSTS=127.0.0.1 DEMO_FALLBACK=false start_bg api \
  uvicorn serving.market_api:app --host 0.0.0.0 --port 8000
docker rm -f btl-grafana >/dev/null 2>&1 || true
docker run -d --name btl-grafana -p 3000:3000 --add-host market-api:host-gateway \
  -e GF_INSTALL_PLUGINS=yesoreyeram-infinity-datasource \
  -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
  -v "$PWD/infra/monitoring/grafana/provisioning:/etc/grafana/provisioning:ro" \
  -v "$PWD/infra/monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro" \
  grafana/grafana:12.1.0 >/dev/null

echo "6/6 [C] Tầng batch: bronze -> silver -> gold -> Cassandra + MLlib KMeans (chạy nền ~3-5 phút)"
LAKE="file://$PWD/data/lake"
END=$(python -c "import datetime as d;print(d.date.today()-d.timedelta(days=1))")
START=$(python -c "import datetime as d;print(d.date.today()-d.timedelta(days=150))")
GOLD_START=$(python -c "import datetime as d;print(d.date.today()-d.timedelta(days=60))")   # 60 ngày gold cho biểu đồ so sánh
cat > logs/batch.sh <<EOF
set -e
rm -rf data/lake
python scripts/demo/demo_seed_bronze.py --lake data/lake --days 150
python batch/jobs/bronze_to_silver.py --lake $LAKE --start $START --end $END --master 'local[2]'
python batch/jobs/quality_checks.py   --lake $LAKE --dt $END --master 'local[2]'
python batch/jobs/silver_to_gold.py   --lake $LAKE --start $GOLD_START --end $END --master 'local[2]'
CASSANDRA_HOSTS=127.0.0.1 spark-submit --master 'local[2]' --packages $PKG_CASS batch/jobs/cassandra_sink.py --lake $LAKE --start $GOLD_START --end $END
CASSANDRA_HOSTS=127.0.0.1 spark-submit --master 'local[2]' --packages $PKG_CASS batch/jobs/train_kmeans.py  --lake $LAKE --dt $END
echo "BATCH XONG"
EOF
start_bg batch bash logs/batch.sh

echo
echo "Đã bật. Sau khoảng 1 phút mở Grafana (nửa trên = realtime B, nửa dưới = batch C, có sau ~5 phút):"
echo "  http://localhost:3000/d/market-overview?var-symbol=ETHUSDT&from=now-30m&to=now"
echo "Kiểm tra từng phần:"
echo "  tail -f logs/speed.log | grep query=     # B: mỗi 5 giây một batch"
echo "  tail -1 logs/batch.log                   # C: dòng cuối 'BATCH XONG' là xong"
