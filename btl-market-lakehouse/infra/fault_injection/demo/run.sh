#!/usr/bin/env bash
# Thử lỗi trên stack demo Docker (make demo-up), có kiểm tra exactly-once (việc B.5, D.6).
#
#   bash infra/fault_injection/demo/run.sh speed-kill       # kill -9 speed layer, bật lại từ checkpoint
#   bash infra/fault_injection/demo/run.sh cassandra-stop   # dừng Cassandra DOWN giây
#   bash infra/fault_injection/demo/run.sh kafka-stop       # dừng broker Kafka DOWN giây
#
# Mỗi lần: dừng producer + speed layer của demo -> xoá ohlcv_1m/5m -> bật speed layer với
# checkpoint mới -> bật replay -> chạy RUN_BEFORE giây -> gây lỗi DOWN giây -> khôi phục ->
# chạy RUN_AFTER giây -> dừng producer -> so nến Cassandra với nến tính lại từ toàn bộ bản
# ghi Kafka của lần thử (streaming.tools.exactly_once_check).
#
# Speed layer chạy bằng spark-submit trên máy, không có ai tự bật lại khi nó chết. Script
# đóng vai restartPolicy của SparkApplication trên K8s: thấy driver chết thì bật lại sau
# RESTART_DELAY giây (Spark Operator mặc định onFailureRetryInterval 10 s).
set -euo pipefail
cd "$(dirname "$0")/../../.."
SCENARIO="${1:?speed-kill | cassandra-stop | kafka-stop}"
source .venv/bin/activate
RUN_BEFORE="${RUN_BEFORE:-60}"
DOWN="${DOWN:-30}"
RUN_AFTER="${RUN_AFTER:-90}"
RESTART_DELAY="${RESTART_DELAY:-10}"
CKPT=data/checkpoints-fault
OUT="data/fault/${SCENARIO}"
PKGS=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1
COMPOSE="docker compose -f infra/docker-compose.dev.yml"
LOG=logs/speed-fault.log
mkdir -p "$OUT" logs

now_ms() { python -c "import time;print(int(time.time()*1000))"; }
hhmmss() { python -c "import datetime as d;print(d.datetime.fromtimestamp($1/1000, d.timezone.utc).strftime('%H:%M:%S'))"; }
batches() { grep -c "query=speed-ohlcv-1m batch=" "$LOG" || true; }
speed_alive() { pgrep -f "streaming/job.py" >/dev/null; }
speed_start() {
  nohup spark-submit --packages "$PKGS" streaming/job.py --bootstrap localhost:9092 \
    --cassandra-host 127.0.0.1 --checkpoint-root "$CKPT" --starting-offsets latest \
    --metrics-port 0 >> "$LOG" 2>&1 &
}
RESTARTS=0
supervise() {   # supervise <giây>: chạy <giây>, bật lại speed layer nếu nó chết
  local until=$(( $(date +%s) + $1 ))
  while (( $(date +%s) < until )); do
    if ! speed_alive; then
      echo "    $(date -u +%H:%M:%S) speed layer đã dừng, bật lại sau ${RESTART_DELAY}s"
      sleep "$RESTART_DELAY"; speed_start; RESTARTS=$((RESTARTS + 1)); sleep 5
    fi
    sleep 2
  done
}
api_probe() {   # ghi trạng thái /health của market-api mỗi 2 giây
  while true; do
    printf '%s %s\n' "$(date -u +%H:%M:%S)" \
      "$(curl -s -m 2 -o /dev/null -w '%{http_code}' localhost:8000/api/v1/indicators/latest || echo 000)"
    sleep 2
  done > "$OUT/api.log"
}

echo "[1] dừng producer và speed layer của demo, xoá bảng nến"
for p in producer speed; do [[ -f logs/$p.pid ]] && kill "$(cat logs/$p.pid)" 2>/dev/null || true; done
pkill -f "streaming/job.py" 2>/dev/null || true
pkill -f "ingest.run_producer" 2>/dev/null || true
sleep 3
$COMPOSE exec -T cassandra cqlsh -e "TRUNCATE market.ohlcv_1m; TRUNCATE market.ohlcv_5m;"
rm -rf "$CKPT"; : > "$LOG"

echo "[2] bật speed layer (checkpoint $CKPT)"
speed_start
# Chưa có dữ liệu nên chưa có dòng "query=": chờ query khởi động (offset "latest" được
# chốt trong batch 0) rồi mới bật producer.
for _ in $(seq 1 180); do grep -q "ProcessingTimeExecutor\|Python Server ready" "$LOG" && break; sleep 1; done
sleep 10
T0=$(now_ms)
echo "[3] bật replay producer, chạy ${RUN_BEFORE}s"
nohup python -m ingest.run_producer --source replay --file contracts/samples --speed 100 \
  --rebase-time --loop --metrics-port 0 > "$OUT/producer.log" 2>&1 &
PRODUCER=$!
api_probe & PROBE=$!
supervise "$RUN_BEFORE"

FAULT=$(now_ms)
case "$SCENARIO" in
  speed-kill)
    echo "[4] kill -9 speed layer lúc $(hhmmss "$FAULT") UTC"
    pkill -9 -f "streaming/job.py" || true
    sleep "$DOWN"; RESTORE=$(now_ms); before=$(batches)
    speed_start; RESTARTS=$((RESTARTS + 1)) ;;
  cassandra-stop)
    echo "[4] dừng Cassandra lúc $(hhmmss "$FAULT") UTC trong ${DOWN}s"
    $COMPOSE stop cassandra >/dev/null
    supervise "$DOWN"
    $COMPOSE start cassandra >/dev/null; RESTORE=$(now_ms); before=$(batches) ;;
  kafka-stop)
    echo "[4] dừng Kafka lúc $(hhmmss "$FAULT") UTC trong ${DOWN}s"
    $COMPOSE stop kafka >/dev/null
    supervise "$DOWN"
    $COMPOSE start kafka >/dev/null; RESTORE=$(now_ms); before=$(batches) ;;
  *) echo "kịch bản không biết: $SCENARIO" >&2; exit 2 ;;
esac

echo "[5] khôi phục lúc $(hhmmss "$RESTORE") UTC, chạy thêm ${RUN_AFTER}s"
RECOVERED=""
end=$(( $(date +%s) + RUN_AFTER ))
while (( $(date +%s) < end )); do
  supervise 2
  if [[ -z "$RECOVERED" ]] && (( $(batches) > before )) \
     && tail -n 200 "$LOG" | grep "query=speed-ohlcv-1m batch=" | tail -n 1 | grep -qv "bars=0"; then
    RECOVERED=$(now_ms)
  fi
done

echo "[6] dừng producer, chờ speed layer xử lý nốt"
kill "$PRODUCER" 2>/dev/null || true; supervise 25
kill "$PROBE" 2>/dev/null || true
python infra/fault_injection/demo/dump_kafka.py --since-ms "$T0" --out "$OUT/trades.jsonl"
pkill -f "streaming/job.py" || true

echo "[7] so sánh với nến tính lại từ Kafka"
rc=0
for table in ohlcv_1m ohlcv_5m; do
  python -m streaming.tools.exactly_once_check --trades "$OUT/trades.jsonl" --table "$table" \
    > "$OUT/$table.json" || rc=1
  python - "$OUT/$table.json" "$table" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
print(f"  {sys.argv[2]}: ok={r['ok']} nến kỳ vọng={r['expected_bars']} trong Cassandra={r['actual_bars']} "
      f"thiếu={len(r['missing_in_sink'])} thừa={len(r['unexpected_in_sink'])} "
      f"sai trade_count={len(r['trade_count_mismatch'])} sai volume={len(r['volume_mismatch'])}")
PY
done
api_bad=$(awk '$2 != "200"' "$OUT/api.log" | wc -l | tr -d ' ')
echo "  bản ghi Kafka trong lần thử: $(wc -l < "$OUT/trades.jsonl" | tr -d ' ')"
echo "  producer: $(grep -ciE 'error|retry|fail' "$OUT/producer.log" || true) dòng log lỗi/retry"
echo "  market-api: ${api_bad} lần thăm dò không trả 200 (mỗi 2 s, xem $OUT/api.log)"
echo "  speed layer bị bật lại: ${RESTARTS} lần"
if [[ -n "$RECOVERED" ]]; then
  echo "  nến mới vào Cassandra $(( (RECOVERED - RESTORE) / 1000 )) s sau khi khôi phục" \
       "($(( (RECOVERED - FAULT) / 1000 )) s sau khi gây lỗi)"
else
  echo "  KHÔNG thấy nến mới trong ${RUN_AFTER}s sau khi khôi phục"; rc=1
fi
echo "Ghi kết quả vào docs/lessons/D-fault-injection.md. Bật lại demo: make demo-down && make demo-up"
exit $rc
