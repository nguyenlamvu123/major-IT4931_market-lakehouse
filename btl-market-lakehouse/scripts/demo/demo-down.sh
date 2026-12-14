#!/bin/bash
# Tắt toàn bộ demo đã bật bằng demo-up.sh (make demo-down).
cd "$(dirname "$0")/../.."
for f in logs/*.pid; do
  [ -f "$f" ] || continue
  kill "$(cat "$f")" 2>/dev/null && echo "Đã tắt $(basename "$f" .pid)"
  rm -f "$f"
done
# spark-submit để lại tiến trình Python con; tắt nốt theo tên để lần sau không bị chiếm cổng 9108
pkill -f "streaming/job.py"        2>/dev/null
pkill -f "batch/jobs/"             2>/dev/null
pkill -f "ingest.run_producer"     2>/dev/null
pkill -f "uvicorn serving.market_api" 2>/dev/null
docker rm -f btl-grafana >/dev/null 2>&1 && echo "Đã tắt Grafana"
docker compose -f infra/docker-compose.dev.yml down
