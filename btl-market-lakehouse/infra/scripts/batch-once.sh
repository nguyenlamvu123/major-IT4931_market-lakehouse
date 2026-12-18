#!/usr/bin/env bash
# make batch-once: run the batch pipeline once on the cluster, without Airflow catch-up.
#
# The Airflow DAG runs one day per run and has catchup=True from 2026-11-09, so turning
# it on for the first time queues weeks of runs. For a demo or for the report we only
# need: silver for the history the gold tables look at, then gold/Cassandra/KMeans for
# one processing day. This script submits the same SparkApplication templates the DAG
# uses (batch/k8s/*.yaml), one after the other, and waits for each.
#
#   make batch-once                      # DT = today UTC, silver for the 160 days before
#   DT=2026-12-12 DAYS=200 make batch-once
#   STRICT=1 make batch-once             # stop when quality_checks fails (the DAG's rule)
#
# Without STRICT a failing quality gate is reported and the run goes on: on a fresh
# cluster "today" is often incomplete (no Alpaca key -> no stock trades).
set -euo pipefail
# shellcheck source=infra/scripts/lib.sh
source "$(dirname "$0")/lib.sh"
need kubectl python3

DT="${DT:-$(python3 -c 'import datetime as d; print(d.datetime.now(d.timezone.utc).date())')}"
DAYS="${DAYS:-160}"
START="$(python3 -c "import datetime as d; print(d.date.fromisoformat('${DT}') - d.timedelta(days=${DAYS}))")"
STAMP="manual-$(date -u +%Y%m%d%H%M%S)"
NS=spark
TEMPLATES="${ROOT}/batch/k8s"

render() {
  # render <template> -> SparkApplication YAML with the Airflow Jinja fields filled in.
  local file="$1"
  if [[ "$(basename "${file}")" == bronze_to_silver.yaml ]]; then
    sed -e "s|\"--dt\", \"{{ ds }}\"|\"--start\", \"${START}\", \"--end\", \"${DT}\"|" \
        -e "s|{{ ds_nodash }}|${STAMP}|g" "${file}"
  else
    sed -e "s|{{ ds }}|${DT}|g" -e "s|{{ ds_nodash }}|${STAMP}|g" "${file}"
  fi
}

run_step() {
  # run_step <task> -> 0 when the SparkApplication COMPLETED, 1 when it FAILED.
  local task="$1" file="${TEMPLATES}/$1.yaml" name state="" started
  name="batch-${task//_/-}-${STAMP}"
  log "${task} (${name})"
  render "${file}" | kubectl apply -f - >/dev/null
  started=$(date +%s)
  while true; do
    state="$(kubectl -n "${NS}" get sparkapplication "${name}" \
      -o jsonpath='{.status.applicationState.state}' 2>/dev/null || true)"
    case "${state}" in
      COMPLETED)
        echo "  COMPLETED in $(( $(date +%s) - started )) s"
        return 0 ;;
      FAILED|SUBMISSION_FAILED)
        echo "  ${state}; last driver log lines:"
        kubectl -n "${NS}" logs "${name}-driver" --tail=30 2>/dev/null || true
        return 1 ;;
    esac
    printf '  %-12s %4d s\r' "${state:-PENDING}" "$(( $(date +%s) - started ))"
    sleep 10
  done
}

echo "Processing day ${DT}; silver rebuilt for ${START}..${DT} (${DAYS} days back)"
run_step bronze_to_silver || die "bronze_to_silver failed (see log above)"
if ! run_step quality_checks; then
  if [[ "${STRICT:-0}" == "1" ]]; then
    die "quality_checks failed and STRICT=1: gold not rebuilt"
  fi
  warn "quality_checks failed; continuing because STRICT is not set (manual run)"
fi
run_step silver_to_gold || die "silver_to_gold failed"
run_step cassandra_sink || die "cassandra_sink failed"
run_step train_kmeans || die "train_kmeans failed"
log "done: open Grafana -> Market Lakehouse: thị trường (correlation, yield curve, clusters)"
