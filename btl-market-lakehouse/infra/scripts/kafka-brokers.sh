#!/usr/bin/env bash
# make kafka-3 / make kafka-1: change a RUNNING cluster between 1 and 3 Kafka brokers
# without losing the messages already in Kafka.
#
#   bash infra/scripts/kafka-brokers.sh 3   # add brokers 1-2, replication 3, min.insync 2
#   bash infra/scripts/kafka-brokers.sh 1   # back to broker 0 only, replication 1
#
# Why a script and not only `make apply`: Strimzi's Topic Operator cannot change the
# replication factor of an existing topic without Cruise Control, so the replicas are
# moved with kafka-reassign-partitions.sh first; the KafkaTopic CRs are applied after,
# when they already match what Kafka holds.
#
# Steps for 3:
#   1. minikube container memory -> KAFKA3_MEMORY (default 20g; docker driver only,
#      Docker Desktop needs KAFKA3_MEMORY + 2 GB; RAISE_MEMORY=0 skips)
#   2. KafkaNodePool "brokers" (infra/kafka-3/broker-pool.yaml), wait for brokers 1, 2
#   3. every topic partition -> replicas [0, 1, 2] (rotated, so leaders spread)
#   4. KAFKA_BROKERS=3 into .env, apply infra/kafka-3 (cluster defaults replication 3,
#      min.insync 2; KafkaTopic replicas 3). Strimzi rolls the brokers one by one.
# Steps for 1 run the other way round: config back to 1 first (so producers with acks=all
# never need 2 replicas that are going away), then replicas -> [0], then delete the pool.
#
# The rolling restart also restarts node 0, the only KRaft controller: Kafka is
# unavailable for about a minute. Producers retry; the speed layer may fail one batch and
# is restarted by its SparkApplication (restartPolicy Always), same as fault test #1.
set -euo pipefail
# shellcheck source=infra/scripts/lib.sh
source "$(dirname "$0")/lib.sh"
need kubectl

TARGET="${1:?usage: kafka-brokers.sh 3|1}"
NS=kafka
POD=market-dual-role-0
BS=localhost:9092
BIN=/opt/kafka/bin
KAFKA3_MEMORY="${KAFKA3_MEMORY:-20g}"
MINIKUBE_DRIVER="${MINIKUBE_DRIVER:-docker}"

kexec() { kubectl -n "${NS}" exec -i "${POD}" -c kafka -- "$@"; }

# KEY=VALUE in .env, replacing an existing line. awk + mv instead of sed -i: BSD sed on
# macOS and GNU sed take different -i arguments.
set_env_value() {
  local key="$1" value="$2" file="${ENV_FILE:-${ROOT}/.env}" tmp
  touch "${file}"
  tmp="$(mktemp)"
  awk -v k="${key}" -v v="${value}" '
    BEGIN { done = 0 }
    $0 ~ "^" k "=" { print k "=" v; done = 1; next }
    { print }
    END { if (!done) print k "=" v }' "${file}" > "${tmp}"
  cat "${tmp}" > "${file}"   # keep the file's permissions
  rm -f "${tmp}"
}

broker_ids() {
  # One line per registered broker, e.g. "market-brokers-1...:9092 (id: 1 rack: null) -> (".
  kexec "${BIN}/kafka-broker-api-versions.sh" --bootstrap-server "${BS}" 2>/dev/null \
    | sed -n 's/.*(id: \([0-9]*\) rack.*/\1/p' | sort -n | tr '\n' ' '
}

wait_brokers() {   # wait_brokers "<ids>": until exactly these broker ids are registered
  local want="$1" deadline=$((SECONDS + 900))
  until [[ "$(broker_ids)" == "${want} " ]]; do
    (( SECONDS < deadline )) || die "brokers registered: '$(broker_ids)', expected '${want}'"
    sleep 10
  done
  log "brokers registered: ${want}"
}

wait_cluster() {
  # Strimzi needs a few seconds to notice a CR change before Ready turns False.
  sleep 30
  kubectl -n "${NS}" wait kafka/market --for=condition=Ready --timeout=1200s
  kubectl -n "${NS}" wait pod -l strimzi.io/cluster=market,strimzi.io/kind=Kafka \
    --for=condition=Ready --timeout=1200s
}

reassign() {   # reassign "<ids>": every partition of every topic -> these replicas
  local ids="$1" plan
  plan="$(kexec "${BIN}/kafka-topics.sh" --bootstrap-server "${BS}" --describe | awk -v ids="${ids}" '
    BEGIN { n = split(ids, id, " "); printf "{\"version\":1,\"partitions\":["; first = 1 }
    /\tPartition: / {
      for (i = 1; i <= NF; i++) {
        if ($i == "Topic:") topic = $(i + 1)
        if ($i == "Partition:") part = $(i + 1)
      }
      replicas = ""
      for (k = 0; k < n; k++) replicas = replicas (k ? "," : "") id[(part + k) % n + 1]
      printf "%s{\"topic\":\"%s\",\"partition\":%d,\"replicas\":[%s]}", (first ? "" : ","), topic, part, replicas
      first = 0
    }
    END { print "]}" }')"
  [[ "${plan}" == *'"topic"'* ]] || die "no topic partitions found (is Kafka up?)"
  printf '%s\n' "${plan}" | kexec sh -c 'cat > /tmp/btl-reassign.json'
  log "reassign $(grep -o '"topic"' <<<"${plan}" | wc -l | tr -d ' ') partitions -> replicas from [${ids// /,}]"
  # 50 MB/s replication throttle: copying ~GBs on one laptop disk must not starve producers.
  kexec "${BIN}/kafka-reassign-partitions.sh" --bootstrap-server "${BS}" \
    --reassignment-json-file /tmp/btl-reassign.json --execute --throttle 50000000
  local deadline=$((SECONDS + 3600)) out
  while :; do
    # --verify also removes the throttle once every partition is done.
    out="$(kexec "${BIN}/kafka-reassign-partitions.sh" --bootstrap-server "${BS}" \
      --reassignment-json-file /tmp/btl-reassign.json --verify)"
    grep -q "still in progress" <<<"${out}" || break
    (( SECONDS < deadline )) || die "reassignment not finished after 1 h"
    echo "  $(grep -c 'still in progress' <<<"${out}") partitions still copying..."
    sleep 15
  done
  log "reassignment complete"
  # Make the first replica of each list the leader again, so leaders spread over brokers.
  kexec "${BIN}/kafka-leader-election.sh" --bootstrap-server "${BS}" \
    --election-type PREFERRED --all-topic-partitions >/dev/null 2>&1 || true
}

raise_memory() {
  [[ "${RAISE_MEMORY:-1}" == "1" && "${MINIKUBE_DRIVER}" == "docker" ]] || return 0
  need docker
  local want_mb=$(( ${KAFKA3_MEMORY%g} * 1024 )) have_mb node_mb
  have_mb=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 ))
  node_mb=$(( $(docker inspect "${MINIKUBE_PROFILE}" --format '{{.HostConfig.Memory}}') / 1024 / 1024 ))
  if (( node_mb >= want_mb )); then
    log "minikube already has ${node_mb} MB RAM"
    return 0
  fi
  if (( have_mb < want_mb + 2048 )); then
    die "Docker Desktop chỉ có ${have_mb} MB RAM, cần >= $(( want_mb + 2048 )) MB để minikube có ${KAFKA3_MEMORY}.
  Docker Desktop > Settings > Resources > Memory >= $(( (want_mb + 2048 + 1023) / 1024 )) GB, Apply & restart,
  rồi: minikube start -p ${MINIKUBE_PROFILE}, chờ Cassandra 2/2, chạy lại make kafka-3.
  (Hoặc giữ RAM cũ: RAISE_MEMORY=0 make kafka-3)"
  fi
  # The docker driver's node is one container: raising its cgroup limit takes effect at
  # once and survives minikube stop/start (minikube starts the existing container).
  log "minikube RAM ${node_mb} MB -> ${KAFKA3_MEMORY}"
  docker update --memory "${KAFKA3_MEMORY}" --memory-swap "${KAFKA3_MEMORY}" "${MINIKUBE_PROFILE}" >/dev/null
}

case "${TARGET}" in
  3)
    raise_memory
    log "1/4 node pool 'brokers' (ids 1, 2)"
    kubectl apply -f "${ROOT}/infra/kafka-3/broker-pool.yaml"
    wait_brokers "0 1 2"
    log "2/4 replicas -> 3"
    reassign "0 1 2"
    log "3/4 cluster defaults replication 3 / min.insync 2, KafkaTopic replicas 3"
    set_env_value KAFKA_BROKERS 3
    KAFKA_BROKERS=3 render_platform | kubectl apply -f -
    wait_cluster
    log "4/4 check"
    kubectl -n "${NS}" wait kafkatopic --all --for=condition=Ready --timeout=300s
    ;;
  1)
    log "1/4 cluster defaults replication 1 / min.insync 1, KafkaTopic replicas 1"
    set_env_value KAFKA_BROKERS 1
    KAFKA_BROKERS=1 render_platform | kubectl apply -f -
    wait_cluster
    # The KafkaTopic CRs now say min.insync 1; set it right away instead of waiting for
    # the Topic Operator, so no write needs a replica that is about to go.
    for topic in $(kexec "${BIN}/kafka-topics.sh" --bootstrap-server "${BS}" --list --exclude-internal); do
      kexec "${BIN}/kafka-configs.sh" --bootstrap-server "${BS}" --alter --entity-type topics \
        --entity-name "${topic}" --add-config min.insync.replicas=1 >/dev/null
    done
    log "2/4 replicas -> 1 (broker 0)"
    reassign "0"
    log "3/4 delete node pool 'brokers'"
    kubectl -n "${NS}" delete kafkanodepool brokers --ignore-not-found
    wait_brokers "0"
    log "4/4 check"
    kubectl -n "${NS}" wait kafkatopic --all --for=condition=Ready --timeout=300s
    ;;
  *) die "usage: kafka-brokers.sh 3|1" ;;
esac

log "done"
kexec "${BIN}/kafka-topics.sh" --bootstrap-server "${BS}" --describe --topic crypto.trades
kubectl -n "${NS}" get kafkanodepools,pods
