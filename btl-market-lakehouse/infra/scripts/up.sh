#!/usr/bin/env bash
# make up: build the whole system on a clean machine (PDF, việc D.3).
#
# Order matters:
#   0. preflight                     (tools, Docker Desktop memory >= minikube memory + 2 GB)
#   1. minikube                      (16 GB / 6 CPU, PDF "Máy móc")
#   2. images                        (btl/*:dev, linux/arm64, loaded into minikube). Before
#                                    Helm: the Airflow release and market-api use btl/* images,
#                                    and `helm --wait` would time out on ErrImageNeverPull.
#   3. namespaces + Secrets          (Helm releases and pods read them at start)
#   4. cert-manager, kube-prometheus-stack (ServiceMonitor/PodMonitor CRDs), Strimzi,
#      k8ssandra-operator, spark-operator
#   5. platform CRs/manifests        (kustomize: Kafka, topics, MinIO, K8ssandra, jobs, API)
#   6. wait for Kafka, Cassandra, bucket and schema jobs
#   7. Airflow                       (needs its postgres from step 5)
#   8. role workloads                (A producers/Connect, B speed layer) if present
#
# Every step is idempotent (helm upgrade --install, kubectl apply), so re-running after a
# failure continues where it stopped. Tunables: MINIKUBE_CPUS, MINIKUBE_MEMORY,
# MINIKUBE_DISK, MINIKUBE_DRIVER, SKIP_IMAGES=1, SKIP_APPS=1, SKIP_AIRFLOW=1,
# KAFKA_BROKERS=3 (3 Kafka brokers, replication 3; minikube memory defaults to 20g then).
set -euo pipefail
# shellcheck source=infra/scripts/lib.sh
source "$(dirname "$0")/lib.sh"
# shellcheck source=infra/k8s/helm/versions.env
source "${HELM_DIR}/versions.env"
need minikube kubectl helm

MINIKUBE_CPUS="${MINIKUBE_CPUS:-6}"
# 3 brokers add about 2-3 GB (infra/kafka-3/broker-pool.yaml) on top of ~11 GB measured
# with 1 broker (2026-12-14), so give the cluster more room.
if [[ "$(kafka_brokers)" == "3" ]]; then
  MINIKUBE_MEMORY="${MINIKUBE_MEMORY:-20g}"
else
  MINIKUBE_MEMORY="${MINIKUBE_MEMORY:-16g}"
fi
MINIKUBE_DISK="${MINIKUBE_DISK:-40g}"
MINIKUBE_DRIVER="${MINIKUBE_DRIVER:-docker}"
# Pinned: the chart versions in helm/versions.env (Strimzi 0.45, kube-prometheus-stack 61,
# spark-operator 2.0, Airflow chart 1.15) were released for Kubernetes 1.28-1.32. A newer
# minikube defaults to a much newer Kubernetes that those charts were never tested on.
MINIKUBE_K8S_VERSION="${MINIKUBE_K8S_VERSION:-v1.31.4}"

log "0/8 preflight"
if [[ "${MINIKUBE_DRIVER}" == "docker" ]]; then
  need docker
  docker info >/dev/null 2>&1 || die "Docker chưa chạy: mở Docker Desktop rồi chạy lại make up"
  # minikube (docker driver) refuses --memory above what Docker Desktop may use. Docker
  # Desktop defaults to half of the Mac's RAM, so on a 32 GB M1 raise it first:
  # Docker Desktop > Settings > Resources > Memory >= 20 GB, CPUs >= 8, disk >= 80 GB.
  want_mb=$(( ${MINIKUBE_MEMORY%g} * 1024 + 2048 ))
  have_mb=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 ))
  if ! minikube -p "${MINIKUBE_PROFILE}" status >/dev/null 2>&1 && (( have_mb < want_mb )); then
    die "Docker Desktop chỉ có ${have_mb} MB RAM, cần >= ${want_mb} MB cho minikube ${MINIKUBE_MEMORY}.
  Mở Docker Desktop > Settings > Resources > Memory, đặt >= $(( (want_mb + 1023) / 1024 )) GB, Apply & restart.
  Hoặc giảm cụm: MINIKUBE_MEMORY=12g make up (đủ chạy nhưng nên SKIP_AIRFLOW=1)."
  fi
fi

log "1/8 minikube (${MINIKUBE_DRIVER}, ${MINIKUBE_CPUS} CPU, ${MINIKUBE_MEMORY})"
if ! minikube -p "${MINIKUBE_PROFILE}" status >/dev/null 2>&1; then
  if minikube profile list -o json 2>/dev/null | grep -q "\"Name\":\"${MINIKUBE_PROFILE}\""; then
    # Existing (stopped) profile: minikube refuses to change its Kubernetes version or
    # memory, so start it as it is; the check below warns when it differs.
    minikube start -p "${MINIKUBE_PROFILE}"
  else
    minikube start -p "${MINIKUBE_PROFILE}" --driver "${MINIKUBE_DRIVER}" \
      --kubernetes-version "${MINIKUBE_K8S_VERSION}" \
      --cpus "${MINIKUBE_CPUS}" --memory "${MINIKUBE_MEMORY}" --disk-size "${MINIKUBE_DISK}"
  fi
fi
kubectl config use-context "${MINIKUBE_PROFILE}" >/dev/null
# An older profile keeps its own memory and Kubernetes version (minikube ignores --memory
# on an existing cluster). Warn instead of silently running on a too-small cluster.
have_k8s="$(kubectl version -o json 2>/dev/null | sed -n 's/.*"gitVersion": *"\(v[0-9.]*\).*/\1/p' | tail -n 1)"
if [[ -n "${have_k8s}" && "${have_k8s}" != "${MINIKUBE_K8S_VERSION}" ]]; then
  warn "cụm minikube có sẵn chạy Kubernetes ${have_k8s}, script được thử với ${MINIKUBE_K8S_VERSION}.
  Nên tạo lại: make down && minikube delete -p ${MINIKUBE_PROFILE} && make up"
fi
if [[ "${MINIKUBE_DRIVER}" == "docker" ]]; then
  node_mb=$(( $(docker inspect "${MINIKUBE_PROFILE}" --format '{{.HostConfig.Memory}}' 2>/dev/null || echo 0) / 1024 / 1024 ))
  if (( node_mb > 0 && node_mb < ${MINIKUBE_MEMORY%g} * 1024 - 512 )); then
    warn "cụm minikube có sẵn chỉ có ${node_mb} MB RAM (cần ${MINIKUBE_MEMORY}); pod sẽ bị Pending/OOM.
  Nên tạo lại: make down && minikube delete -p ${MINIKUBE_PROFILE} && make up"
  fi
fi

if [[ "${SKIP_IMAGES:-0}" != "1" ]]; then
  log "2/8 images (linux/arm64 by default) -> minikube"
  bash "${HERE}/images.sh"
fi
# NOTICE: on the M1 host the operators lost their leader lease when macOS slept (idea PDF,
# slide "Sự cố về hệ thống"). Keep the machine awake while the cluster runs
# (`caffeinate -dims` on macOS); the operators recover by themselves afterwards.

log "3/8 namespaces + secrets"
kubectl apply -f "${K8S}/namespaces.yaml"
bash "${HERE}/secrets.sh"

log "4/8 helm repositories + operators"
helm repo add jetstack https://charts.jetstack.io --force-update >/dev/null
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts --force-update >/dev/null
helm repo add strimzi https://strimzi.io/charts/ --force-update >/dev/null
helm repo add k8ssandra https://helm.k8ssandra.io/stable --force-update >/dev/null
helm repo add spark-operator https://kubeflow.github.io/spark-operator --force-update >/dev/null
helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
helm repo update >/dev/null

release() {
  # release <name> <chart> <namespace> <version> <values-file> [extra helm args...]
  local name="$1" chart="$2" namespace="$3" version="$4" values="$5"
  shift 5
  log "helm ${name} (${chart} ${version}) -> ns ${namespace}"
  local pin=(--version "${version}")
  # A chart given as a .tgz URL is already pinned by its file name.
  [[ "${chart}" == https://* ]] && pin=()
  helm upgrade --install "${name}" "${chart}" --namespace "${namespace}" --create-namespace \
    ${pin[@]+"${pin[@]}"} -f "${HELM_DIR}/${values}" --wait --timeout 15m "$@"
}

release cert-manager jetstack/cert-manager cert-manager "${CERT_MANAGER_CHART_VERSION}" cert-manager-values.yaml
release kube-prometheus-stack prometheus-community/kube-prometheus-stack monitoring \
  "${KUBE_PROMETHEUS_STACK_CHART_VERSION}" kube-prometheus-stack-values.yaml
release strimzi strimzi/strimzi-kafka-operator kafka "${STRIMZI_CHART_VERSION}" strimzi-values.yaml
release k8ssandra-operator k8ssandra/k8ssandra-operator cassandra "${K8SSANDRA_CHART_VERSION}" \
  k8ssandra-operator-values.yaml
# NOTICE: the kubeflow Helm repo index lists a sha256 for spark-operator 2.0.2 that no
# longer matches the re-uploaded GitHub release asset (b509d12d...). Helm 4 verifies that
# digest and refuses the chart ("downloaded content digest mismatched"), so install the
# release .tgz directly. Checked 2026-12-14: the asset's Chart.yaml is version 2.0.2.
SPARK_OPERATOR_CHART_URL="https://github.com/kubeflow/spark-operator/releases/download/v${SPARK_OPERATOR_CHART_VERSION}/spark-operator-${SPARK_OPERATOR_CHART_VERSION}.tgz"
release spark-operator "${SPARK_OPERATOR_CHART_URL}" spark "${SPARK_OPERATOR_CHART_VERSION}" \
  spark-operator-values.yaml

log "5/8 platform manifests (Kafka, topics, MinIO, K8ssandra, jobs, market-api, monitors)"
render_platform | kubectl apply -f -

log "6/8 wait for Kafka, MinIO buckets, Cassandra schema"
kubectl -n kafka wait kafka/market --for=condition=Ready --timeout=900s
# Role A's S3 sink connector routes bad records to "dead-letter": every contract topic must
# exist before step 9 applies the connector (auto topic creation is off).
kubectl -n kafka wait kafkatopic --all --for=condition=Ready --timeout=300s
kubectl -n minio wait job/minio-buckets --for=condition=complete --timeout=600s
# cass-operator labels Cassandra pods with the cluster name; the schema Job itself waits
# for CQL, so this only bounds how long we block.
kubectl -n cassandra wait pod -l cassandra.datastax.com/cluster=market \
  --for=condition=Ready --timeout=1200s
kubectl -n cassandra wait job/cassandra-schema --for=condition=complete --timeout=900s

if [[ "${SKIP_AIRFLOW:-0}" != "1" ]]; then
  log "7/8 Airflow (KubernetesExecutor)"
  kubectl -n airflow rollout status deploy/airflow-postgres --timeout=300s
  release airflow apache-airflow/airflow airflow "${AIRFLOW_CHART_VERSION}" airflow-values.yaml
fi

if [[ "${SKIP_APPS:-0}" != "1" ]]; then
  log "8/8 role workloads"
  for dir in "${ROLE_K8S_DIRS[@]}"; do
    apply_role_dir "${dir}"
  done
fi

log "done"
bash "${HERE}/status.sh"
cat <<'MSG'

Next:
  make port-forward   # Grafana :3000, market-api :8000, Airflow :8080, Prometheus :9090, MinIO :9001
  Grafana login admin/admin -> folder "Market Lakehouse"
MSG
