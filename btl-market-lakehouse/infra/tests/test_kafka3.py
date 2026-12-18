"""Checks for the 3-broker Kafka overlay (infra/kafka-3) and make kafka-3 / kafka-1.

The script is run against stub kubectl/kustomize/docker/sleep commands, so the order of
the steps and the reassignment plan are checked without a cluster.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest
import yaml

from infra.scripts.gen_kafka_topics import render

INFRA = Path(__file__).resolve().parents[1]
ROOT = INFRA.parent
OVERLAY = INFRA / "kafka-3"
SCRIPT = INFRA / "scripts" / "kafka-brokers.sh"


def _load(path: Path) -> list[dict]:
    return [doc for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")) if doc]


def test_overlay_topics_are_generated_with_replication_3() -> None:
    assert (OVERLAY / "topics-rf3.yaml").read_text(encoding="utf-8") == render(3, 2)


def test_overlay_adds_two_broker_only_nodes_next_to_node_0() -> None:
    (pool,) = _load(OVERLAY / "broker-pool.yaml")
    base = _load(INFRA / "k8s" / "kafka" / "kafka.yaml")
    base_pools = [doc for doc in base if doc["kind"] == "KafkaNodePool"]
    assert [p["spec"]["replicas"] for p in base_pools] == [1]
    assert "controller" in base_pools[0]["spec"]["roles"]
    # Controllers stay as they are (Strimzi 0.45 cannot scale the KRaft quorum).
    assert pool["spec"]["roles"] == ["broker"]
    assert pool["spec"]["replicas"] == 2
    assert pool["metadata"]["annotations"]["strimzi.io/next-node-ids"] == "[1-2]"
    assert pool["metadata"]["labels"]["strimzi.io/cluster"] == "market"


def test_overlay_cluster_defaults_need_two_of_three_replicas() -> None:
    (patch,) = _load(OVERLAY / "kafka-config.yaml")
    config = patch["spec"]["kafka"]["config"]
    assert config["default.replication.factor"] == 3
    assert config["offsets.topic.replication.factor"] == 3
    assert config["min.insync.replicas"] == 2
    assert config["transaction.state.log.min.isr"] == 2


def _run_lib(expr: str, env: dict[str, str]) -> subprocess.CompletedProcess:
    clean = {k: v for k, v in os.environ.items() if k != "KAFKA_BROKERS"}
    return subprocess.run(
        ["bash", "-c", f"source infra/scripts/lib.sh && {expr}"],
        cwd=ROOT, capture_output=True, text=True, env={**clean, **env},
    )


def test_kafka_brokers_comes_from_environment_then_env_file(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("KAFKA_BROKERS=3\n", encoding="utf-8")
    missing = str(tmp_path / "missing.env")
    assert _run_lib("kafka_brokers", {"ENV_FILE": missing}).stdout.strip() == "1"
    assert _run_lib("kafka_brokers", {"ENV_FILE": str(env_file)}).stdout.strip() == "3"
    override = {"ENV_FILE": str(env_file), "KAFKA_BROKERS": "1"}
    assert _run_lib("kafka_brokers", override).stdout.strip() == "1"
    bad = _run_lib("render_platform", {"ENV_FILE": missing, "KAFKA_BROKERS": "2"})
    assert bad.returncode != 0 and "must be 1 or 3" in bad.stderr


DESCRIBE = """Topic: crypto.trades\tTopicId: x\tPartitionCount: 3\tReplicationFactor: 1\tConfigs: min.insync.replicas=1
\tTopic: crypto.trades\tPartition: 0\tLeader: 0\tReplicas: 0\tIsr: 0
\tTopic: crypto.trades\tPartition: 1\tLeader: 0\tReplicas: 0\tIsr: 0
\tTopic: crypto.trades\tPartition: 2\tLeader: 0\tReplicas: 0\tIsr: 0
Topic: fx.dxy\tTopicId: y\tPartitionCount: 1\tReplicationFactor: 1\tConfigs:
\tTopic: fx.dxy\tPartition: 0\tLeader: 0\tReplicas: 0\tIsr: 0
"""

KUBECTL_STUB = r"""#!/usr/bin/env bash
echo "kubectl $*" >> "$STUB_LOG"
args="$*"
case "$args" in
  *"kafka-broker-api-versions.sh"*)
    for id in $(cat "$STUB_DIR/brokers"); do
      echo "market-node-$id.kafka:9092 (id: $id rack: null) -> ("
      echo "	Produce(0): 0 to 11 [usable: 11],"
    done ;;
  *"kafka-topics.sh"*"--list"*) printf 'crypto.trades\nfx.dxy\n' ;;
  *"kafka-topics.sh"*"--describe"*) cat "$STUB_DIR/describe" ;;
  *"cat > /tmp/btl-reassign.json"*) cat > "$STUB_DIR/plan.json" ;;
  *"--verify"*) echo "Reassignment of partition crypto.trades-0 is completed." ;;
  *"apply -f "*"broker-pool.yaml"*) echo "0 1 2" > "$STUB_DIR/brokers" ;;
  *"delete kafkanodepool brokers"*) echo "0" > "$STUB_DIR/brokers" ;;
  *"apply -f -"*) cat > "$STUB_DIR/applied-$(cat "$STUB_DIR/brokers" | tr -d ' ').yaml" ;;
esac
exit 0
"""


@pytest.fixture()
def stubs(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "kubectl").write_text(KUBECTL_STUB, encoding="utf-8")
    # kustomize: print which directory was built; sleep: return at once.
    (bin_dir / "kustomize").write_text('#!/usr/bin/env bash\necho "built ${@: -1}"\n', encoding="utf-8")
    (bin_dir / "sleep").write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
    for tool in bin_dir.iterdir():
        tool.chmod(0o755)
    (tmp_path / "describe").write_text(DESCRIBE, encoding="utf-8")
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "STUB_DIR": str(tmp_path),
        "STUB_LOG": str(tmp_path / "log"),
        "ENV_FILE": str(tmp_path / ".env"),
        "RAISE_MEMORY": "0",
    }
    env.pop("KAFKA_BROKERS", None)
    return tmp_path, env


def test_kafka_3_adds_brokers_then_moves_replicas_then_applies_overlay(stubs) -> None:
    tmp_path, env = stubs
    (tmp_path / "brokers").write_text("0\n", encoding="utf-8")
    (tmp_path / ".env").write_text("MINIO_ROOT_USER=x\n", encoding="utf-8")
    result = subprocess.run(
        ["bash", str(SCRIPT), "3"], cwd=ROOT, capture_output=True, text=True, env=env
    )
    assert result.returncode == 0, result.stderr + result.stdout

    plan = json.loads((tmp_path / "plan.json").read_text(encoding="utf-8"))
    replicas = {(p["topic"], p["partition"]): p["replicas"] for p in plan["partitions"]}
    # Rotated so each partition gets a different leader.
    assert replicas == {
        ("crypto.trades", 0): [0, 1, 2],
        ("crypto.trades", 1): [1, 2, 0],
        ("crypto.trades", 2): [2, 0, 1],
        ("fx.dxy", 0): [0, 1, 2],
    }
    log = (tmp_path / "log").read_text(encoding="utf-8")
    assert log.index("broker-pool.yaml") < log.index("--execute") < log.index("apply -f -")
    applied = (tmp_path / "applied-012.yaml").read_text(encoding="utf-8")
    assert applied.startswith("built") and applied.strip().endswith("infra/kafka-3")
    env_text = (tmp_path / ".env").read_text(encoding="utf-8")
    assert "MINIO_ROOT_USER=x" in env_text and "KAFKA_BROKERS=3" in env_text


def test_kafka_1_lowers_min_insync_before_moving_replicas_back(stubs) -> None:
    tmp_path, env = stubs
    (tmp_path / "brokers").write_text("0 1 2\n", encoding="utf-8")
    (tmp_path / ".env").write_text("KAFKA_BROKERS=3\n", encoding="utf-8")
    result = subprocess.run(
        ["bash", str(SCRIPT), "1"], cwd=ROOT, capture_output=True, text=True, env=env
    )
    assert result.returncode == 0, result.stderr + result.stdout

    plan = json.loads((tmp_path / "plan.json").read_text(encoding="utf-8"))
    assert {tuple(p["replicas"]) for p in plan["partitions"]} == {(0,)}
    log = (tmp_path / "log").read_text(encoding="utf-8")
    assert log.index("apply -f -") < log.index("min.insync.replicas=1") < log.index("--execute")
    assert log.index("--execute") < log.index("delete kafkanodepool brokers")
    applied = (tmp_path / "applied-012.yaml").read_text(encoding="utf-8")
    assert applied.strip().endswith("infra/k8s")
    assert (tmp_path / ".env").read_text(encoding="utf-8").strip() == "KAFKA_BROKERS=1"
