#!/usr/bin/env python3
"""Dump every trade-topic record produced since --since-ms (Kafka timestamp) as JSONL.

Used by the fault-injection runs to rebuild the reference bars that
``streaming.tools.exactly_once_check`` compares with Cassandra.

    python infra/fault_injection/demo/dump_kafka.py --since-ms 1765680000000 --out trades.jsonl
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

from confluent_kafka import Consumer, TopicPartition  # noqa: E402

from common.contracts import TRADE_TOPICS  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--since-ms", type=int, required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    consumer = Consumer(
        {"bootstrap.servers": args.bootstrap, "group.id": "fault-dump", "enable.auto.commit": False}
    )
    metadata = consumer.list_topics(timeout=10)
    wanted = [
        TopicPartition(topic, partition, args.since_ms)
        for topic in TRADE_TOPICS
        if topic in metadata.topics
        for partition in metadata.topics[topic].partitions
    ]
    starts = consumer.offsets_for_times(wanted, timeout=10)
    ends = {}
    for tp in starts:
        _, high = consumer.get_watermark_offsets(tp, timeout=10)
        ends[(tp.topic, tp.partition)] = high
    todo = [tp for tp in starts if tp.offset >= 0 and tp.offset < ends[(tp.topic, tp.partition)]]
    consumer.assign(todo)
    remaining = {(tp.topic, tp.partition) for tp in todo}
    written = 0
    with open(args.out, "w", encoding="utf-8") as handle:
        while remaining:
            message = consumer.poll(5)
            if message is None:
                break
            if message.error():
                continue
            key = (message.topic(), message.partition())
            handle.write(message.value().decode("utf-8") + "\n")
            written += 1
            if message.offset() + 1 >= ends[key]:
                remaining.discard(key)
    consumer.close()
    print(f"{written} records -> {args.out}")


if __name__ == "__main__":
    main()
