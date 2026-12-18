#!/usr/bin/env python3
"""Chỉ dùng cho demo: tạo dữ liệu thô (bronze) nhiều ngày cho tầng batch (phần C).

Trên hệ thống thật, bronze do Kafka Connect của A ghi vào MinIO mỗi ngày. Demo trên máy
không có đủ 90+ ngày lịch sử, nên script này sinh dữ liệu giả lập có tương quan (từ
``common.contracts``, cùng nguồn với test của C) và ghi đúng bố cục của Kafka Connect:
``<lake>/bronze/<topic>/dt=YYYY-MM-DD/<topic>+0+0000000000.json``.

    python scripts/demo/demo_seed_bronze.py --lake data/lake --days 150
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # btl-market-lakehouse/

from common.contracts import INSTRUMENTS, synthetic_trades, synthetic_yields  # noqa: E402


def day_of(record: dict) -> str:
    if "day" in record and "event_time" not in record:
        return str(record["day"])[:10]
    return datetime.fromtimestamp(int(record["event_time"]) / 1000, tz=timezone.utc).date().isoformat()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", default="data/lake")
    parser.add_argument("--days", type=int, default=150)
    parser.add_argument("--rows", type=int, default=120_000)
    args = parser.parse_args()

    today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    start = today - timedelta(days=args.days)
    trades = synthetic_trades(rows=args.rows, start=start + timedelta(hours=14, minutes=30), days=args.days)
    yields = synthetic_yields(days=args.days, start=start)

    files: dict[tuple[str, str], list[str]] = defaultdict(list)
    for t in trades:
        files[(INSTRUMENTS[t["symbol"]].topic, day_of(t))].append(json.dumps(t))
    for y in yields:
        files[("rates.yields", day_of(y))].append(json.dumps(y))

    root = Path(args.lake) / "bronze"
    for (topic, day), lines in files.items():
        target = root / topic / f"dt={day}"
        target.mkdir(parents=True, exist_ok=True)
        (target / f"{topic}+0+0000000000.json").write_text("\n".join(lines) + "\n")
    first = start.date().isoformat()
    last = (today - timedelta(days=1)).date().isoformat()
    print(f"bronze: {len(trades)} trade, {len(yields)} lợi suất, {len(files)} file, {first} → {last}")


if __name__ == "__main__":
    main()
