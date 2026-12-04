#!/usr/bin/env python3
"""Print the speed-layer demo output (Parquet written by ``streaming/job.py --output-mode parquet``).

Each upsert appends a new version of a row, so for every table we keep only the latest
version per primary key (largest ``updated_at``), exactly what Cassandra would hold.

    python scripts/show_speed_output.py --path data/speed
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

# Primary keys as in contracts/cassandra.cql (partition + clustering columns).
KEYS = {
    "ohlcv_1m": ["symbol", "day", "window_start"],
    "ohlcv_5m": ["symbol", "day", "window_start"],
    "indicators_latest": ["symbol"],
    "alerts_by_day": ["day", "alert_time", "symbol", "alert_id"],
}

COLUMNS = {
    "ohlcv_1m": ["symbol", "window_start", "open", "high", "low", "close", "volume", "vwap", "trade_count"],
    "ohlcv_5m": ["symbol", "window_start", "open", "high", "low", "close", "volume", "vwap", "trade_count"],
    "indicators_latest": ["symbol", "window_start", "close", "sma_5", "rsi_14", "macd", "zscore_30m"],
    "alerts_by_day": ["alert_time", "symbol", "alert_type", "severity", "price", "message"],
}

TITLES = {
    "ohlcv_1m": "Nến 1 phút (ohlcv_1m)",
    "ohlcv_5m": "Nến 5 phút (ohlcv_5m)",
    "indicators_latest": "Chỉ báo mới nhất mỗi mã (indicators_latest)",
    "alerts_by_day": "Cảnh báo (alerts_by_day)",
}


def latest(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    return df.sort_values("updated_at").drop_duplicates(keys, keep="last") if "updated_at" in df else df


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--path", default="data/speed", help="--parquet-path given to streaming/job.py")
    parser.add_argument("--rows", type=int, default=8, help="rows to print per table")
    args = parser.parse_args()

    root = Path(args.path)
    if not root.exists():
        print(f"Không thấy {root}. Chạy 'make demo-b' trước.")
        return 1

    pd.set_option("display.width", 160)
    pd.set_option("display.max_columns", 20)
    pd.set_option("display.float_format", lambda v: f"{v:,.4f}")
    for table, keys in KEYS.items():
        folder = root / table
        if not folder.exists():
            print(f"\n== {TITLES[table]}: chưa có dữ liệu")
            continue
        raw = pd.read_parquet(folder)
        df = latest(raw, keys)
        sort_col = "alert_time" if table == "alerts_by_day" else "window_start"
        df = df.sort_values(["symbol", sort_col]) if table != "alerts_by_day" else df.sort_values(sort_col)
        print(f"\n== {TITLES[table]}: {len(df)} dòng (từ {len(raw)} lần upsert)")
        print(df[COLUMNS[table]].head(args.rows).to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
