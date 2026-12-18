"""Yahoo Finance poller: gold futures and the dollar index -> ``gold.quotes``, ``fx.dxy``.

Yahoo has no streaming API; every ``interval`` seconds the poller downloads today's
1-minute candles and publishes, per ticker, the close of every *complete* candle it has
not published yet (``candle_quotes``). The newest row is still forming and is held back
until a later row exists, so each minute is sent once with its final close and volume.
Publishing only the newest row per poll (the first version) skipped minutes whenever
Yahoo's newest candle advanced by two between polls, and sent a forming candle several
times, so its volume was counted more than once in the speed layer.

Yahoo data for COMEX/ICE are delayed by about 10 minutes, so these quotes reach Kafka
late; the speed layer reads them in its ``*-delayed`` queries (20-minute watermark).

Contract symbols are mapped to Yahoo tickers by ``common.contracts.YAHOO_TICKERS``
(``DXY`` is ``DX-Y.NYB`` on Yahoo). The dollar index has no volume, so its quotes carry
``volume = 0``.
"""

from __future__ import annotations

import logging
import math
import threading
from typing import Any

from common.contracts import INSTRUMENTS, YAHOO_TICKERS, make_trade

from ..base import BaseProducer, KafkaSink, now_ms

LOGGER = logging.getLogger(__name__)

DEFAULT_SYMBOLS = ("GC=F", "DXY")
#: Most candles published per ticker in one poll: after an outage, only the last ones are
#: still inside the speed layer's 20-minute delayed watermark; the batch layer reads the
#: day from the yfinance backfill anyway.
MAX_BACKLOG = 10


def yahoo_ticker(symbol: str) -> str:
    return YAHOO_TICKERS.get(symbol, symbol)


def _ticker_frame(frame: Any, ticker: str, single: bool) -> Any:
    """Columns of one ticker from ``yf.download`` output.

    yfinance returns ``(ticker, field)`` MultiIndex columns when ``group_by="ticker"``
    (and, since 0.2.48, even for a single ticker); older versions return flat columns
    for one ticker. Both shapes are accepted.
    """
    columns = frame.columns
    if getattr(columns, "nlevels", 1) > 1:
        if ticker in columns.get_level_values(0):
            return frame[ticker]
        return frame.xs(ticker, axis=1, level=1)
    if single:
        return frame
    raise KeyError(ticker)


def _row_quote(symbol: str, row: Any, ingest_time: int) -> dict[str, Any]:
    volume = row.get("Volume", 0.0)
    volume = 0.0 if volume is None or math.isnan(float(volume)) else float(volume)
    instrument = INSTRUMENTS.get(symbol)
    return make_trade(
        symbol=symbol,
        asset_class=instrument.asset_class if instrument else "equity",
        event_time=int(row.name.timestamp() * 1000),
        price=float(row["Close"]),
        volume=volume,
        source="yahoo",
        ingest_time=ingest_time,
        metadata={"ticker": yahoo_ticker(symbol)},
    )


def candle_quotes(
    frame: Any,
    symbols: list[str],
    last_sent: dict[str, int],
    ingest_time: int | None = None,
    max_backlog: int = MAX_BACKLOG,
) -> list[dict[str, Any]]:
    """Complete candles newer than ``last_sent[symbol]`` -> contract trades, oldest first.

    ``last_sent`` maps symbol -> event_time (ms) of the newest candle already published
    and is updated in place. A symbol not in it yet (first poll) starts with its newest
    complete candle only, not the whole day.
    """
    ingest_time = ingest_time if ingest_time is not None else now_ms()
    records: list[dict[str, Any]] = []
    if frame is None or len(frame) == 0:
        return records
    for symbol in symbols:
        try:
            rows = _ticker_frame(frame, yahoo_ticker(symbol), single=len(symbols) == 1)
            # The last row is the forming minute (often NaN until its first trade).
            complete = rows.iloc[:-1].dropna(subset=["Close"])
            if len(complete) == 0:
                continue
            starts = [int(ts.timestamp() * 1000) for ts in complete.index]
            if symbol in last_sent:
                fresh = [i for i, start in enumerate(starts) if start > last_sent[symbol]]
            else:
                fresh = [len(starts) - 1]
            for i in fresh[-max_backlog:]:
                records.append(_row_quote(symbol, complete.iloc[i], ingest_time))
            if fresh:
                last_sent[symbol] = starts[fresh[-1]]
        except (KeyError, IndexError, TypeError, ValueError):
            LOGGER.warning("no usable Yahoo row for %s", symbol)
    return records


def latest_quotes(
    frame: Any,
    symbols: list[str],
    ingest_time: int | None = None,
) -> list[dict[str, Any]]:
    """Newest non-empty row per symbol (the forming minute included) -> contract trades."""
    ingest_time = ingest_time if ingest_time is not None else now_ms()
    records: list[dict[str, Any]] = []
    if frame is None or len(frame) == 0:
        return records
    for symbol in symbols:
        try:
            rows = _ticker_frame(frame, yahoo_ticker(symbol), single=len(symbols) == 1)
            rows = rows.dropna(subset=["Close"])
            if len(rows) == 0:
                continue
            records.append(_row_quote(symbol, rows.iloc[-1], ingest_time))
        except (KeyError, IndexError, TypeError, ValueError):
            LOGGER.warning("no usable Yahoo row for %s", symbol)
    return records


class YahooProducer(BaseProducer):
    source = "yahoo"

    def __init__(
        self,
        kafka: KafkaSink,
        symbols: list[str] | None = None,
        interval: float = 60.0,
    ) -> None:
        super().__init__(kafka)
        self.symbols = [symbol.upper() for symbol in (symbols or DEFAULT_SYMBOLS)]
        self.interval = interval
        #: symbol -> start (ms) of the newest candle published; lost on restart, which
        #: then resumes from the newest complete candle.
        self.last_sent: dict[str, int] = {}

    def download(self) -> Any:
        import yfinance as yf

        return yf.download(
            tickers=[yahoo_ticker(symbol) for symbol in self.symbols],
            period="1d",
            interval="1m",
            progress=False,
            auto_adjust=False,
            group_by="ticker",
            threads=False,
        )

    def poll_once(self) -> int:
        records = candle_quotes(self.download(), self.symbols, self.last_sent)
        return sum(1 for record in records if self.publish(record))

    def run(self, stop_event: threading.Event) -> None:
        self.poll_forever(self.poll_once, self.interval, stop_event)
