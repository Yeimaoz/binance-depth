"""Binance USDM-Futures order-book depth recorder.

DepthRecorder runs an async WS loop per symbol, subscribing to the
@depth20@100ms Partial Book Depth Stream (clean top-20 full snapshot every
100ms). Each snapshot is validated against book invariants, buffered, and
periodically flushed to date-partitioned parquet via parquet_io.

Use @depth20@100ms (Partial Book Depth Stream), NOT @depth@100ms (Diff Depth
Stream) which only streams changed levels including zero-qty deletions and
cannot be stored as a snapshot without maintaining a local book via sequence
IDs.

timestamp_ms is the LOCAL receive time (when this process parsed the frame),
not an exchange event time. Depth is WS-live-only and cannot be back-filled.
"""
from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path

from .parquet_io import prune_old, write_depth_parquet

_DEFAULT_WS_BASE = "wss://fstream.binance.com/ws"
_CLEANUP_INTERVAL_S = 3600  # prune retention hourly


class DepthRecorder:
    """Records @depth20@100ms snapshots for a set of symbols to parquet.

    Args:
        symbols: list of Binance USDM symbols, e.g. ["BTCUSDT", "ETHUSDT"].
        data_root: directory under which <symbol>/<YYYY-MM-DD>.parquet are written.
        flush_interval_s: seconds between buffer flushes.
        retention_days: if set, files older than this many days are pruned
            hourly; if None, retention pruning is disabled (files kept forever).
        ws_base: Binance WS base URL (override for testing / regional endpoints).
    """

    # Counts of snapshots dropped due to book invariant violations (per symbol).
    invalid_count: dict[str, int]

    def __init__(
        self,
        symbols: list[str],
        data_root: Path,
        *,
        flush_interval_s: int = 60,
        retention_days: int | None = None,
        ws_base: str = _DEFAULT_WS_BASE,
    ):
        self.symbols = list(symbols)
        self.flush_interval_s = flush_interval_s
        self.retention_days = retention_days
        self.ws_base = ws_base.rstrip("/")
        self._data_root = Path(data_root)
        self._depth_buf: dict[str, list[dict]] = {s: [] for s in self.symbols}
        self._last_flush = time.time()
        self._last_cleanup = time.time()
        self.invalid_count = {s: 0 for s in self.symbols}

    @staticmethod
    def _validate_book(bids: list[list[float]], asks: list[list[float]]) -> bool:
        """Return True iff the snapshot satisfies all book invariants.

        Invariants checked:
        1. Both sides non-empty.
        2. All quantities > 0 (no stale zero-qty deletions from diff stream).
        3. Bids sorted descending by price (best bid first).
        4. Asks sorted ascending by price (best ask first).
        5. No duplicate price on the same side.
        6. best_bid < best_ask (no crossed book).
        """
        if not bids or not asks:
            return False
        bid_prices = [p for p, _ in bids]
        ask_prices = [p for p, _ in asks]
        # All qty > 0
        if any(q <= 0 for _, q in bids) or any(q <= 0 for _, q in asks):
            return False
        # Bids descending
        if bid_prices != sorted(bid_prices, reverse=True):
            return False
        # Asks ascending
        if ask_prices != sorted(ask_prices):
            return False
        # No duplicates per side
        if len(bid_prices) != len(set(bid_prices)):
            return False
        if len(ask_prices) != len(set(ask_prices)):
            return False
        # No crossed book
        if bid_prices[0] >= ask_prices[0]:
            return False
        return True

    def _on_depth(self, symbol: str, data: dict) -> None:
        ts = int(time.time() * 1000)
        bids = [[float(p), float(q)] for p, q in (data.get("b", []) or [])[:20]]
        asks = [[float(p), float(q)] for p, q in (data.get("a", []) or [])[:20]]
        if not self._validate_book(bids, asks):
            self.invalid_count[symbol] += 1
            if self.invalid_count[symbol] % 100 == 1:
                best_bid = bids[0][0] if bids else None
                best_ask = asks[0][0] if asks else None
                print(
                    f"  [depth:{symbol}] WARNING: dropped invalid snapshot "
                    f"(best_bid={best_bid}, best_ask={best_ask}, "
                    f"total_dropped={self.invalid_count[symbol]})",
                    flush=True,
                )
            return
        self._depth_buf[symbol].append({
            "timestamp_ms": ts, "bids": json.dumps(bids), "asks": json.dumps(asks),
            "bid_depth": sum(q for _, q in bids), "ask_depth": sum(q for _, q in asks),
        })

    async def _flush(self) -> None:
        write_depth_parquet(self._depth_buf, self._data_root)
        self._last_flush = time.time()

    async def _cleanup(self) -> None:
        """Prune files older than retention_days (no-op if retention disabled)."""
        if self.retention_days is not None:
            prune_old(self._data_root, self.retention_days)
        self._last_cleanup = time.time()

    async def _connect_ws(self, symbol: str, stream: str, handler, label: str) -> None:
        import websockets

        symbol_lower = symbol.lower()
        url = f"{self.ws_base}/{symbol_lower}@{stream}"

        while True:
            try:
                async with websockets.connect(url, ping_interval=20) as ws:
                    print(f"  [{label}] {symbol} connected", flush=True)
                    async for msg in ws:
                        data = json.loads(msg)
                        handler(symbol, data)

                        now = time.time()
                        if now - self._last_flush > self.flush_interval_s:
                            await self._flush()
                        if now - self._last_cleanup > _CLEANUP_INTERVAL_S:
                            await self._cleanup()
            except Exception as e:
                print(f"  [{label}] {symbol} reconnect: {e}", flush=True)
                await asyncio.sleep(5)

    async def run(self) -> None:
        tasks = [
            self._connect_ws(s, "depth20@100ms", self._on_depth, "depth")
            for s in self.symbols
        ]
        print(f"DepthRecorder: {len(self.symbols)} symbols x depth20@100ms")
        print(f"  depth -> {self._data_root}")
        if self.retention_days is not None:
            print(f"  rolling {self.retention_days}-day retention")
        else:
            print("  retention disabled (files kept forever)")

        # Clean up stale files on start.
        await self._cleanup()

        await asyncio.gather(*tasks)
