"""Binance USDM-Futures order-book depth recorder.

DepthRecorder runs an async WS loop per symbol, subscribing to the
@depth20@100ms Partial Book Depth Stream (clean top-20 full snapshot every
100ms). Each snapshot is validated against book invariants and buffered.

Disk work never runs on a symbol's message loop, so a slow disk cannot delay
WebSocket ping/pong and drop connections. Three background tasks do it, each
handing the blocking part to a worker thread:

  flush     every ``flush_interval_s``: write the buffered rows as new
            fragment files. Cost depends only on the new rows.
  rollover  when the UTC date changes: merge the fragments of every finished
            day into that day's canonical ``<date>.parquet``.
  cleanup   hourly: prune files past the retention window.

A day therefore has no canonical file until it is over (or the recorder is
stopped cleanly); read it with ``parquet_io.read_depth_day`` meanwhile.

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
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from .parquet_io import (
    MAX_BUFFER,
    compact_pending,
    pending_days,
    prune_old,
    write_depth_fragments,
)

_DEFAULT_WS_BASE = "wss://fstream.binance.com/ws"
_CLEANUP_INTERVAL_S = 3600  # prune retention hourly
_ROLLOVER_POLL_S = 30  # how often the UTC date is checked for a day change


def _today_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def validate_book(bids: list[list[float]], asks: list[list[float]]) -> bool:
    """Return True iff the snapshot satisfies all book invariants.

    Args:
        bids: list of ``[price, qty]`` levels, best bid first.
        asks: list of ``[price, qty]`` levels, best ask first.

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
        # One flush at a time, so that when a flush returns no earlier flush
        # is still writing.
        self._flush_lock = asyncio.Lock()
        # Compaction and pruning rewrite and delete shared files. They run in
        # worker threads, which outlive a cancelled task, so the exclusion has
        # to be a thread lock rather than an asyncio one.
        self._io_lock = threading.Lock()
        # UTC date whose fragments are still accumulating.
        self._open_date: str | None = None

    def _on_depth(self, symbol: str, data: dict) -> None:
        ts = int(time.time() * 1000)
        bids = [[float(p), float(q)] for p, q in (data.get("b", []) or [])[:20]]
        asks = [[float(p), float(q)] for p, q in (data.get("a", []) or [])[:20]]
        if not validate_book(bids, asks):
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

    def _requeue(self, rows_by_symbol: dict[str, list[dict]]) -> None:
        """Put unwritten rows back in front of whatever arrived since."""
        for symbol, rows in rows_by_symbol.items():
            if not rows:
                continue
            merged = rows + self._depth_buf.get(symbol, [])
            if len(merged) > MAX_BUFFER:
                print(
                    f"  [flush:depth] WARNING: {symbol} dropping "
                    f"{len(merged) - MAX_BUFFER} oldest unwritten rows (buffer cap)",
                    flush=True,
                )
                merged = merged[-MAX_BUFFER:]
            self._depth_buf[symbol] = merged

    async def _flush(self) -> None:
        """Write the buffered rows as fragments, off the event loop.

        The buffers are swapped for empty ones before the first ``await``, so
        snapshots that arrive during the write go to the new lists: none is
        lost and none is written twice. Rows whose write failed, or was
        cancelled, go back to the front of the buffer for the next flush.
        """
        async with self._flush_lock:
            taken: dict[str, list[dict]] = {}
            for symbol, rows in self._depth_buf.items():
                if rows:
                    taken[symbol] = rows
                    self._depth_buf[symbol] = []
            self._last_flush = time.time()
            if not taken:
                return
            # write_depth_fragments empties the entries it wrote. If this task
            # is cancelled the worker thread keeps running, so `taken` cannot
            # be trusted then; requeue from this copy instead. Rows the thread
            # did write get written again later, and compaction de-duplicates.
            everything = dict(taken)
            try:
                await asyncio.to_thread(write_depth_fragments, taken, self._data_root)
            except BaseException:
                self._requeue(everything)
                raise
            self._requeue(taken)

    def _locked(self, fn, *args):
        with self._io_lock:
            return fn(*args)

    async def _cleanup(self) -> None:
        """Prune files older than retention_days (no-op if retention disabled)."""
        if self.retention_days is not None:
            await asyncio.to_thread(self._locked, prune_old, self._data_root, self.retention_days)
        self._last_cleanup = time.time()

    async def _compact(self, before: str | None) -> tuple[int, int]:
        return await asyncio.to_thread(self._locked, compact_pending, self._data_root, before)

    async def _close_past_days(self, today: str) -> bool:
        """Flush, then compact every day before ``today``. True when none is left.

        False means something is still outstanding - a compaction failed, or
        rows of a past day are still unwritten - and the caller should try
        again rather than consider those days closed.
        """
        await self._flush()
        attempted, failed = await self._compact(today)
        left = await asyncio.to_thread(pending_days, self._data_root, today)
        midnight_ms = int(
            datetime.strptime(today, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000
        )
        unwritten = [
            s for s, rows in self._depth_buf.items() if rows and rows[0]["timestamp_ms"] < midnight_ms
        ]
        if failed or left or unwritten:
            print(
                f"  [compact:depth] days before {today} not closed yet: {attempted} attempted, "
                f"{failed} failed, {len(left)} still pending, "
                f"{len(unwritten)} symbol(s) with unwritten rows",
                flush=True,
            )
            return False
        return True

    async def _flush_loop(self) -> None:
        while True:
            await asyncio.sleep(self.flush_interval_s)
            try:
                await self._flush()
            except Exception as e:
                print(f"  [flush:depth] ERROR: {type(e).__name__}: {e}", flush=True)

    async def _rollover_loop(self, poll_s: float = _ROLLOVER_POLL_S) -> None:
        """Compact finished days when the UTC date changes.

        ``_open_date`` only advances once every earlier day is fully closed,
        so a failure is retried on the next poll instead of a day later. All
        earlier dates are swept, not just yesterday, in case the process was
        suspended across more than one midnight.
        """
        self._open_date = _today_utc()
        while True:
            await asyncio.sleep(poll_s)
            today = _today_utc()
            if today == self._open_date:
                continue
            try:
                if await self._close_past_days(today):
                    self._open_date = today
            except Exception as e:
                print(
                    f"  [compact:depth] ERROR: day rollover failed "
                    f"({type(e).__name__}: {e}) - retrying in {poll_s}s",
                    flush=True,
                )

    async def _cleanup_loop(self) -> None:
        while True:
            await asyncio.sleep(_CLEANUP_INTERVAL_S)
            try:
                await self._cleanup()
            except Exception as e:
                print(f"  [cleanup] ERROR: {type(e).__name__}: {e}", flush=True)

    async def close(self) -> None:
        """Flush what is buffered and compact every pending day, today included.

        After a clean stop each recorded day is a single canonical file. After
        a crash the fragments are still on disk and the next start (or the
        next day change) merges them.
        """
        await self._flush()
        await self._compact(None)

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
            except Exception as e:
                print(f"  [{label}] {symbol} reconnect: {e}", flush=True)
                await asyncio.sleep(5)

    async def run(self) -> None:
        """Record until cancelled, then flush and compact (see :meth:`close`)."""
        print(f"DepthRecorder: {len(self.symbols)} symbols x depth20@100ms")
        print(f"  depth -> {self._data_root}")
        if self.retention_days is not None:
            print(f"  rolling {self.retention_days}-day retention")
        else:
            print("  retention disabled (files kept forever)")

        # Prune on start, then merge fragments a previous run left behind for
        # days that are already over.
        await self._cleanup()
        attempted, failed = await self._compact(_today_utc())
        if attempted:
            print(
                f"  [compact:depth] startup: {attempted} unfinished day(s) found, "
                f"{failed} failed",
                flush=True,
            )

        tasks = [
            asyncio.create_task(self._flush_loop()),
            asyncio.create_task(self._rollover_loop()),
            asyncio.create_task(self._cleanup_loop()),
        ] + [
            asyncio.create_task(self._connect_ws(s, "depth20@100ms", self._on_depth, "depth"))
            for s in self.symbols
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.close()
