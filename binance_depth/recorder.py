"""Binance USDM-Futures order-book depth recorder.

DepthRecorder runs an async WS loop per symbol, subscribing to the
@depth20@100ms Partial Book Depth Stream (clean top-20 full snapshot every
100ms). Each snapshot is validated against book invariants and buffered.

Disk work never runs on a symbol's message loop, so a slow disk cannot delay
WebSocket ping/pong and drop connections. Three background tasks do it, each
handing the blocking part to a worker thread:

  flush     every ``flush_interval_s``: write the buffered rows as new
            fragment files. Cost depends only on the new rows.
  rollover  at startup and when the UTC date changes: merge the fragments of
            every finished day into that day's canonical ``<date>.parquet``.
  cleanup   at startup and hourly: prune files past the retention window.

A day therefore has no canonical file until it is over; read it with
``parquet_io.read_depth_day`` meanwhile. Stopping only writes what is
buffered: it does not merge, so a restart costs seconds of data, not a merge.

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
    remove_stale_tmp,
    write_depth_fragments,
)

_DEFAULT_WS_BASE = "wss://fstream.binance.com/ws"
_CLEANUP_INTERVAL_S = 3600  # prune retention hourly
_ROLLOVER_POLL_S = 30  # how often the UTC date is checked for a day change
_ROLLOVER_RETRY_MAX_S = 600  # longest wait between attempts to close a finished day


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
        # UTC date before which every day is known to be closed (None until
        # the first sweep after startup has succeeded).
        self._open_date: str | None = None
        # Rows close() could not write; non-zero means the stop lost data.
        self.unwritten_rows = 0
        self._last_ts: dict[str, int] = {}
        # Snapshots discarded because the buffer overflowed (per symbol).
        self.overflow_dropped = {s: 0 for s in self.symbols}

    def _on_depth(self, symbol: str, data: dict) -> None:
        # timestamp_ms identifies a row: rows with the same value are merged
        # into one. Two snapshots handled in the same millisecond (frames that
        # arrived together, or a loop that was briefly busy) would collapse,
        # so each one is stamped at least 1 ms after the previous. A clock
        # stepped back by more than a second is left alone rather than chased.
        ts = int(time.time() * 1000)
        last = self._last_ts.get(symbol, 0)
        if last - 1000 < ts <= last:
            ts = last + 1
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
        self._last_ts[symbol] = ts
        buf = self._depth_buf[symbol]
        buf.append({
            "timestamp_ms": ts, "bids": json.dumps(bids), "asks": json.dumps(asks),
            "bid_depth": sum(q for _, q in bids), "ask_depth": sum(q for _, q in asks),
        })
        # Normally a flush empties this every flush interval. It only grows
        # this far if writes are stuck (a hung disk); without a bound the
        # process would be killed for memory and lose everything it holds.
        if len(buf) > 2 * MAX_BUFFER:
            dropped = len(buf) - MAX_BUFFER
            del buf[:dropped]
            self.overflow_dropped[symbol] += dropped
            print(
                f"  [depth:{symbol}] ERROR: writes are not completing - dropped the "
                f"{dropped} oldest buffered snapshots "
                f"(total {self.overflow_dropped[symbol]}); these are lost",
                flush=True,
            )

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
        lost and none is written twice. Rows whose write failed go back to the
        front of the buffer for the next flush.

        A worker thread cannot be interrupted. If this task is cancelled
        mid-write it waits for the thread to finish before re-raising, so no
        write is still in flight once ``_flush`` has returned or raised.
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
            write = asyncio.ensure_future(
                asyncio.to_thread(write_depth_fragments, taken, self._data_root)
            )
            try:
                await asyncio.shield(write)
            except asyncio.CancelledError:
                while not write.done():
                    try:
                        await asyncio.shield(write)
                    except asyncio.CancelledError:
                        continue  # cancelled again: still wait for the thread
                    except Exception:
                        break
                if not write.cancelled() and write.exception() is not None:
                    print(f"  [flush:depth] ERROR: {write.exception()!r}", flush=True)
                raise
            finally:
                # write_depth_fragments emptied the entries it wrote; what is
                # left in `taken` was not written.
                self._requeue(taken)

    def _locked(self, fn, *args):
        with self._io_lock:
            return fn(*args)

    async def _cleanup(self) -> None:
        """Remove dead tmp files; prune files older than retention_days if set."""
        await asyncio.to_thread(self._locked, remove_stale_tmp, self._data_root)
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
            s
            for s, rows in self._depth_buf.items()
            if any(r["timestamp_ms"] < midnight_ms for r in rows)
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
        """Close finished days: once at startup, then at each UTC date change.

        The first pass, right after startup, merges what a previous run left
        behind for days that are already over. It runs here, in the
        background, so that a restart reconnects at once instead of waiting
        for a merge.

        ``_open_date`` is the date up to which every earlier day is known to
        be closed. It only advances when a pass leaves nothing outstanding, so
        a failure - at startup or at a date change - is retried instead of
        waiting a day. All earlier dates are swept, not just yesterday, in
        case the process was suspended across more than one midnight. Retries
        back off, up to ``_ROLLOVER_RETRY_MAX_S``, so a day that cannot be
        closed (a file that can be neither read nor moved) does not turn into
        a busy loop.
        """
        failures = 0
        while True:
            today = _today_utc()
            if today != self._open_date:
                try:
                    closed = await self._close_past_days(today)
                except Exception as e:
                    closed = False
                    print(
                        f"  [compact:depth] ERROR: closing days before {today} failed "
                        f"({type(e).__name__}: {e})",
                        flush=True,
                    )
                if closed:
                    self._open_date = today
                    failures = 0
                else:
                    failures += 1
            await asyncio.sleep(
                min(poll_s * 2 ** min(failures, 10), max(poll_s, _ROLLOVER_RETRY_MAX_S))
            )

    async def _cleanup_loop(self) -> None:
        """Prune at startup, then hourly."""
        while True:
            try:
                await self._cleanup()
            except Exception as e:
                print(f"  [cleanup] ERROR: {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(_CLEANUP_INTERVAL_S)

    async def close(self) -> int:
        """Write what is still buffered. Returns the number of rows it could not write.

        Today's fragments are left as fragments. Merging them here would keep
        the process alive, already disconnected, for as long as the merge
        takes, and every second of that is depth that is never recorded. They
        are merged when the UTC date changes, by this process or the next one.
        """
        await self._flush()
        self.unwritten_rows = sum(len(rows) for rows in self._depth_buf.values())
        if self.unwritten_rows:
            print(
                f"  [flush:depth] ERROR: stopping with {self.unwritten_rows} rows that could "
                f"not be written - these snapshots are lost",
                flush=True,
            )
        return self.unwritten_rows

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
        """Record until cancelled, then write what is buffered (see :meth:`close`)."""
        print(f"DepthRecorder: {len(self.symbols)} symbols x depth20@100ms")
        print(f"  depth -> {self._data_root}")
        if self.retention_days is not None:
            print(f"  rolling {self.retention_days}-day retention")
        else:
            print("  retention disabled (files kept forever)")

        # Connections first: pruning and merging what a previous run left
        # behind happen in the background tasks, not ahead of recording.
        tasks = [
            asyncio.create_task(self._connect_ws(s, "depth20@100ms", self._on_depth, "depth"))
            for s in self.symbols
        ] + [
            asyncio.create_task(self._flush_loop()),
            asyncio.create_task(self._rollover_loop()),
            asyncio.create_task(self._cleanup_loop()),
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self.close()
