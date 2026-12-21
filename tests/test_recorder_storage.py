"""DepthRecorder's disk work: flush, day rollover, startup recovery, clean stop."""
import asyncio
import json
import sys
import threading
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from binance_depth import recorder as recorder_mod
from binance_depth.parquet_io import list_fragments, pending_days, write_depth_fragments
from binance_depth.recorder import DepthRecorder

TODAY = datetime.now(timezone.utc)
TODAY_STR = TODAY.strftime("%Y-%m-%d")
YESTERDAY_STR = (TODAY - timedelta(days=1)).strftime("%Y-%m-%d")
MIDNIGHT_MS = int(TODAY.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)
SNAPSHOT = {"b": [["100.0", "1.0"]], "a": [["101.0", "1.0"]]}


def _row(ts):
    return {"timestamp_ms": ts, "bids": "[[100.0, 1.0]]", "asks": "[[101.0, 1.0]]",
            "bid_depth": 1.0, "ask_depth": 1.0}


async def test_flush_writes_a_fragment_and_empties_the_buffer(tmp_path):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", SNAPSHOT)

    await r._flush()

    assert r._depth_buf["BTCUSDT"] == []
    assert len(list_fragments(tmp_path, "BTCUSDT", TODAY_STR)) == 1


async def test_flush_runs_the_write_off_the_event_loop(tmp_path, monkeypatch):
    """A slow disk must not block message handling: the write is in a thread."""
    seen = {}

    def spy(buffer, root):
        seen["thread"] = threading.current_thread()
        return write_depth_fragments(buffer, root)

    monkeypatch.setattr(recorder_mod, "write_depth_fragments", spy)
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", SNAPSHOT)

    await r._flush()

    assert seen["thread"] is not threading.main_thread()


async def test_snapshots_arriving_during_a_flush_are_kept_for_the_next_one(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", SNAPSHOT)
    writing, release = threading.Event(), threading.Event()

    def slow_write(buffer, root):
        writing.set()
        release.wait(5)
        return write_depth_fragments(buffer, root)

    monkeypatch.setattr(recorder_mod, "write_depth_fragments", slow_write)
    flush = asyncio.create_task(r._flush())
    await asyncio.to_thread(writing.wait, 5)

    r._on_depth("BTCUSDT", SNAPSHOT)  # arrives mid-write
    release.set()
    await flush

    assert len(r._depth_buf["BTCUSDT"]) == 1
    (frag,) = list_fragments(tmp_path, "BTCUSDT", TODAY_STR)
    assert len(pd.read_parquet(frag)) == 1


async def test_failed_flush_puts_rows_back_ahead_of_newer_ones(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._depth_buf["BTCUSDT"] = [_row(MIDNIGHT_MS + 1)]

    def failing_write(buffer, root):
        r._depth_buf["BTCUSDT"].append(_row(MIDNIGHT_MS + 2))  # arrives mid-write
        return 0  # nothing written: rows stay in `buffer`

    monkeypatch.setattr(recorder_mod, "write_depth_fragments", failing_write)

    await r._flush()

    assert [x["timestamp_ms"] for x in r._depth_buf["BTCUSDT"]] == [MIDNIGHT_MS + 1, MIDNIGHT_MS + 2]


async def test_cancelled_flush_does_not_lose_rows(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", SNAPSHOT)
    writing, release = threading.Event(), threading.Event()

    def slow_write(buffer, root):
        writing.set()
        release.wait(5)
        return 0

    monkeypatch.setattr(recorder_mod, "write_depth_fragments", slow_write)
    flush = asyncio.create_task(r._flush())
    await asyncio.to_thread(writing.wait, 5)

    flush.cancel()
    with pytest.raises(asyncio.CancelledError):
        await flush
    release.set()

    assert len(r._depth_buf["BTCUSDT"]) == 1


async def test_day_change_turns_yesterdays_fragments_into_one_file(tmp_path):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(MIDNIGHT_MS - 2000)]}, tmp_path)
    r._depth_buf["BTCUSDT"] = [_row(MIDNIGHT_MS - 1000), _row(MIDNIGHT_MS + 1000)]

    assert await r._close_past_days(TODAY_STR) is True

    df = pd.read_parquet(tmp_path / "BTCUSDT" / f"{YESTERDAY_STR}.parquet")
    assert df["timestamp_ms"].tolist() == [MIDNIGHT_MS - 2000, MIDNIGHT_MS - 1000]
    # today stays open: fragments only, no canonical file yet
    assert pending_days(tmp_path) == [("BTCUSDT", TODAY_STR)]
    assert not (tmp_path / "BTCUSDT" / f"{TODAY_STR}.parquet").exists()


async def test_day_is_not_closed_while_its_rows_are_still_unwritten(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._depth_buf["BTCUSDT"] = [_row(MIDNIGHT_MS - 1000)]
    monkeypatch.setattr(recorder_mod, "write_depth_fragments", lambda buffer, root: 0)

    assert await r._close_past_days(TODAY_STR) is False


class _EndOfTest(BaseException):
    """Ends the otherwise endless rollover loop."""


async def test_rollover_loop_retries_until_the_day_is_closed(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    dates = [YESTERDAY_STR, TODAY_STR, TODAY_STR, TODAY_STR]

    def today_utc():
        if not dates:
            raise _EndOfTest
        return dates.pop(0)

    monkeypatch.setattr(recorder_mod, "_today_utc", today_utc)
    outcomes = [False, True]
    calls = []

    async def close_past_days(today):
        calls.append(today)
        return outcomes.pop(0)

    monkeypatch.setattr(r, "_close_past_days", close_past_days)

    with pytest.raises(_EndOfTest):
        await r._rollover_loop(poll_s=0)

    assert calls == [TODAY_STR, TODAY_STR]  # failed once, retried, then stopped asking
    assert r._open_date == TODAY_STR


class _HangingWS:
    """Delivers its messages, then stays connected and silent."""

    def __init__(self, messages):
        self._messages = list(messages)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self._messages:
            return self._messages.pop(0)
        await asyncio.Event().wait()


async def test_run_recovers_old_fragments_on_start_and_compacts_on_stop(tmp_path, monkeypatch):
    write_depth_fragments({"BTCUSDT": [_row(MIDNIGHT_MS - 1000)]}, tmp_path)  # left by a crash
    delivered = asyncio.Event()

    def fake_connect(url, ping_interval=None):
        delivered.set()
        return _HangingWS([json.dumps(SNAPSHOT)])

    monkeypatch.setitem(sys.modules, "websockets", type("M", (), {"connect": staticmethod(fake_connect)}))
    r = DepthRecorder(["BTCUSDT"], tmp_path, flush_interval_s=10_000)

    run = asyncio.create_task(r.run())
    await asyncio.wait_for(delivered.wait(), 5)
    for _ in range(100):
        if r._depth_buf["BTCUSDT"]:
            break
        await asyncio.sleep(0.01)
    # startup recovery already merged yesterday, before any connection
    assert (tmp_path / "BTCUSDT" / f"{YESTERDAY_STR}.parquet").exists()

    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    # the snapshot was never flushed by the timer; stopping wrote and compacted it
    assert pending_days(tmp_path) == []
    today_files = sorted(p.name for p in (tmp_path / "BTCUSDT").glob("*.parquet"))
    assert len(today_files) == 2 and f"{YESTERDAY_STR}.parquet" in today_files
    newest = max((tmp_path / "BTCUSDT").glob("*.parquet"), key=lambda p: p.name)
    assert len(pd.read_parquet(newest)) == 1
