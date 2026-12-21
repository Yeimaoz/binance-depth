"""DepthRecorder's disk work: flush, day rollover, startup recovery, clean stop."""
import asyncio
import json
import sys
import threading
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from binance_depth import recorder as recorder_mod
from binance_depth.parquet_io import (
    list_fragments,
    pending_days,
    read_depth_day,
    write_depth_fragments,
)
from binance_depth.recorder import DepthRecorder

TODAY = datetime.now(timezone.utc)
TODAY_STR = TODAY.strftime("%Y-%m-%d")
YESTERDAY_STR = (TODAY - timedelta(days=1)).strftime("%Y-%m-%d")
MIDNIGHT_MS = int(TODAY.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1000)
SNAPSHOT = {"b": [["100.0", "1.0"]], "a": [["101.0", "1.0"]]}


def _row(ts):
    return {"timestamp_ms": ts, "bids": "[[100.0, 1.0]]", "asks": "[[101.0, 1.0]]",
            "bid_depth": 1.0, "ask_depth": 1.0}


def test_snapshots_in_the_same_millisecond_get_distinct_timestamps(tmp_path, monkeypatch):
    """timestamp_ms is the merge key: equal values would collapse into one row."""
    monkeypatch.setattr(recorder_mod.time, "time", lambda: 1_800_000_000.000)
    r = DepthRecorder(["BTCUSDT", "ETHUSDT"], tmp_path)

    for _ in range(3):
        r._on_depth("BTCUSDT", SNAPSHOT)
    r._on_depth("ETHUSDT", SNAPSHOT)

    stamps = [row["timestamp_ms"] for row in r._depth_buf["BTCUSDT"]]
    assert stamps == [1_800_000_000_000, 1_800_000_000_001, 1_800_000_000_002]
    assert r._depth_buf["ETHUSDT"][0]["timestamp_ms"] == 1_800_000_000_000  # per symbol


async def test_same_millisecond_snapshots_all_survive_the_merge(tmp_path, monkeypatch):
    real_time = recorder_mod.time.time
    frozen = real_time()
    monkeypatch.setattr(recorder_mod.time, "time", lambda: frozen)
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    for _ in range(5):
        r._on_depth("BTCUSDT", SNAPSHOT)
    monkeypatch.setattr(recorder_mod.time, "time", real_time)

    await r._flush()

    assert len(read_depth_day(tmp_path, "BTCUSDT", TODAY_STR)) == 5


def test_a_clock_stepped_far_back_is_not_chased(tmp_path, monkeypatch):
    now = [1_800_000_000.0]
    monkeypatch.setattr(recorder_mod.time, "time", lambda: now[0])
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", SNAPSHOT)
    now[0] -= 3600

    r._on_depth("BTCUSDT", SNAPSHOT)

    assert r._depth_buf["BTCUSDT"][1]["timestamp_ms"] == 1_799_996_400_000


def test_buffer_is_bounded_when_writes_never_complete(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(recorder_mod, "MAX_BUFFER", 3)
    r = DepthRecorder(["BTCUSDT"], tmp_path)

    for _ in range(7):
        r._on_depth("BTCUSDT", SNAPSHOT)

    assert len(r._depth_buf["BTCUSDT"]) == 3
    assert r.overflow_dropped["BTCUSDT"] == 4  # at 7 rows (over twice the cap) the 4 oldest go
    assert "ERROR: writes are not completing" in capsys.readouterr().out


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


async def test_cancelled_flush_waits_for_the_write_and_does_not_repeat_it(tmp_path, monkeypatch):
    """Cancelling cannot stop the worker thread, so the flush must not return
    while it is still writing: otherwise a later merge misses that fragment."""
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

    flush.cancel()
    await asyncio.sleep(0.05)
    assert not flush.done()  # still waiting for the thread
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await flush

    assert len(list_fragments(tmp_path, "BTCUSDT", TODAY_STR)) == 1  # already on disk
    assert r._depth_buf["BTCUSDT"] == []  # written once, not queued again


async def test_cancelled_flush_keeps_rows_the_write_failed_on(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", SNAPSHOT)
    writing, release = threading.Event(), threading.Event()

    def slow_failed_write(buffer, root):
        writing.set()
        release.wait(5)
        return 0  # nothing written: rows stay in `buffer`

    monkeypatch.setattr(recorder_mod, "write_depth_fragments", slow_failed_write)
    flush = asyncio.create_task(r._flush())
    await asyncio.to_thread(writing.wait, 5)

    flush.cancel()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await flush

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


async def test_day_change_sweeps_every_earlier_day_not_only_yesterday(tmp_path):
    """After being suspended across two midnights, both finished days are closed."""
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    two_days_ago = MIDNIGHT_MS - 86_400_000 - 1000
    r._depth_buf["BTCUSDT"] = [_row(two_days_ago), _row(MIDNIGHT_MS - 1000)]

    assert await r._close_past_days(TODAY_STR) is True

    day_files = sorted(p.name for p in (tmp_path / "BTCUSDT").glob("*.parquet"))
    assert len(day_files) == 2 and all(".frag-" not in n for n in day_files)


async def test_day_is_not_closed_if_any_buffered_row_is_older_than_midnight(tmp_path, monkeypatch):
    """Not just the first row: a clock stepped back can put an old row later."""
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._depth_buf["BTCUSDT"] = [_row(MIDNIGHT_MS + 1000), _row(MIDNIGHT_MS - 1000)]
    monkeypatch.setattr(recorder_mod, "write_depth_fragments", lambda buffer, root: 0)

    assert await r._close_past_days(TODAY_STR) is False


class _EndOfTest(BaseException):
    """Ends the otherwise endless rollover loop."""


def _dates(monkeypatch, dates):
    """_today_utc() returns these in turn, then ends the endless loop."""
    dates = list(dates)

    def today_utc():
        if not dates:
            raise _EndOfTest
        return dates.pop(0)

    monkeypatch.setattr(recorder_mod, "_today_utc", today_utc)


async def test_rollover_loop_sweeps_at_startup_and_again_when_the_date_changes(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    _dates(monkeypatch, [YESTERDAY_STR, YESTERDAY_STR, TODAY_STR, TODAY_STR])
    calls = []

    async def close_past_days(today):
        calls.append(today)
        return True

    monkeypatch.setattr(r, "_close_past_days", close_past_days)

    with pytest.raises(_EndOfTest):
        await r._rollover_loop(poll_s=0)

    assert calls == [YESTERDAY_STR, TODAY_STR]  # once per date, not once per poll


async def test_rollover_loop_retries_a_day_it_could_not_close(tmp_path, monkeypatch):
    """Including the startup sweep: a failure there must not wait for midnight."""
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    _dates(monkeypatch, [TODAY_STR, TODAY_STR, TODAY_STR])
    outcomes = [False, True]
    calls = []

    async def close_past_days(today):
        calls.append(today)
        return outcomes.pop(0)

    monkeypatch.setattr(r, "_close_past_days", close_past_days)

    with pytest.raises(_EndOfTest):
        await r._rollover_loop(poll_s=0)

    assert calls == [TODAY_STR, TODAY_STR]  # failed, retried, then stopped asking
    assert r._open_date == TODAY_STR


async def test_rollover_loop_survives_a_failing_merge(tmp_path, monkeypatch):
    """A day that cannot be closed is retried, not allowed to end the task."""
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    _dates(monkeypatch, [TODAY_STR, TODAY_STR])
    attempts = []

    async def close_past_days(today):
        attempts.append(today)
        raise OSError("disk says no")

    monkeypatch.setattr(r, "_close_past_days", close_past_days)

    with pytest.raises(_EndOfTest):
        await r._rollover_loop(poll_s=0)

    assert attempts == [TODAY_STR, TODAY_STR]
    assert r._open_date is None  # nothing was confirmed closed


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


def _fake_websockets(monkeypatch, on_connect=lambda: None):
    def fake_connect(url, ping_interval=None):
        on_connect()
        return _HangingWS([json.dumps(SNAPSHOT)])

    monkeypatch.setitem(sys.modules, "websockets", type("M", (), {"connect": staticmethod(fake_connect)}))


def _recorded(r, root):
    """Snapshots taken so far: still buffered, or already flushed."""
    return len(r._depth_buf["BTCUSDT"]) + len(list_fragments(root, "BTCUSDT", TODAY_STR))


async def _until(condition, timeout=5.0):
    for _ in range(int(timeout / 0.01)):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


async def test_run_merges_days_left_by_a_crash_and_only_flushes_on_stop(tmp_path, monkeypatch):
    write_depth_fragments({"BTCUSDT": [_row(MIDNIGHT_MS - 1000)]}, tmp_path)  # left by a crash
    _fake_websockets(monkeypatch)
    r = DepthRecorder(["BTCUSDT"], tmp_path, flush_interval_s=10_000)

    run = asyncio.create_task(r.run())
    await _until(lambda: _recorded(r, tmp_path))
    await _until(lambda: (tmp_path / "BTCUSDT" / f"{YESTERDAY_STR}.parquet").exists())

    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    # Stopping left nothing in memory and did not spend time merging the
    # open day: today is still fragments.
    assert r.unwritten_rows == 0 and r._depth_buf["BTCUSDT"] == []
    assert pending_days(tmp_path) == [("BTCUSDT", TODAY_STR)]
    assert not (tmp_path / "BTCUSDT" / f"{TODAY_STR}.parquet").exists()
    assert len(read_depth_day(tmp_path, "BTCUSDT", TODAY_STR)) == 1


async def test_run_connects_before_the_startup_merge_finishes(tmp_path, monkeypatch):
    """A restart must not wait for housekeeping: time not connected is data lost."""
    connected = threading.Event()
    merge_started, release = threading.Event(), threading.Event()

    def slow_compact(root, before=None):
        merge_started.set()
        release.wait(5)
        return 0, 0

    monkeypatch.setattr(recorder_mod, "compact_pending", slow_compact)
    _fake_websockets(monkeypatch, on_connect=connected.set)
    r = DepthRecorder(["BTCUSDT"], tmp_path, flush_interval_s=10_000)

    run = asyncio.create_task(r.run())
    await asyncio.to_thread(merge_started.wait, 5)
    await _until(connected.is_set)
    await _until(lambda: _recorded(r, tmp_path))  # recording while the merge is stuck

    release.set()
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run


async def test_stop_reports_rows_it_could_not_write(tmp_path, monkeypatch):
    _fake_websockets(monkeypatch)
    monkeypatch.setattr(recorder_mod, "write_depth_fragments", lambda buffer, root: 0)
    r = DepthRecorder(["BTCUSDT"], tmp_path, flush_interval_s=10_000)

    run = asyncio.create_task(r.run())
    await _until(lambda: r._depth_buf["BTCUSDT"])
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert r.unwritten_rows == 1
