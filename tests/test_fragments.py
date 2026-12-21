"""Fragment writes, compaction, and reading a day that is still open."""
import itertools
import json

import pandas as pd
import pyarrow.parquet as pq
import pytest

from binance_depth import parquet_io
from binance_depth.parquet_io import (
    compact_day,
    compact_pending,
    list_fragments,
    pending_days,
    prune_old,
    read_depth_day,
    write_depth_fragments,
)

DAY1 = 1_700_000_000_000  # 2023-11-14 UTC
DAY1_STR = "2023-11-14"
DAY2 = DAY1 + 86_400_000
DAY2_STR = "2023-11-15"


def _row(ts, bid_depth=3.0):
    return {
        "timestamp_ms": ts,
        "bids": json.dumps([[100.0, 1.0], [99.0, 2.0]]),
        "asks": json.dumps([[101.0, 1.0], [102.0, 2.0]]),
        "bid_depth": bid_depth,
        "ask_depth": 3.0,
    }


@pytest.fixture
def ticking_clock(monkeypatch):
    """Each time.time() call is 1s later, so fragment names sort in write order."""
    ticks = itertools.count(1_800_000_000)
    monkeypatch.setattr(parquet_io.time, "time", lambda: float(next(ticks)))


def test_flush_writes_a_fragment_and_no_canonical_file(tmp_path):
    buf = {"BTCUSDT": [_row(DAY1), _row(DAY1 + 100)]}

    assert write_depth_fragments(buf, tmp_path) == 2

    assert buf["BTCUSDT"] == []
    assert not (tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet").exists()
    (frag,) = list_fragments(tmp_path, "BTCUSDT", DAY1_STR)
    assert set(pq.read_schema(frag).names) == {
        "timestamp_ms", "bids", "asks", "bid_depth", "ask_depth",
    }


def test_each_flush_adds_a_fragment_without_touching_earlier_files(tmp_path):
    write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    (first,) = list_fragments(tmp_path, "BTCUSDT", DAY1_STR)
    before = first.read_bytes()

    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100)]}, tmp_path)

    assert len(list_fragments(tmp_path, "BTCUSDT", DAY1_STR)) == 2
    assert first.read_bytes() == before


def test_flush_does_not_read_the_day_file(tmp_path):
    """The point of fragments: an existing day file is not opened at all."""
    day_file = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    day_file.parent.mkdir(parents=True)
    day_file.write_bytes(b"not a parquet file")

    assert write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path) == 1

    assert day_file.read_bytes() == b"not a parquet file"
    assert not list(tmp_path.rglob("*.corrupt-*"))


def test_flush_splits_rows_by_utc_date(tmp_path):
    write_depth_fragments({"BTCUSDT": [_row(DAY1), _row(DAY2)]}, tmp_path)

    assert pending_days(tmp_path) == [("BTCUSDT", DAY1_STR), ("BTCUSDT", DAY2_STR)]


def test_failed_write_keeps_rows_and_leaves_no_tmp_file(tmp_path, monkeypatch):
    def boom(self, path, **kw):
        path.write_bytes(b"partial")
        raise OSError("disk full")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", boom)
    buf = {"BTCUSDT": [_row(DAY1), _row(DAY1 + 100)]}

    assert write_depth_fragments(buf, tmp_path) == 0

    assert [r["timestamp_ms"] for r in buf["BTCUSDT"]] == [DAY1, DAY1 + 100]
    assert list(tmp_path.rglob("*.parquet")) == []


def test_compact_merges_fragments_sorted_and_removes_them(tmp_path):
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 200), _row(DAY1 + 300)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1), _row(DAY1 + 100)]}, tmp_path)

    assert compact_day(tmp_path, "BTCUSDT", DAY1_STR) == 4

    df = pd.read_parquet(tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet")
    assert df["timestamp_ms"].tolist() == [DAY1, DAY1 + 100, DAY1 + 200, DAY1 + 300]
    assert list_fragments(tmp_path, "BTCUSDT", DAY1_STR) == []
    assert list(df.columns) == ["timestamp_ms", "bids", "asks", "bid_depth", "ask_depth"]


def test_compact_folds_fragments_into_an_existing_day_file(tmp_path):
    """Upgrade path: a day file written by 0.1.x plus fragments from 0.2.x."""
    parquet_io.write_depth_parquet({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100)]}, tmp_path)

    compact_day(tmp_path, "BTCUSDT", DAY1_STR)

    df = pd.read_parquet(tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet")
    assert df["timestamp_ms"].tolist() == [DAY1, DAY1 + 100]


def test_compact_keeps_the_later_write_of_a_duplicate_timestamp(tmp_path, ticking_clock):
    write_depth_fragments({"BTCUSDT": [_row(DAY1, bid_depth=1.0)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1, bid_depth=2.0)]}, tmp_path)

    assert compact_day(tmp_path, "BTCUSDT", DAY1_STR) == 1

    df = pd.read_parquet(tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet")
    assert df["bid_depth"].tolist() == [2.0]


def test_compact_is_a_noop_without_fragments(tmp_path):
    parquet_io.write_depth_parquet({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    day_file = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    before = day_file.stat().st_mtime_ns

    assert compact_day(tmp_path, "BTCUSDT", DAY1_STR) == 0
    assert day_file.stat().st_mtime_ns == before


def test_compact_sets_aside_a_corrupt_fragment_and_merges_the_rest(tmp_path, capsys):
    write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    bad = tmp_path / "BTCUSDT" / f"{DAY1_STR}.frag-0000000000001-bad.parquet"
    bad.write_bytes(b"garbage")

    assert compact_day(tmp_path, "BTCUSDT", DAY1_STR) == 1

    assert not bad.exists()
    (sidecar,) = tmp_path.rglob("*.corrupt-*")
    assert sidecar.read_bytes() == b"garbage"
    assert list_fragments(tmp_path, "BTCUSDT", DAY1_STR) == []
    assert "ERROR: corrupt fragment" in capsys.readouterr().out  # the loss is reported


def test_compact_fails_the_day_if_a_corrupt_fragment_cannot_be_set_aside(tmp_path, monkeypatch):
    """The good rows are still merged, but the day is reported as unfinished:
    the corrupt file is still there and would otherwise be retried silently."""
    write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    bad = tmp_path / "BTCUSDT" / f"{DAY1_STR}.frag-0000000000001-bad.parquet"
    bad.write_bytes(b"garbage")

    def no_rename(self, target):
        raise PermissionError("read-only")

    monkeypatch.setattr(type(bad), "rename", no_rename)

    assert compact_pending(tmp_path) == (1, 1)

    df = pd.read_parquet(tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet")
    assert df["timestamp_ms"].tolist() == [DAY1]
    assert list_fragments(tmp_path, "BTCUSDT", DAY1_STR) == [bad]


def test_compact_sets_aside_a_corrupt_day_file_and_writes_a_new_one(tmp_path):
    day_file = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    day_file.parent.mkdir(parents=True)
    day_file.write_bytes(b"garbage")
    write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path)

    assert compact_day(tmp_path, "BTCUSDT", DAY1_STR) == 1

    (sidecar,) = tmp_path.rglob("*.corrupt-*")
    assert sidecar.read_bytes() == b"garbage"
    assert pd.read_parquet(day_file)["timestamp_ms"].tolist() == [DAY1]


def test_a_read_error_that_is_not_corruption_leaves_the_day_file_alone(tmp_path, monkeypatch):
    """'Too many open files' says nothing about the file. Treating it as corrupt
    would set a good day file aside and write a new one holding only the
    fragments."""
    parquet_io.write_depth_parquet({"BTCUSDT": [_row(DAY1), _row(DAY1 + 100)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 200)]}, tmp_path)
    day_file = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    real_read = pd.read_parquet

    def flaky_read(path, *a, **kw):
        raise OSError(24, "Too many open files")

    monkeypatch.setattr(pd, "read_parquet", flaky_read)
    assert compact_pending(tmp_path) == (1, 1)  # failed, to be retried
    monkeypatch.setattr(pd, "read_parquet", real_read)

    assert not list(tmp_path.rglob("*.corrupt-*"))
    assert len(pd.read_parquet(day_file)) == 2  # untouched
    assert compact_pending(tmp_path) == (1, 0)  # the retry succeeds
    assert len(pd.read_parquet(day_file)) == 3


def test_a_day_file_with_damaged_contents_counts_as_corrupt(tmp_path):
    """pyarrow reports some damage as an OSError of its own (no errno)."""
    parquet_io.write_depth_parquet({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    day_file = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    raw = day_file.read_bytes()
    day_file.write_bytes(raw[:60] + b"\xff" * 40 + raw[100:])
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100)]}, tmp_path)

    assert compact_day(tmp_path, "BTCUSDT", DAY1_STR) == 1

    assert len(list(tmp_path.rglob("*.corrupt-*"))) == 1


def test_compact_reports_rows_in_and_out(tmp_path, capsys):
    write_depth_fragments({"BTCUSDT": [_row(DAY1), _row(DAY1 + 100)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100)]}, tmp_path)

    compact_day(tmp_path, "BTCUSDT", DAY1_STR)

    assert "3 rows in -> 2 rows (1 duplicate timestamps dropped)" in capsys.readouterr().out


def test_read_depth_day_is_complete_when_a_merge_lands_mid_read(tmp_path, monkeypatch):
    """Rows move from fragments into the day file. Reading the day file first
    and the fragments second can miss rows that moved in between."""
    parquet_io.write_depth_parquet({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100), _row(DAY1 + 200)]}, tmp_path)
    real_list = parquet_io.list_fragments
    merged_once = []

    def list_then_merge(root, symbol, date_str):
        found = real_list(root, symbol, date_str)
        if not merged_once:  # a merge runs right after the reader lists the fragments
            merged_once.append(True)
            monkeypatch.setattr(parquet_io, "list_fragments", real_list)
            compact_day(root, symbol, date_str)
        return found

    monkeypatch.setattr(parquet_io, "list_fragments", list_then_merge)

    df = read_depth_day(tmp_path, "BTCUSDT", DAY1_STR)

    assert df["timestamp_ms"].tolist() == [DAY1, DAY1 + 100, DAY1 + 200]


def test_stale_tmp_files_are_removed_and_fresh_ones_kept(tmp_path):
    import os
    import time

    from binance_depth.parquet_io import remove_stale_tmp

    d = tmp_path / "BTCUSDT"
    d.mkdir(parents=True)
    dead = d / f"{DAY1_STR}.aaaaaaaa.tmp.parquet"
    live = d / f"{DAY1_STR}.bbbbbbbb.tmp.parquet"
    for f in (dead, live):
        f.write_bytes(b"x")
    two_days_ago = time.time() - 2 * 86_400
    os.utime(dead, (two_days_ago, two_days_ago))

    assert remove_stale_tmp(tmp_path) == 1
    assert not dead.exists() and live.exists()


def test_compact_changes_nothing_if_a_corrupt_day_file_cannot_be_set_aside(
    tmp_path, monkeypatch
):
    day_file = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    day_file.parent.mkdir(parents=True)
    day_file.write_bytes(b"garbage")
    write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path)

    def no_rename(self, target):
        raise PermissionError("read-only")

    monkeypatch.setattr(type(day_file), "rename", no_rename)

    assert compact_pending(tmp_path) == (1, 1)

    assert day_file.read_bytes() == b"garbage"
    assert len(list_fragments(tmp_path, "BTCUSDT", DAY1_STR)) == 1


def test_compact_pending_before_leaves_later_days_alone(tmp_path):
    write_depth_fragments({"BTCUSDT": [_row(DAY1), _row(DAY2)], "ETHUSDT": [_row(DAY1)]}, tmp_path)

    assert compact_pending(tmp_path, before=DAY2_STR) == (2, 0)

    assert pending_days(tmp_path) == [("BTCUSDT", DAY2_STR)]
    assert (tmp_path / "ETHUSDT" / f"{DAY1_STR}.parquet").exists()
    assert not (tmp_path / "BTCUSDT" / f"{DAY2_STR}.parquet").exists()


def test_read_depth_day_sees_an_open_day(tmp_path):
    parquet_io.write_depth_parquet({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 200)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100)]}, tmp_path)

    df = read_depth_day(tmp_path, "BTCUSDT", DAY1_STR)

    assert df["timestamp_ms"].tolist() == [DAY1, DAY1 + 100, DAY1 + 200]
    assert len(list_fragments(tmp_path, "BTCUSDT", DAY1_STR)) == 2  # read-only


def test_read_depth_day_gives_the_same_rows_before_and_after_compaction(tmp_path):
    write_depth_fragments({"BTCUSDT": [_row(DAY1 + 100)]}, tmp_path)
    write_depth_fragments({"BTCUSDT": [_row(DAY1)]}, tmp_path)
    before = read_depth_day(tmp_path, "BTCUSDT", DAY1_STR)

    compact_day(tmp_path, "BTCUSDT", DAY1_STR)

    pd.testing.assert_frame_equal(read_depth_day(tmp_path, "BTCUSDT", DAY1_STR), before)


def test_read_depth_day_without_data_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        read_depth_day(tmp_path, "BTCUSDT", DAY1_STR)


def test_requeue_past_the_cap_reports_what_it_drops(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(parquet_io, "MAX_BUFFER", 2)

    def boom(self, path, **kw):
        raise OSError("disk full")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", boom)
    buf = {"BTCUSDT": [_row(DAY1), _row(DAY1 + 100), _row(DAY1 + 200)]}

    write_depth_fragments(buf, tmp_path)

    assert [r["timestamp_ms"] for r in buf["BTCUSDT"]] == [DAY1 + 100, DAY1 + 200]
    assert "dropping 1 oldest" in capsys.readouterr().out


def test_prune_goes_by_the_date_in_the_name_without_opening_files(tmp_path):
    """An old day file is deleted even if unreadable; reading 90 days of files
    every hour is what this avoids."""
    old = tmp_path / "BTCUSDT" / f"{DAY1_STR}.parquet"
    old.parent.mkdir(parents=True)
    old.write_bytes(b"not parquet")
    odd = tmp_path / "BTCUSDT" / "notes.parquet"
    odd.write_bytes(b"not a day file")

    prune_old(tmp_path, retention_days=30)

    assert not old.exists()
    assert odd.exists()  # not named for a date: left alone


def test_prune_keeps_a_day_until_all_of_it_is_past_the_window(tmp_path):
    import time
    from datetime import datetime, timedelta, timezone

    now = datetime.fromtimestamp(time.time(), tz=timezone.utc)
    edge = (now - timedelta(days=30)).strftime("%Y-%m-%d")  # partly inside the window
    gone = (now - timedelta(days=31)).strftime("%Y-%m-%d")
    for name in (edge, gone):
        f = tmp_path / "BTCUSDT" / f"{name}.parquet"
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"x")

    prune_old(tmp_path, retention_days=30)

    assert [p.stem for p in (tmp_path / "BTCUSDT").glob("*.parquet")] == [edge]


def test_prune_removes_old_corrupt_sidecars_and_keeps_fresh_ones(tmp_path):
    import os
    import time

    d = tmp_path / "BTCUSDT"
    d.mkdir(parents=True)
    old = d / f"{DAY1_STR}.parquet.corrupt-1-aaaaaaaa"
    fresh = d / f"{DAY1_STR}.parquet.corrupt-2-bbbbbbbb"
    for f in (old, fresh):
        f.write_bytes(b"x")
    long_ago = time.time() - 40 * 86_400
    os.utime(old, (long_ago, long_ago))

    prune_old(tmp_path, retention_days=30)

    assert not old.exists() and fresh.exists()


def test_prune_removes_old_fragments_and_keeps_recent_ones(tmp_path):
    import time

    now = int(time.time() * 1000)
    write_depth_fragments({"BTCUSDT": [_row(DAY1), _row(now)]}, tmp_path)

    prune_old(tmp_path, retention_days=30)

    (left,) = pending_days(tmp_path)
    assert left[1] != DAY1_STR


def test_prune_leaves_in_progress_tmp_files(tmp_path):
    tmp = tmp_path / "BTCUSDT" / f"{DAY1_STR}.abcd1234.tmp.parquet"
    tmp.parent.mkdir(parents=True)
    tmp.write_bytes(b"half written")

    prune_old(tmp_path, retention_days=1)

    assert tmp.exists()
