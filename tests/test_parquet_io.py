import json
import time

import pandas as pd

from binance_depth.parquet_io import prune_old, write_depth_parquet


def _row(ts):
    return {
        "timestamp_ms": ts,
        "bids": json.dumps([[100.0, 1.0], [99.0, 2.0]]),
        "asks": json.dumps([[101.0, 1.0], [102.0, 2.0]]),
        "bid_depth": 3.0,
        "ask_depth": 3.0,
    }


def test_roundtrip_schema(tmp_path):
    rows = {"BTCUSDT": [_row(1_700_000_000_000)]}
    write_depth_parquet(rows, tmp_path)
    out = list(tmp_path.rglob("*.parquet"))
    assert len(out) == 1
    df = pd.read_parquet(out[0])
    expected = ["timestamp_ms", "bids", "asks", "bid_depth", "ask_depth"]
    for col in expected:
        assert col in df.columns
    assert str(df["timestamp_ms"].dtype) == "int64"


def test_written_schema_has_no_index_residue(tmp_path):
    """index=False -> exactly the 5 logical cols, no __index_level_0__ residue."""
    import pyarrow.parquet as pq

    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_000)]}, tmp_path)
    out = next(iter(tmp_path.rglob("*.parquet")))
    # Inspect the physical parquet schema (pyarrow), not the pandas frame —
    # __index_level_0__ would show up as a real column here if present.
    names = pq.read_schema(out).names
    assert set(names) == {"timestamp_ms", "bids", "asks", "bid_depth", "ask_depth"}
    assert not any(n.startswith("__index_level_") for n in names)


def test_atomic_no_orphan_on_success(tmp_path):
    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_000)]}, tmp_path)
    assert not list(tmp_path.rglob("*.tmp.parquet"))  # no leftover tmp


def test_buffer_cleared_on_success(tmp_path):
    buf = {"BTCUSDT": [_row(1_700_000_000_000)]}
    written = write_depth_parquet(buf, tmp_path)
    assert written == 1
    assert buf["BTCUSDT"] == []  # cleared only on success


def test_merge_dedup_existing(tmp_path):
    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_000)]}, tmp_path)
    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_000)]}, tmp_path)  # same ts
    df = pd.read_parquet(next(iter(tmp_path.rglob("*.parquet"))))
    assert len(df) == 1  # deduped on timestamp_ms


def test_merge_appends_distinct(tmp_path):
    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_000)]}, tmp_path)
    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_001)]}, tmp_path)  # next ms
    df = pd.read_parquet(next(iter(tmp_path.rglob("*.parquet"))))
    assert len(df) == 2  # both retained


def test_corrupt_existing_sidecar(tmp_path):
    p = tmp_path / "BTCUSDT" / "2023-11-14.parquet"
    p.parent.mkdir(parents=True)
    p.write_text("not parquet")  # corrupt
    write_depth_parquet({"BTCUSDT": [_row(1_700_000_000_000)]}, tmp_path)
    assert list((tmp_path / "BTCUSDT").glob("*.corrupt-*"))  # sidecar preserved
    # and a fresh valid file was still written
    assert (tmp_path / "BTCUSDT" / "2023-11-14.parquet").exists()


def test_requeue_on_write_failure_bounded(tmp_path):
    # Cross-platform forced failure: put a regular FILE where the symbol dir
    # should be, so out_dir.mkdir(...) raises (FileExistsError / NotADirectoryError)
    # on Windows, macOS, and Linux alike.
    (tmp_path / "BTCUSDT").write_text("i am a file, not a dir")
    buf = {"BTCUSDT": [_row(1_700_000_000_000 + i) for i in range(3)]}
    written = write_depth_parquet(buf, tmp_path)  # must not raise
    assert written == 0
    assert buf["BTCUSDT"]  # rows retained for retry


def test_prune_old(tmp_path):
    old = 1_600_000_000_000  # well past cutoff
    new = int(time.time() * 1000)
    write_depth_parquet({"BTCUSDT": [_row(old)]}, tmp_path)
    write_depth_parquet({"BTCUSDT": [_row(new)]}, tmp_path)
    prune_old(tmp_path, retention_days=30)
    files = list(tmp_path.rglob("*.parquet"))
    # old file pruned, new file kept
    assert len(files) == 1
    df = pd.read_parquet(files[0])
    assert df["timestamp_ms"].max() == new


def test_prune_missing_root_noop(tmp_path):
    prune_old(tmp_path / "does-not-exist", retention_days=30)  # must not raise
