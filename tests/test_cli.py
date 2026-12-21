import pytest

from binance_depth import cli


def test_cli_parses_args(monkeypatch):
    captured = {}

    class FakeRec:
        def __init__(self, symbols, data_root, **kw):
            captured.update(symbols=symbols, data_root=data_root, kw=kw)

        async def run(self):
            pass

    monkeypatch.setattr(cli, "DepthRecorder", FakeRec)
    monkeypatch.setattr(cli.asyncio, "run", lambda coro: coro.close())
    cli.main(
        ["record", "--symbols", "BTCUSDT,ETHUSDT", "--data-root", "/tmp/d",
         "--retention-days", "30"]
    )
    assert captured["symbols"] == ["BTCUSDT", "ETHUSDT"]
    assert captured["kw"]["retention_days"] == 30
    assert captured["kw"]["flush_interval_s"] == 60  # default


def test_cli_strips_blank_symbols(monkeypatch):
    captured = {}

    class FakeRec:
        def __init__(self, symbols, data_root, **kw):
            captured.update(symbols=symbols)

        async def run(self):
            pass

    monkeypatch.setattr(cli, "DepthRecorder", FakeRec)
    monkeypatch.setattr(cli.asyncio, "run", lambda coro: coro.close())
    cli.main(["record", "--symbols", "BTCUSDT, ,ETHUSDT,", "--data-root", "/tmp/d"])
    assert captured["symbols"] == ["BTCUSDT", "ETHUSDT"]


def test_cli_retention_default_none(monkeypatch):
    captured = {}

    class FakeRec:
        def __init__(self, symbols, data_root, **kw):
            captured.update(kw=kw)

        async def run(self):
            pass

    monkeypatch.setattr(cli, "DepthRecorder", FakeRec)
    monkeypatch.setattr(cli.asyncio, "run", lambda coro: coro.close())
    cli.main(["record", "--symbols", "BTCUSDT", "--data-root", "/tmp/d"])
    assert captured["kw"]["retention_days"] is None


def test_cli_requires_subcommand():
    with pytest.raises(SystemExit):
        cli.main([])


def test_cli_rejects_an_empty_symbol_list():
    """No symbols would start a recorder that connects to nothing, forever."""
    with pytest.raises(SystemExit):
        cli.main(["record", "--symbols", " , ", "--data-root", "/tmp/d"])


def test_cli_exits_nonzero_when_the_final_flush_lost_rows(monkeypatch):
    class FakeRec:
        unwritten_rows = 3

        def __init__(self, symbols, data_root, **kw):
            pass

        async def run(self):
            pass

    monkeypatch.setattr(cli, "DepthRecorder", FakeRec)
    with pytest.raises(SystemExit) as exc:
        cli.main(["record", "--symbols", "BTCUSDT", "--data-root", "/tmp/d"])
    assert exc.value.code == 1


async def test_sigterm_stops_the_recorder_and_a_second_one_does_not_cut_the_flush_short():
    import asyncio
    import os
    import signal

    events = []

    class SlowStopRec:
        unwritten_rows = 0

        async def run(self):
            try:
                await asyncio.Event().wait()
            finally:
                events.append("flush started")
                os.kill(os.getpid(), signal.SIGTERM)  # an impatient second signal
                await asyncio.sleep(0.2)
                events.append("flush finished")

    stopper = asyncio.get_running_loop().call_later(
        0.05, os.kill, os.getpid(), signal.SIGTERM
    )
    try:
        assert await asyncio.wait_for(cli._run_until_stopped(SlowStopRec()), 5) == 0
    finally:
        stopper.cancel()
        asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM)

    assert events == ["flush started", "flush finished"]


def test_compact_subcommand_merges_pending_days(tmp_path):
    import json

    from binance_depth.parquet_io import pending_days, write_depth_fragments

    row = {"timestamp_ms": 1_700_000_000_000, "bids": json.dumps([[1.0, 1.0]]),
           "asks": json.dumps([[2.0, 1.0]]), "bid_depth": 1.0, "ask_depth": 1.0}
    write_depth_fragments({"BTCUSDT": [row]}, tmp_path)

    cli.main(["compact", "--data-root", str(tmp_path)])

    assert pending_days(tmp_path) == []
    assert (tmp_path / "BTCUSDT" / "2023-11-14.parquet").exists()
