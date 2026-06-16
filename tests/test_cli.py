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
