import inspect

import pytest

from binance_depth.recorder import DepthRecorder


# --- _on_depth buffer/validation behavior ---

def test_on_depth_appends_valid(tmp_path):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", {"b": [["100.0", "1.0"]], "a": [["101.0", "1.0"]]})
    assert len(r._depth_buf["BTCUSDT"]) == 1
    row = r._depth_buf["BTCUSDT"][0]
    assert row["bid_depth"] == 1.0
    assert row["ask_depth"] == 1.0
    assert isinstance(row["bids"], str)  # JSON-encoded


def test_on_depth_drops_invalid_and_counts(tmp_path):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    r._on_depth("BTCUSDT", {"b": [["101.0", "1.0"]], "a": [["100.0", "1.0"]]})  # crossed
    assert len(r._depth_buf["BTCUSDT"]) == 0
    assert r.invalid_count["BTCUSDT"] == 1


def test_on_depth_truncates_to_20_levels(tmp_path):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    bids = [[str(100.0 - i * 0.1), "1.0"] for i in range(30)]
    asks = [[str(101.0 + i * 0.1), "1.0"] for i in range(30)]
    r._on_depth("BTCUSDT", {"b": bids, "a": asks})
    import json
    row = r._depth_buf["BTCUSDT"][0]
    assert len(json.loads(row["bids"])) == 20
    assert len(json.loads(row["asks"])) == 20


# --- URL / stream name ---

def test_connect_url_uses_depth20(tmp_path):
    src = inspect.getsource(DepthRecorder._connect_ws)
    # the run() loop subscribes depth20@100ms (partial book), not diff stream
    run_src = inspect.getsource(DepthRecorder.run)
    assert "depth20@100ms" in run_src
    assert "@depth@100ms" not in run_src
    # _connect_ws builds url from ws_base + symbol@stream
    assert "self.ws_base" in src


def test_default_retention_is_none(tmp_path):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    assert r.retention_days is None


# --- WS run-loop with mock (no real network) ---

class _StopLoop(BaseException):
    """Escapes _connect_ws's `except Exception` to break the reconnect loop."""


class _FakeWS:
    """Async-context + async-iterator stand-in for a websockets connection."""

    def __init__(self, messages):
        self._messages = list(messages)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._messages:
            raise StopAsyncIteration
        return self._messages.pop(0)


@pytest.mark.asyncio
async def test_connect_ws_processes_messages_then_stops(tmp_path, monkeypatch):
    import json as _json

    r = DepthRecorder(["BTCUSDT"], tmp_path, flush_interval_s=10_000)
    msg = _json.dumps({"b": [["100.0", "1.0"]], "a": [["101.0", "1.0"]]})

    # First connect yields one message then the async-for ends; the second
    # connect attempt raises _StopLoop (BaseException) so it escapes the
    # `except Exception` reconnect handler and breaks the while-True loop.
    calls = {"n": 0}

    def fake_connect(url, ping_interval=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return _FakeWS([msg])
        raise _StopLoop

    fake_websockets = type("M", (), {"connect": staticmethod(fake_connect)})
    monkeypatch.setitem(__import__("sys").modules, "websockets", fake_websockets)

    with pytest.raises(_StopLoop):
        await r._connect_ws("BTCUSDT", "depth20@100ms", r._on_depth, "depth")

    assert len(r._depth_buf["BTCUSDT"]) == 1  # valid snapshot buffered


@pytest.mark.asyncio
async def test_connect_ws_reconnects_after_error(tmp_path, monkeypatch):
    r = DepthRecorder(["BTCUSDT"], tmp_path)
    calls = {"n": 0}

    def fake_connect(url, ping_interval=None):
        calls["n"] += 1
        raise ConnectionError("boom")  # every connect fails -> reconnect path

    fake_websockets = type("M", (), {"connect": staticmethod(fake_connect)})
    monkeypatch.setitem(__import__("sys").modules, "websockets", fake_websockets)

    # The only awaited delay between reconnects is asyncio.sleep(5); replace it
    # with a _StopLoop raiser so we exit after exactly one reconnect attempt
    # (and never incur a real sleep).
    async def _stop_sleep(_seconds):
        raise _StopLoop

    monkeypatch.setattr("binance_depth.recorder.asyncio.sleep", _stop_sleep)

    with pytest.raises(_StopLoop):
        await r._connect_ws("BTCUSDT", "depth20@100ms", r._on_depth, "depth")

    assert calls["n"] == 1  # connect attempted; error -> sleep(reconnect) reached
