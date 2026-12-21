---
name: binance-depth
description: >
  Record Binance USDM-Futures order-book depth (@depth20@100ms partial-book
  top-20 snapshots) to date-partitioned parquet, with book-invariant validation,
  atomic writes, auto-reconnect, and rolling retention. USE WHEN continuously
  capturing LIVE order-book depth. CRITICAL: depth is WS-only and NOT
  back-fillable — missed time is lost forever; run as a supervised long-lived daemon.
---

# binance-depth

Generic recorder for Binance USDM-Futures order-book depth via the
`@depth20@100ms` Partial Book Depth Stream → date-partitioned Parquet.

## 1. When to use / when NOT to use

**Use when** you need a continuous capture of the LIVE order book (top-20
levels) for a set of Binance USDM-Futures symbols.

**Do NOT use for:**
- **Historical back-fill** — impossible. Binance does not archive order books.
  You can only capture what streams in real time, going forward.
- **Spot** order books — this targets USDM futures (`fstream`).
- **OHLCV / klines / funding** — use a klines/bars tool instead.
- **aggTrades** — those have a REST + archive source and are back-fillable;
  this tool is depth-only.
- **Placing orders** — this is a recorder, not a trading client.

## 2. Install

```bash
pip install "binance-depth @ git+https://github.com/Yeimaoz/binance-depth.git@v0.2.1"
```

Dependencies: `websockets`, `pandas`, `pyarrow`.

## 3. Run the recorder

CLI:

```bash
python -m binance_depth record \
    --symbols BTCUSDT,ETHUSDT \
    --data-root ./depth \
    --flush-interval 60 \
    --retention-days 30
```

Library:

```python
import asyncio
from pathlib import Path
from binance_depth import DepthRecorder

recorder = DepthRecorder(
    ["BTCUSDT", "ETHUSDT"],
    Path("./depth"),
    flush_interval_s=60,
    retention_days=30,   # None = keep forever
)
asyncio.run(recorder.run())   # never returns under normal operation
```

## 4. ★ MUST run as a supervised daemon

Depth **cannot be back-filled**. If the recorder silently dies, every second
it is down is a **permanent** data hole. Therefore:

- Run under a process supervisor that restarts on exit:
  systemd `Type=simple` + `Restart=always`, or supervisord, or equivalent.
- Monitor liveness (file mtime advancing, log heartbeat).

Generic systemd unit (adapt paths to your own host — no host-specific paths here):

```ini
[Unit]
Description=Binance depth recorder
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/bin/python -m binance_depth record \
    --symbols BTCUSDT,ETHUSDT \
    --data-root /var/lib/binance-depth \
    --flush-interval 60 \
    --retention-days 30
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

## 5. WS reconnect behavior

- Connection uses `ping_interval=20`.
- On any drop/error the recorder logs the reason, waits 5 seconds
  (`asyncio.sleep(5)`), then reconnects.
- **Snapshots that arrive during the reconnect window are lost permanently** —
  there is no replay.

## 6. Daily rotate / write semantics

- Buffered rows are flushed every `flush_interval` seconds, in a worker thread
  (never on a WebSocket message loop).
- Each flush writes **only its new rows**, as one fragment per symbol and
  **UTC calendar date**: `<symbol>/<YYYY-MM-DD>.frag-<epoch_ms>-<uuid>.parquet`.
  It never opens the day file, so its cost does not grow during the day.
- When the UTC date changes, each finished day's fragments are merged into
  `<symbol>/<YYYY-MM-DD>.parquet`, **de-duplicated on `timestamp_ms`**
  (`keep="last"`, later write wins) and time-sorted; the fragments are deleted
  after the day file is written. The same merge runs in the background at
  startup for days that ended while the recorder was down. Stopping does
  **not** merge: it only writes the buffered rows, so a restart is quick.
- ★ **The day in progress has no `<date>.parquet` yet.** Read any day with
  `binance_depth.read_depth_day(root, symbol, "YYYY-MM-DD")`, which merges the
  day file and fragments. Do not open `<today>.parquet` by path.
- Writes are **atomic**: written to `*.tmp.parquet` then renamed into place.
- An unreadable fragment or day file is **preserved** as
  `*.parquet.corrupt-<ts>-<id>` (never silently overwritten).
- On write failure, rows are **re-queued** for the next flush, bounded to the
  newest **50,000** rows per symbol (OOM guard).
- Stop with SIGTERM (the CLI writes the buffered rows, then exits; status 1
  if that write failed). Run **one recorder per data root**.
- `ERROR` lines in the log mean data was or may be lost; alert on them.
- To merge pending fragments by hand, with the recorder stopped:
  `python -m binance_depth compact --data-root <dir>`.

## 7. Data schema

| column         | dtype         | meaning                                                       |
|----------------|---------------|---------------------------------------------------------------|
| `timestamp_ms` | `int64`       | local receive time (ms, UTC), **not** exchange event time     |
| `bids`         | string (JSON) | top-20 `[[price, qty], ...]` descending; `json.loads` to read |
| `asks`         | string (JSON) | top-20 `[[price, qty], ...]` ascending; `json.loads` to read  |
| `bid_depth`    | `float64`     | sum of bid quantities                                         |
| `ask_depth`    | `float64`     | sum of ask quantities                                         |

> Old day files may also carry a pandas `__index_level_0__` column — **ignore it**.

## 8. Book invariants (validated; violations dropped + counted)

A snapshot is dropped (and `recorder.invalid_count[symbol]` incremented) unless
all hold:

1. Both sides non-empty.
2. All quantities `> 0`.
3. Bids sorted descending by price.
4. Asks sorted ascending by price.
5. No duplicate price on either side.
6. `best_bid < best_ask` (no crossed/touching book).

## 9. Limitations & data-scale

- **Partial book ≠ full book** — only the top 20 levels.
- **`timestamp_ms` is local receive time**, not the exchange event time.
- **No historical source.** Unlike klines (full history) or aggTrades (T+1
  archive), order-book depth is **WS-live-only** — there is no way to recover
  missed time.
- **Storage scale: roughly 13 GB per symbol per year** at 10 snapshots/s (about 35 MB a day on average, over 70 MB for the busiest symbols).
  **Set retention** (`--retention-days`) — without it files accumulate forever
  and will eventually exhaust the disk. Retention pruning is a **delete**
  operation, run hourly.
- Mind Binance's per-connection / per-IP stream-count limits when scaling the
  symbol list.
