# binance-depth

Generic recorder for **Binance USDM-Futures order-book depth** —
`@depth20@100ms` partial-book top-20 snapshots streamed to date-partitioned
Parquet, with book-invariant validation, atomic writes, auto-reconnect, and
optional rolling retention.

> ⚠️ **Depth is WS-live-only and CANNOT be back-filled.** Binance does not
> archive historical order books (unlike klines or aggTrades). Any time the
> recorder is not running is a **permanent** data hole. Run it as a
> **supervised long-lived daemon** (systemd `Restart=always`, supervisord, …).

## Install

```bash
pip install "binance-depth @ git+https://github.com/Yeimaoz/binance-depth.git@v0.2.0"
```

Dependencies: `websockets`, `pandas`, `pyarrow`.

## Quickstart

### CLI

```bash
python -m binance_depth record \
    --symbols BTCUSDT,ETHUSDT \
    --data-root ./depth \
    --flush-interval 60 \
    --retention-days 30
```

Each finished UTC day ends up as `./depth/<SYMBOL>/<YYYY-MM-DD>.parquet`.
The day in progress is a set of small fragment files until it is over - see
[On-disk layout](#on-disk-layout).
Omit `--retention-days` to keep files forever (see the size warning below).

### Library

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
asyncio.run(recorder.run())
```

`run()` never returns under normal operation — it keeps every symbol's WS
connection alive (auto-reconnecting on drop) until it is cancelled. On
cancellation (Ctrl-C, or SIGTERM when started from the CLI) it writes what is
still buffered and merges every pending day before returning.

## Reading the data

```python
import json
from binance_depth import read_depth_day

df = read_depth_day("./depth", "BTCUSDT", "2026-06-16")
df["bids"] = df["bids"].map(json.loads)   # JSON string -> [[price, qty], ...]
df["asks"] = df["asks"].map(json.loads)
```

`read_depth_day` works for any day, finished or still being recorded: it
merges the day file with any fragments, de-duplicated and time-sorted. For a
day that is over, `pd.read_parquet("./depth/BTCUSDT/2026-06-16.parquet")`
gives the same rows.

## On-disk layout

| file under `<data-root>/<SYMBOL>/`              | what it is                                              |
|-------------------------------------------------|---------------------------------------------------------|
| `<YYYY-MM-DD>.parquet`                          | one finished UTC day, time-sorted, unique `timestamp_ms` |
| `<YYYY-MM-DD>.frag-<epoch_ms>-<uuid>.parquet`   | the rows of one flush, not merged yet                   |
| `*.tmp.parquet`                                 | a write in progress                                     |
| `*.parquet.corrupt-<ts>-<id>`                   | an unreadable file, set aside instead of overwritten    |

Every flush writes only its new rows, as a new fragment; it never opens the
day file. Fragments are merged into the day file when the UTC date changes,
when the recorder is stopped cleanly, and at startup for days a crashed run
left unmerged.

> **Changed in 0.2.0.** Up to 0.1.x every flush rewrote the whole day file, so
> `<today>.parquet` always existed but each flush got slower as the day went
> on. Now the current day has **no day file until it is over**. Code that
> opens `<today>.parquet` by path, or globs `*.parquet` expecting one file per
> day, should switch to `read_depth_day`. Day files written by 0.1.x need no
> migration.

## Schema

| column           | dtype          | meaning                                                        |
|------------------|----------------|----------------------------------------------------------------|
| `timestamp_ms`   | `int64`        | local receive time (ms, UTC) — **not** exchange event time     |
| `bids`           | string (JSON)  | top-20 `[[price, qty], ...]`, descending price; `json.loads` it |
| `asks`           | string (JSON)  | top-20 `[[price, qty], ...]`, ascending price; `json.loads` it  |
| `bid_depth`      | `float64`      | sum of bid quantities in the snapshot                          |
| `ask_depth`      | `float64`      | sum of ask quantities in the snapshot                          |

> Older day files may also carry a pandas `__index_level_0__` column — ignore
> it; it carries no information beyond the row order.

## Book invariants

Every snapshot is validated before it is buffered. A snapshot is dropped (and
counted in `recorder.invalid_count[symbol]`) unless **all** hold:

1. Both sides non-empty.
2. All quantities `> 0`.
3. Bids sorted descending by price.
4. Asks sorted ascending by price.
5. No duplicate price on either side.
6. `best_bid < best_ask` (no crossed/touching book).

## Operational notes

- **Run forever, supervised.** Use `@depth20@100ms` (partial-book snapshot),
  never `@depth@100ms` (diff stream — needs local-book reconstruction).
- **Reconnect.** WS uses `ping_interval=20`; on any drop the recorder waits 5s
  and reconnects. Snapshots that arrive during the gap are lost permanently.
- **Flush cost does not grow during the day.** Buffered rows are written
  every `flush_interval` seconds as one fragment per symbol and UTC date. The
  write runs in a worker thread, off the WebSocket message loops, so a slow
  disk cannot delay ping/pong and drop connections. On write failure rows are
  re-queued (bounded to the newest 50k to guard against OOM).
- **Daily merge.** When the UTC date changes, each finished day's fragments
  are merged - de-duplicated on `timestamp_ms`, time-sorted - into its day
  file, which is written before the fragments are deleted: an interruption
  can leave rows duplicated for the next merge to remove, never missing. A
  failed merge is retried every 30s. This is the one step whose cost grows
  with the day's size; it runs once per day, in a worker thread.
- **Atomic writes, nothing overwritten blind.** Every file is written via
  tmp + rename. An unreadable fragment or day file is preserved as a
  `.parquet.corrupt-<ts>-<id>` sidecar rather than overwritten.
- **Stopping.** The CLI handles SIGTERM by flushing and merging before it
  exits; give the supervisor's stop timeout room for one merge. After a hard
  kill only the rows still in memory (at most one flush interval) are lost;
  the fragments on disk are merged by the next start.
- **One recorder per data root.** Merging is serialized inside a process, not
  across processes.
- **Storage scale.** Roughly **~20 GB/year for ~8 symbols** at 10 snapshots/s.
  Set `--retention-days` to bound disk usage — pruning is a **delete**
  operation and runs hourly. Without it, files accumulate indefinitely.
- **Partial book ≠ full book.** Only the top 20 levels are captured.

## License

MIT — see [LICENSE](LICENSE).
