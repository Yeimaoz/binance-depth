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
pip install "binance-depth @ git+https://github.com/Yeimaoz/binance-depth.git@v0.1.0"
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

Files land at `./depth/<SYMBOL>/<YYYY-MM-DD>.parquet`.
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
connection alive (auto-reconnecting on drop) until the process is stopped.

## Reading the data

```python
import json
import pandas as pd

df = pd.read_parquet("./depth/BTCUSDT/2026-06-16.parquet")
df["bids"] = df["bids"].map(json.loads)   # JSON string -> [[price, qty], ...]
df["asks"] = df["asks"].map(json.loads)
```

## Schema

| column           | dtype          | meaning                                                        |
|------------------|----------------|----------------------------------------------------------------|
| `timestamp_ms`   | `int64`        | local receive time (ms, UTC) — **not** exchange event time     |
| `bids`           | string (JSON)  | top-20 `[[price, qty], ...]`, descending price; `json.loads` it |
| `asks`           | string (JSON)  | top-20 `[[price, qty], ...]`, ascending price; `json.loads` it  |
| `bid_depth`      | `float64`      | sum of bid quantities in the snapshot                          |
| `ask_depth`      | `float64`      | sum of ask quantities in the snapshot                          |

> Files may also carry a pandas `__index_level_0__` column — ignore it; it
> carries no information beyond the row order.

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
- **Daily rotate / atomic write.** Buffered rows are flushed every
  `flush_interval` seconds, grouped by UTC date, merged + de-duplicated on
  `timestamp_ms` against any existing day file, then written via tmp + rename.
  A corrupt existing day file is preserved as a `.parquet.corrupt-<ts>` sidecar
  rather than overwritten. On write failure rows are re-queued (bounded to the
  newest 50k to guard against OOM).
- **Storage scale.** Roughly **~20 GB/year for ~8 symbols** at 10 snapshots/s.
  Set `--retention-days` to bound disk usage — pruning is a **delete**
  operation and runs hourly. Without it, files accumulate indefinitely.
- **Partial book ≠ full book.** Only the top 20 levels are captured.

## License

MIT — see [LICENSE](LICENSE).
