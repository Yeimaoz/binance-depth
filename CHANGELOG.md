# Changelog

## 0.2.1

Fixes from a review of 0.2.0. Upgrade if you run 0.2.0.

### Changed

- **Stopping no longer merges the day in progress.** 0.2.0 merged every
  pending day on a clean stop, with the connections already closed: each
  restart lost depth for as long as that merge took. Stopping now only writes
  the buffered rows as fragments. Today's fragments are merged at the next UTC
  date change. `DepthRecorder.close()` returns the number of rows it could not
  write.
- **Startup connects first.** Pruning and merging what a previous run left
  behind run in the background instead of ahead of the first connection.
- **Retention goes by the date in the file name** and opens no file. 0.2.0
  read the timestamp column of every day file every hour. A day is now kept
  until all of it is older than the window (up to a day longer than before).
- A failed day rollover is retried with a back-off (30s, doubling, at most 10
  minutes) instead of every 30s forever.

### Fixed

- A flush cancelled mid-write returned while its worker thread was still
  writing. The fragment could land after a merge had already listed the
  directory, and the same rows were written a second time. A cancelled flush
  now waits for the write to finish.
- A second SIGTERM cancelled the final flush and the process still reported
  a clean stop. Only the first SIGTERM is acted on.
- A day was treated as closed if only the first buffered row was newer than
  midnight; every buffered row is checked.
- `compact_day` now raises after merging if a corrupt fragment could not be
  set aside or a merged fragment could not be deleted, so the day is counted
  as failed instead of being retried silently.
- Rows dropped because the unwritten-row buffer is full are always logged;
  one path dropped them silently.
- `record` with an empty `--symbols` exits with an error instead of running
  with no connections.

### Added

- `binance-depth compact --data-root DIR [--before YYYY-MM-DD]`: merge pending
  fragments by hand, while no recorder is writing there.
- Exit status 1 when the final flush could not write everything.
- The log marks data loss with `ERROR` (corrupt fragment, buffer overflow,
  unwritten rows at stop) and reports how long each cleanup pass took.

## 0.2.0

Flushes no longer rewrite the day file.

Up to 0.1.x every flush read the whole `<date>.parquet`, appended the new rows
and wrote it back, on the WebSocket message loop. The cost grew with the day:
late in a UTC day a flush of a busy symbol could outlast the WebSocket ping
timeout and drop connections, losing snapshots that cannot be re-fetched.

### Changed

- A flush writes only its new rows, as a fragment file
  `<date>.frag-<epoch_ms>-<uuid>.parquet`, in a worker thread. It never opens
  the day file.
- Fragments are merged into `<date>.parquet` when the UTC date changes, on a
  clean stop, and at startup for days left unmerged by a crash.
- **The day in progress has no `<date>.parquet` until it is over.** Readers
  that need it should use `read_depth_day`. Existing day files need no
  migration; fragments are merged into them.
- Flushing, the daily merge and retention pruning run as background tasks
  rather than inside each symbol's message loop.
- `prune_old` also removes fragments and `.corrupt-` sidecars past the
  retention window, and reports files it could not read instead of skipping
  them silently.
- Corrupt-file sidecars are named `.parquet.corrupt-<ts>-<id>` (the id keeps
  two in the same second from colliding).

### Added

- `write_depth_fragments`, `compact_day`, `compact_pending`, `pending_days`,
  `read_depth_day`.
- `DepthRecorder.close()`: flush and merge everything pending. `run()` calls
  it when cancelled.
- The CLI stops cleanly on SIGTERM.

### Fixed

- `prune_old` never skipped in-progress `.tmp.parquet` files as intended (the
  check compared against `"tmp"` instead of `".tmp"`).

### Unchanged

- `write_depth_parquet` keeps its 0.1.x behavior for callers that use it
  directly; the recorder no longer calls it.
- File schema.

## 0.1.0

Initial release.
