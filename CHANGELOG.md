# Changelog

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
