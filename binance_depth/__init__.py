"""binance-depth — generic Binance USDM-Futures order-book depth recorder.

Records @depth20@100ms partial-book top-20 snapshots to date-partitioned
parquet, with book-invariant validation, atomic writes, auto-reconnect, and
rolling retention. Flushes append small fragment files; each finished day is
merged into one canonical file.
"""
from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from .parquet_io import (
    compact_day,
    compact_pending,
    pending_days,
    prune_old,
    read_depth_day,
    remove_stale_tmp,
    write_depth_fragments,
    write_depth_parquet,
)
from .recorder import DepthRecorder, validate_book

try:
    __version__ = version("binance-depth")
except PackageNotFoundError:  # pragma: no cover - source tree without install
    __version__ = "0.0.0+unknown"

__all__ = [
    "DepthRecorder",
    "validate_book",
    "write_depth_fragments",
    "compact_day",
    "compact_pending",
    "pending_days",
    "read_depth_day",
    "remove_stale_tmp",
    "write_depth_parquet",
    "prune_old",
    "__version__",
]
