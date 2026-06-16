"""binance-depth — generic Binance USDM-Futures order-book depth recorder.

Records @depth20@100ms partial-book top-20 snapshots to date-partitioned
parquet, with book-invariant validation, atomic writes, auto-reconnect, and
rolling retention.
"""
from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from .parquet_io import prune_old, write_depth_parquet
from .recorder import DepthRecorder, validate_book

try:
    __version__ = version("binance-depth")
except PackageNotFoundError:  # pragma: no cover - source tree without install
    __version__ = "0.0.0+unknown"

__all__ = [
    "DepthRecorder",
    "validate_book",
    "write_depth_parquet",
    "prune_old",
    "__version__",
]
