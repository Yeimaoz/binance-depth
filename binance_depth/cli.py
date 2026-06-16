"""Command-line entrypoint for binance-depth.

    python -m binance_depth record --symbols BTCUSDT,ETHUSDT --data-root ./depth

Runs a supervised-friendly recorder loop. Depth is WS-live-only and cannot be
back-filled; run under a process supervisor (systemd Restart=always, etc.).
"""
from __future__ import annotations

import argparse
import asyncio
from pathlib import Path

from .recorder import DepthRecorder


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="binance-depth")
    sub = parser.add_subparsers(dest="command", required=True)

    rec = sub.add_parser("record", help="record @depth20@100ms snapshots to parquet")
    rec.add_argument(
        "--symbols",
        required=True,
        help="comma-separated Binance USDM symbols, e.g. BTCUSDT,ETHUSDT",
    )
    rec.add_argument(
        "--data-root",
        required=True,
        type=Path,
        help="output directory; files written to <data-root>/<symbol>/<date>.parquet",
    )
    rec.add_argument(
        "--flush-interval",
        type=int,
        default=60,
        help="seconds between buffer flushes (default: 60)",
    )
    rec.add_argument(
        "--retention-days",
        type=int,
        default=None,
        help="prune files older than N days (default: disabled, keep forever)",
    )
    rec.add_argument(
        "--ws-base",
        default="wss://fstream.binance.com/ws",
        help="Binance WS base URL (default: USDM futures fstream)",
    )
    return parser


def main(argv: list[str] | None = None) -> None:
    args = _build_parser().parse_args(argv)

    if args.command == "record":
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        recorder = DepthRecorder(
            symbols,
            args.data_root,
            flush_interval_s=args.flush_interval,
            retention_days=args.retention_days,
            ws_base=args.ws_base,
        )
        asyncio.run(recorder.run())


if __name__ == "__main__":
    main()
