"""Command-line entrypoint for binance-depth.

    python -m binance_depth record --symbols BTCUSDT,ETHUSDT --data-root ./depth

Runs a supervised-friendly recorder loop. Depth is WS-live-only and cannot be
back-filled; run under a process supervisor (systemd Restart=always, etc.).
"""
from __future__ import annotations

import argparse
import asyncio
import signal
import sys
from pathlib import Path

from .parquet_io import compact_pending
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

    comp = sub.add_parser(
        "compact",
        help="merge pending fragments into day files (only while no recorder is "
        "writing to this data root)",
    )
    comp.add_argument("--data-root", required=True, type=Path)
    comp.add_argument(
        "--before",
        default=None,
        metavar="YYYY-MM-DD",
        help="only days strictly before this UTC date (default: every pending day)",
    )
    return parser


async def _run_until_stopped(recorder: DepthRecorder) -> int:
    """Run the recorder; on SIGTERM stop it cleanly. Returns rows left unwritten.

    A supervisor stops a service with SIGTERM, whose default action kills the
    process at once and would skip the final flush. Cancelling the task lets
    ``run()`` write what is buffered first. (Ctrl-C already cancels it.) Only
    the first SIGTERM cancels: a repeated one would interrupt that final
    flush, so it is ignored and the supervisor's stop timeout is the limit.
    """
    task = asyncio.current_task()
    stopping = False

    def on_sigterm() -> None:
        nonlocal stopping
        if stopping:
            print("binance-depth: already stopping", flush=True)
            return
        stopping = True
        task.cancel()

    try:
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, on_sigterm)
    except (NotImplementedError, RuntimeError):
        pass  # no signal handlers on this platform/thread: default SIGTERM applies
    try:
        await recorder.run()
    except asyncio.CancelledError:
        pass
    unwritten = getattr(recorder, "unwritten_rows", 0)
    print(f"binance-depth: stopped ({unwritten} rows unwritten)", flush=True)
    return unwritten


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "record":
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        if not symbols:
            parser.error("--symbols is empty")
        recorder = DepthRecorder(
            symbols,
            args.data_root,
            flush_interval_s=args.flush_interval,
            retention_days=args.retention_days,
            ws_base=args.ws_base,
        )
        if asyncio.run(_run_until_stopped(recorder)):
            sys.exit(1)  # the final flush failed: data was lost

    elif args.command == "compact":
        attempted, failed = compact_pending(args.data_root, args.before)
        print(f"binance-depth: {attempted} day(s) compacted, {failed} failed", flush=True)
        if failed:
            sys.exit(1)


if __name__ == "__main__":
    main()
