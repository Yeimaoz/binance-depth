"""Date-partitioned parquet storage for Binance depth snapshots.

Layout under ``<root>/<symbol>/``:

  ``<YYYY-MM-DD>.parquet``
      the canonical file for one UTC day, sorted and de-duplicated on
      ``timestamp_ms``.
  ``<YYYY-MM-DD>.frag-<epoch_ms>-<uuid>.parquet``
      a fragment: the rows of one flush, not yet merged into the canonical file.
  ``*.tmp.parquet``
      a write in progress (renamed into place when complete).
  ``*.parquet.corrupt-<ts>-<id>``
      an unreadable file, set aside instead of overwritten.

Writing is split in two so that the cost of a flush never depends on how much
of the day has already been recorded:

  write_depth_fragments  every flush; writes only the new rows, as one new
                         fragment per (symbol, UTC date). Never reads a file.
  compact_day            once a day is over; merges its fragments (and any
                         existing canonical file) into the canonical file,
                         then deletes the fragments it merged.

Until a day is compacted its rows live in fragments, so a reader that wants a
day that may still be open should use read_depth_day, which merges both.

prune_old deletes files older than a retention window.
"""
from __future__ import annotations

import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa

# Per-symbol cap on rows kept in memory after a failed write (newest kept).
MAX_BUFFER = 50_000
_MAX_BUFFER = MAX_BUFFER  # pre-0.2.0 name
_MS_PER_DAY = 86_400_000
_FRAG_MARK = ".frag-"
_COLUMNS_KEY = ["timestamp_ms"]
# A single fragment write slower than this is reported.
SLOW_IO_WARN_S = 5.0
# A leftover tmp file older than this belongs to a write that died.
_STALE_TMP_S = 86_400


def _is_tmp(path: Path) -> bool:
    return ".tmp" in path.suffixes


def _utc_dates(timestamp_ms: pd.Series) -> pd.Series:
    return pd.to_datetime(timestamp_ms, unit="ms").dt.strftime("%Y-%m-%d")


def _sidecar_path(path: Path) -> Path:
    """Where an unreadable ``path`` is moved to. Unique even within one second."""
    return path.with_name(f"{path.name}.corrupt-{int(time.time())}-{uuid.uuid4().hex[:8]}")


def _atomic_write(df: pd.DataFrame, path: Path) -> None:
    """Write ``df`` to ``path`` durably, via a uniquely named tmp file + rename.

    The rename is atomic on one filesystem, so a reader sees the old file or
    the new one, never a partial one. The data is fsynced before the rename
    and the directory after it: without that, a power loss shortly after the
    rename can leave an empty file under the final name, and compaction
    deletes the fragments right after writing the day file. A failed or
    interrupted write removes its tmp file before re-raising.
    """
    tmp_path = path.with_name(f"{path.stem}.{uuid.uuid4().hex[:8]}.tmp.parquet")
    try:
        df.to_parquet(tmp_path, compression="zstd", index=False)
        with open(tmp_path, "rb") as f:
            os.fsync(f.fileno())
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    tmp_path.replace(path)
    _fsync_dir(path.parent)


def _fsync_dir(directory: Path) -> None:
    """Make a rename or unlink in ``directory`` survive a power loss."""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return  # platforms that cannot open a directory (Windows)
    try:
        os.fsync(fd)
    except OSError:
        pass  # filesystems that do not support it
    finally:
        os.close(fd)


def _is_corrupt(exc: Exception) -> bool:
    """True if ``exc`` from reading a parquet file means the file itself is bad.

    A bad file is set aside; anything else (too many open files, an I/O
    error, no memory) says nothing about the file and must not cause it to be
    treated as lost. pyarrow reports bad content as ``ArrowInvalid`` or as an
    ``OSError`` it raised itself, which unlike one from the OS has no errno.
    """
    if isinstance(exc, pa.ArrowInvalid):
        return True
    return isinstance(exc, OSError) and exc.errno is None


def _merge(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """Concatenate, de-duplicate on ``timestamp_ms`` (later frame wins), sort."""
    merged = pd.concat(frames, ignore_index=True)
    merged = merged.drop_duplicates(subset=_COLUMNS_KEY, keep="last")
    return merged.sort_values(_COLUMNS_KEY, kind="mergesort").reset_index(drop=True)


def _requeue(buffer: dict[str, list[dict]], symbol: str, rows: list[dict]) -> None:
    """Put ``rows`` back in ``buffer`` after a failed write, newest ``MAX_BUFFER`` kept."""
    if len(rows) > MAX_BUFFER:
        print(
            f"  [flush:depth] ERROR: {symbol} dropping {len(rows) - MAX_BUFFER} oldest "
            f"unwritten rows (buffer cap {MAX_BUFFER}) - these snapshots are lost",
            flush=True,
        )
        rows = sorted(rows, key=lambda r: r["timestamp_ms"])[-MAX_BUFFER:]
    buffer[symbol] = rows


def write_depth_fragments(buffer: dict[str, list[dict]], root: Path) -> int:
    """Flush buffered depth rows as new fragment files. Never reads a file.

    Each (symbol, UTC date) group becomes one new
    ``<root>/<symbol>/<date>.frag-<epoch_ms>-<uuid>.parquet``. The cost depends
    only on the number of buffered rows, not on what is already on disk.

    Mutates ``buffer`` in place: a symbol's rows are cleared only when all of
    its groups were written; on failure they are kept for the next flush
    (bounded to the newest ``MAX_BUFFER``). Rows that were written before the
    failure are then written again next time, which compaction de-duplicates.

    Returns the total number of rows written.
    """
    root = Path(root)
    total = 0
    for symbol, rows in list(buffer.items()):
        if not rows:
            continue
        try:
            df = pd.DataFrame(rows)
            df["timestamp_ms"] = df["timestamp_ms"].astype("int64")
            out_dir = root / symbol
            out_dir.mkdir(parents=True, exist_ok=True)
            for date_str, group in df.groupby(_utc_dates(df["timestamp_ms"])):
                t0 = time.time()
                # The epoch-ms prefix makes filename order follow write order,
                # which is the order compaction merges in.
                name = f"{date_str}{_FRAG_MARK}{int(t0 * 1000):013d}-{uuid.uuid4().hex}.parquet"
                _atomic_write(group, out_dir / name)
                elapsed = time.time() - t0
                if elapsed > SLOW_IO_WARN_S:
                    print(
                        f"  [flush:depth] WARNING: fragment write {symbol}/{date_str} "
                        f"took {elapsed:.1f}s",
                        flush=True,
                    )
            total += len(rows)
            buffer[symbol] = []
        except Exception as e:
            print(f"  [flush:depth] {symbol}: {type(e).__name__}: {e}", flush=True)
            _requeue(buffer, symbol, rows)

    if total:
        print(f"  [flush:depth] {total} records", flush=True)
    return total


def list_fragments(root: Path, symbol: str, date_str: str) -> list[Path]:
    """Fragments of one (symbol, UTC date), oldest write first."""
    return sorted(
        p
        for p in (Path(root) / symbol).glob(f"{date_str}{_FRAG_MARK}*.parquet")
        if not _is_tmp(p)
    )


def pending_days(root: Path, before: str | None = None) -> list[tuple[str, str]]:
    """Every ``(symbol, date)`` that has fragments on disk, sorted.

    ``before`` (``YYYY-MM-DD``) keeps only dates strictly earlier than it. The
    scan is of the directory tree, so symbols no longer being recorded are
    still found.
    """
    root = Path(root)
    found: set[tuple[str, str]] = set()
    if not root.exists():
        return []
    for p in root.rglob(f"*{_FRAG_MARK}*.parquet"):
        if _is_tmp(p):
            continue
        date_str = p.name.split(_FRAG_MARK, 1)[0]
        if before is None or date_str < before:
            found.add((p.parent.name, date_str))
    return sorted(found)


def compact_day(root: Path, symbol: str, date_str: str) -> int:
    """Merge one day's fragments into its canonical file. Returns rows merged in.

    Reads the canonical ``<date>.parquet`` (if any) and every fragment present
    when the call starts, writes the de-duplicated, time-sorted result back
    atomically, then deletes the fragments it read. A fragment that appears
    while this runs is left for the next call. Returns 0 when there was
    nothing to merge.

    The canonical file is written before the fragments are deleted, so an
    interruption between the two leaves rows duplicated across both (merged
    away by the next call), never missing.

    A corrupt fragment is set aside as a ``.corrupt-`` sidecar and the
    rest of the day is still merged: its rows are missing from the day file,
    which is reported as an ERROR line. A corrupt canonical file is set
    aside the same way; if that rename fails the call raises ``OSError`` and
    changes nothing, because writing a new canonical file would destroy the
    only copy of the old one. Only a file whose content is bad counts as
    corrupt: any other read error (an I/O error, too many open files, no
    memory) is raised and nothing is changed, so the day is retried.

    Raises ``OSError`` after merging if a corrupt fragment could not be set
    aside or a merged fragment could not be deleted. Those files are still
    listed as pending, so the caller must treat the day as not finished.

    Not safe to run twice at once for the same day: the caller serializes.
    """
    out_dir = Path(root) / symbol
    out_path = out_dir / f"{date_str}.parquet"
    frag_paths = list_fragments(root, symbol, date_str)
    if not frag_paths:
        return 0

    t0 = time.time()
    frames: list[pd.DataFrame] = []
    if out_path.exists():
        try:
            frames.append(pd.read_parquet(out_path))
        except Exception as exc:
            if not _is_corrupt(exc):
                raise
            sidecar = _sidecar_path(out_path)
            print(
                f"  [compact:depth] WARNING: corrupt {out_path} "
                f"({type(exc).__name__}: {exc}) - renaming to {sidecar.name}",
                flush=True,
            )
            out_path.rename(sidecar)  # OSError here aborts: see docstring

    consumed: list[Path] = []
    stuck: list[str] = []  # files that stay on disk as pending fragments
    for fp in frag_paths:
        try:
            frames.append(pd.read_parquet(fp))
            consumed.append(fp)
        except Exception as exc:
            if not _is_corrupt(exc):
                raise
            sidecar = _sidecar_path(fp)
            print(
                f"  [compact:depth] ERROR: corrupt fragment {fp} "
                f"({type(exc).__name__}: {exc}) - its rows are NOT in the day file; "
                f"renaming to {sidecar.name}",
                flush=True,
            )
            try:
                fp.rename(sidecar)
            except OSError as rename_err:
                stuck.append(f"could not rename corrupt fragment {fp.name}: {rename_err}")

    if consumed:
        rows_in = sum(len(f) for f in frames)
        merged = _merge(frames)
        _atomic_write(merged, out_path)  # durable before any fragment is deleted
        for fp in consumed:
            try:
                fp.unlink()
            except OSError as unlink_err:
                stuck.append(f"could not delete merged fragment {fp.name}: {unlink_err}")
        _fsync_dir(out_dir)
    if stuck:
        raise OSError("; ".join(stuck))
    if not consumed:
        return 0

    print(
        f"  [compact:depth] {symbol}/{date_str}: {len(consumed)} fragment(s), "
        f"{rows_in} rows in -> {len(merged)} rows ({rows_in - len(merged)} duplicate "
        f"timestamps dropped), {time.time() - t0:.1f}s",
        flush=True,
    )
    return len(merged)


def compact_pending(root: Path, before: str | None = None) -> tuple[int, int]:
    """Compact every day returned by :func:`pending_days`. Returns ``(attempted, failed)``.

    One day failing does not stop the others; its fragments stay on disk and
    are retried by the next call.
    """
    targets = pending_days(root, before)
    failed = 0
    for symbol, date_str in targets:
        try:
            compact_day(root, symbol, date_str)
        except Exception as e:
            failed += 1
            print(
                f"  [compact:depth] ERROR: {symbol}/{date_str} failed "
                f"({type(e).__name__}: {e}) - fragments kept, will retry",
                flush=True,
            )
    return len(targets), failed


def read_depth_day(root: Path, symbol: str, date_str: str) -> pd.DataFrame:
    """Read one UTC day, whether or not it has been compacted yet.

    Merges the canonical file with any fragments, de-duplicated on
    ``timestamp_ms`` and time-sorted. Read-only. Raises ``FileNotFoundError``
    if the day has no data at all.
    """
    out_path = Path(root) / symbol / f"{date_str}.parquet"
    last_err: FileNotFoundError | None = None
    # Safe against a compaction running at the same moment because the
    # fragments are read before the day file: rows only ever move from
    # fragments into the day file, so whatever the fragments held when read
    # is either still in hand or already in the day file read after them. A
    # fragment deleted between listing and reading means start over.
    for _ in range(5):
        try:
            frames = [pd.read_parquet(fp) for fp in list_fragments(root, symbol, date_str)]
        except FileNotFoundError as e:
            last_err = e
            continue
        try:
            frames.insert(0, pd.read_parquet(out_path))
        except FileNotFoundError:
            if not frames and list_fragments(root, symbol, date_str):
                continue  # fragments appeared since we looked
        if not frames:
            raise FileNotFoundError(f"no depth data for {symbol} on {date_str} under {root}")
        return _merge(frames)
    raise last_err or FileNotFoundError(f"{symbol} {date_str}: files kept changing")


def remove_stale_tmp(root: Path, older_than_s: float = _STALE_TMP_S) -> int:
    """Delete ``.tmp.parquet`` files left by a write that was killed. Returns the count.

    A live write finishes in seconds, so a tmp file a day old has no owner.
    """
    root = Path(root)
    removed = 0
    if not root.exists():
        return 0
    cutoff = time.time() - older_than_s
    for p in root.rglob("*.tmp.parquet"):
        try:
            if p.stat().st_mtime < cutoff:
                p.unlink()
                removed += 1
                print(f"  [cleanup] deleted stale {p.relative_to(root.parent)}", flush=True)
        except OSError as e:
            print(f"  [cleanup] WARNING: skipped {p}: {e}", flush=True)
    return removed


def write_depth_parquet(buffer: dict[str, list[dict]], root: Path) -> int:
    """Legacy writer: merge buffered rows straight into the day file.

    Every call reads the whole ``<date>.parquet``, appends, de-duplicates and
    rewrites it, so its cost grows with the size of the day file. The recorder
    no longer uses it (see :func:`write_depth_fragments`); it is kept for
    callers that want one canonical file after every write and whose day
    files stay small.

    Mutates ``buffer`` in place: a symbol's rows are cleared only on a fully
    successful write; on failure they are re-queued (bounded to the newest
    ``_MAX_BUFFER`` rows to guard against OOM).

    Returns the total number of rows written.
    """
    root = Path(root)
    total = 0

    for symbol, rows in list(buffer.items()):
        if not rows:
            continue
        try:
            df = pd.DataFrame(rows)
            df["timestamp_ms"] = df["timestamp_ms"].astype("int64")

            for date_str, group in df.groupby(
                pd.to_datetime(df["timestamp_ms"], unit="ms").dt.strftime("%Y-%m-%d")
            ):
                out_dir = root / symbol
                out_dir.mkdir(parents=True, exist_ok=True)
                out_path = out_dir / f"{date_str}.parquet"

                if out_path.exists():
                    try:
                        existing = pd.read_parquet(out_path)
                        group = pd.concat([existing, group], ignore_index=True)
                    except Exception as exc:
                        # Preserve corrupt file as sidecar, log loudly.
                        sidecar = out_path.with_suffix(
                            f".parquet.corrupt-{int(time.time())}"
                        )
                        print(
                            f"  [flush:depth] WARNING: corrupt read {out_path} "
                            f"({type(exc).__name__}: {exc}) — "
                            f"renaming to {sidecar.name}",
                            flush=True,
                        )
                        try:
                            out_path.rename(sidecar)
                        except OSError as rename_err:
                            print(
                                f"  [flush:depth] ERROR: could not rename corrupt "
                                f"file {out_path}: {rename_err}",
                                flush=True,
                            )
                        # Proceed: group contains only the buffered rows

                    group = group.drop_duplicates(subset=["timestamp_ms"], keep="last")

                # Atomic write: tmp + rename. index=False drops the pandas
                # RangeIndex so the emitted parquet carries only the 5 logical
                # columns (no __index_level_0__ residue).
                tmp_path = out_path.with_suffix(".tmp.parquet")
                group.to_parquet(tmp_path, compression="zstd", index=False)
                tmp_path.replace(out_path)  # atomic on the same filesystem

            total += len(rows)
            # Clear buffer ONLY on success (all date-groups written).
            buffer[symbol] = []

        except Exception as e:
            print(f"  [flush:depth] {symbol}: {e}", flush=True)
            # Re-queue rows on write failure with bounded cap.
            all_rows = rows  # original rows (not cleared)
            if len(all_rows) > _MAX_BUFFER:
                # Keep newest _MAX_BUFFER rows
                all_rows = sorted(all_rows, key=lambda r: r["timestamp_ms"])
                all_rows = all_rows[-_MAX_BUFFER:]
            buffer[symbol] = all_rows

    if total:
        print(f"  [flush:depth] {total} records", flush=True)
    return total


def _file_date(path: Path) -> str | None:
    """The ``YYYY-MM-DD`` a day file or fragment is named for, or None."""
    date_str = path.name.split(_FRAG_MARK, 1)[0] if _FRAG_MARK in path.name else path.stem
    try:
        datetime.strptime(date_str, "%Y-%m-%d")
    except ValueError:
        return None
    return date_str


def prune_old(root: Path, retention_days: int) -> None:
    """Delete files older than ``retention_days``. Opens no data file.

    A day file or fragment goes when the UTC date in its name is before the
    date of the cutoff (now minus ``retention_days``), so a day is kept until
    all of it is older than the window. A ``.corrupt-`` sidecar goes when it
    was last modified before the cutoff. In-progress ``.tmp.parquet`` files
    and parquet files not named for a date are never touched.
    """
    root = Path(root)
    t0 = time.time()
    cutoff = int(t0 * 1000) - retention_days * _MS_PER_DAY
    cutoff_date = datetime.fromtimestamp(cutoff / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
    if not root.exists():
        return
    scanned = deleted = 0
    for p in root.rglob("*.parquet"):
        if _is_tmp(p):
            continue
        scanned += 1
        file_date = _file_date(p)
        if file_date is None or file_date >= cutoff_date:
            continue
        try:
            p.unlink()
            deleted += 1
            print(f"  [cleanup] deleted {p.relative_to(root.parent)}", flush=True)
        except OSError as e:
            print(f"  [cleanup] WARNING: could not delete {p}: {e}", flush=True)
    for p in root.rglob("*.corrupt-*"):
        scanned += 1
        try:
            if p.stat().st_mtime * 1000 < cutoff:
                p.unlink()
                deleted += 1
                print(f"  [cleanup] deleted {p.relative_to(root.parent)}", flush=True)
        except OSError as e:
            print(f"  [cleanup] WARNING: skipped {p}: {e}", flush=True)
    print(
        f"  [cleanup] {scanned} files checked, {deleted} deleted, {time.time() - t0:.1f}s",
        flush=True,
    )
