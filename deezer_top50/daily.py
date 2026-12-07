"""One-pass daily ingestion and sorted aggregate materialization."""

import json
import logging
import os
import shutil
from collections import defaultdict
from contextlib import ExitStack
from datetime import date as Date
from pathlib import Path
from time import monotonic
from typing import IO, NamedTuple, Optional, Union
from uuid import uuid4

from deezer_top50.fsutil import cleanup_stale_partials, staging_dir
from deezer_top50.layout import daily_dir
from deezer_top50.parsing import parse_values

PathInput = Union[str, os.PathLike[str]]
DateInput = Union[Date, str]
LOGGER = logging.getLogger(__name__)


class InvalidShardCountError(ValueError):
    """Raised when the requested number of user shards is invalid."""


class IngestResult(NamedTuple):
    """Summary of one daily ingestion attempt."""

    skipped: bool
    valid_lines: int
    invalid_lines: int


def _date_name(day: DateInput) -> str:
    if isinstance(day, Date):
        return day.strftime("%Y%m%d")
    return day


def _fingerprint(path: Path) -> tuple[int, int]:
    stat = path.stat()
    return stat.st_size, stat.st_mtime_ns


def _load_existing_result(
    marker: Path, expected_date: str, shards: int, source_size: int, source_mtime_ns: int
) -> Optional[IngestResult]:
    try:
        with marker.open("r", encoding="utf-8") as manifest_file:
            manifest = json.load(manifest_file)
    except (OSError, UnicodeError, json.JSONDecodeError):
        return None

    if not isinstance(manifest, dict):
        return None
    if (
        manifest.get("date") != expected_date
        or manifest.get("n_shards") != shards
        or manifest.get("source_size") != source_size
        or manifest.get("source_mtime_ns") != source_mtime_ns
    ):
        return None

    valid_lines = manifest.get("valid_lines")
    invalid_lines = manifest.get("invalid_lines")
    if not isinstance(valid_lines, int) or not isinstance(invalid_lines, int):
        return None
    if valid_lines < 0 or invalid_lines < 0:
        return None
    return IngestResult(True, valid_lines, invalid_lines)


def _open_buckets(staging: Path, shards: int, stack: ExitStack) -> list[IO[str]]:
    return [
        stack.enter_context((staging / f"users-bucket-{shard:03d}.tmp").open("w", encoding="utf-8"))
        for shard in range(shards)
    ]


def _write_country_file(staging: Path, counts: dict[tuple[str, int], int]) -> None:
    with (staging / "country.tsv").open("w", encoding="utf-8", newline="") as output:
        for (country, song_id), count in sorted(counts.items()):
            output.write(f"{country}|{song_id}|{count}\n")


def _write_user_shard(staging: Path, shard: int) -> None:
    bucket_path = staging / f"users-bucket-{shard:03d}.tmp"
    output_path = staging / f"users-shard-{shard:03d}.tsv"
    counts: dict[tuple[int, int], int] = defaultdict(int)

    with bucket_path.open("r", encoding="utf-8") as bucket:
        for row in bucket:
            user_id_text, song_id_text = row.rstrip("\n").split("|", 1)
            counts[(int(user_id_text), int(song_id_text))] += 1

    with output_path.open("w", encoding="utf-8", newline="") as output:
        for (user_id, song_id), count in sorted(counts.items()):
            output.write(f"{user_id}|{song_id}|{count}\n")
    bucket_path.unlink()


def _write_manifest(
    staging: Path,
    expected_date: str,
    shards: int,
    valid_lines: int,
    invalid_lines: int,
    source_size: int,
    source_mtime_ns: int,
) -> None:
    manifest = {
        "date": expected_date,
        "n_shards": shards,
        "valid_lines": valid_lines,
        "invalid_lines": invalid_lines,
        "source_size": source_size,
        "source_mtime_ns": source_mtime_ns,
    }
    with (staging / "_SUCCESS").open("w", encoding="utf-8") as marker:
        json.dump(manifest, marker, sort_keys=True)
        marker.write("\n")
        marker.flush()
        os.fsync(marker.fileno())


def ingest_day(
    log_path: PathInput,
    work_dir: PathInput,
    date: DateInput,
    shards: int,
    force: bool = False,
) -> IngestResult:
    """Ingest a raw daily log into sorted country and user shard aggregates."""
    if not 1 <= shards <= 1024:
        raise InvalidShardCountError(f"shards must be between 1 and 1024, got {shards}")

    source = Path(log_path)
    expected_date = _date_name(date)
    final = daily_dir(work_dir, date)
    marker = final / "_SUCCESS"
    source_size, source_mtime_ns = _fingerprint(source)

    if not force and marker.exists():
        existing = _load_existing_result(
            marker, expected_date, shards, source_size, source_mtime_ns
        )
        if existing is not None:
            LOGGER.info("Skipping unchanged daily log %s", source)
            return existing

    started = monotonic()
    valid_lines = 0
    invalid_lines = 0
    country_counts: dict[tuple[str, int], int] = defaultdict(int)
    parent = final.parent
    cleanup_stale_partials(parent)

    backup = final.parent / f".{final.name}.previous-{uuid4().hex}"
    had_previous = False

    try:
        with staging_dir(final) as staging:
            with ExitStack() as stack:
                buckets = _open_buckets(staging, shards, stack)
                # Replacement keeps unexpected bytes countable during a large ingestion.
                with source.open("r", encoding="utf-8", errors="replace") as source_file:
                    for row in source_file:
                        record = parse_values(row)
                        if record is None:
                            invalid_lines += 1
                            continue
                        valid_lines += 1
                        # Keep this inline to avoid millions of extra function calls per daily log.
                        country_counts[(record.country, record.track_id)] += 1
                        buckets[record.user_id % shards].write(
                            f"{record.user_id}|{record.track_id}\n"
                        )

            for shard in range(shards):
                _write_user_shard(staging, shard)
            _write_country_file(staging, country_counts)
            _write_manifest(
                staging,
                expected_date,
                shards,
                valid_lines,
                invalid_lines,
                source_size,
                source_mtime_ns,
            )

            # Keep the completed result visible until the staged replacement is ready.
            had_previous = final.exists()
            if had_previous:
                os.replace(final, backup)
    except BaseException:
        if had_previous and backup.exists() and not final.exists():
            os.replace(backup, final)
        raise
    else:
        if had_previous:
            shutil.rmtree(backup)

    elapsed = max(monotonic() - started, 1e-9)
    LOGGER.info(
        "Ingested %s: %d lines read, %d valid, %d invalid, %.0f lines/s",
        source,
        valid_lines + invalid_lines,
        valid_lines,
        invalid_lines,
        (valid_lines + invalid_lines) / elapsed,
    )
    return IngestResult(False, valid_lines, invalid_lines)
