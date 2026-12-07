"""One-pass daily ingestion and sorted aggregate materialization."""

import json
import logging
import os
import shutil
from collections import defaultdict
from collections.abc import Iterator
from contextlib import ExitStack
from datetime import date as Date
from heapq import merge
from itertools import groupby
from pathlib import Path
from time import monotonic
from typing import IO, NamedTuple, Optional, Union
from uuid import uuid4

from deezer_top50.fsutil import cleanup_stale_partials, staging_dir
from deezer_top50.layout import daily_dir
from deezer_top50.logutil import emit, run_context, timed_operation
from deezer_top50.models import (
    COUNTRY_SPILL_LIMIT,
    MAX_SHARDS,
    MIN_SHARDS,
    DailyManifest,
    ManifestValidationError,
)
from deezer_top50.parsing import parse_values

PathInput = Union[str, os.PathLike[str]]
DateInput = Union[Date, str]
LOGGER = logging.getLogger(__name__)
CountryRow = tuple[str, int, int]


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
            decoded = json.load(manifest_file)
        manifest = DailyManifest.from_json(decoded)
    except (OSError, UnicodeError, json.JSONDecodeError, ManifestValidationError):
        return None

    if (
        manifest.date != expected_date
        or manifest.n_shards != shards
        or manifest.source_size != source_size
        or manifest.source_mtime_ns != source_mtime_ns
    ):
        return None
    return IngestResult(True, manifest.valid_lines, manifest.invalid_lines)


def _open_buckets(staging: Path, shards: int, stack: ExitStack) -> list[IO[str]]:
    return [
        stack.enter_context((staging / f"users-bucket-{shard:03d}.tmp").open("w", encoding="utf-8"))
        for shard in range(shards)
    ]


def _spill_country_counts(
    staging: Path, counts: dict[tuple[str, int], int], spill_number: int
) -> None:
    path = staging / f"country-spill-{spill_number:03d}.tmp"
    with path.open("w", encoding="utf-8", newline="") as output:
        for (country, song_id), count in sorted(counts.items()):
            output.write(f"{country}|{song_id}|{count}\n")
    counts.clear()


def _read_country_rows(handle: IO[str]) -> Iterator[CountryRow]:
    for line in handle:
        country, song_id, count = line.rstrip("\n").split("|")
        yield country, int(song_id), int(count)


def _write_country_file(staging: Path, counts: dict[tuple[str, int], int]) -> None:
    spill_paths = sorted(staging.glob("country-spill-*.tmp"))
    with (
        (staging / "country.tsv").open("w", encoding="utf-8", newline="") as output,
        ExitStack() as stack,
    ):
        streams = [
            _read_country_rows(stack.enter_context(path.open("r", encoding="utf-8")))
            for path in spill_paths
        ]
        if counts:
            streams.append(
                iter(
                    (country, song_id, count)
                    for (country, song_id), count in sorted(counts.items())
                )
            )
        ordered = merge(*streams, key=lambda row: (row[0], row[1]))
        for (country, song_id), group in groupby(ordered, key=lambda row: row[:2]):
            output.write(f"{country}|{song_id}|{sum(row[2] for row in group)}\n")
    for path in spill_paths:
        path.unlink()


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
    manifest = DailyManifest(
        date=expected_date,
        n_shards=shards,
        valid_lines=valid_lines,
        invalid_lines=invalid_lines,
        source_size=source_size,
        source_mtime_ns=source_mtime_ns,
    )
    with (staging / "_SUCCESS").open("w", encoding="utf-8") as marker:
        json.dump(manifest.to_json(), marker, sort_keys=True)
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
    with run_context():
        return _ingest_day(log_path, work_dir, date, shards, force)


def _ingest_day(
    log_path: PathInput,
    work_dir: PathInput,
    date: DateInput,
    shards: int,
    force: bool,
) -> IngestResult:
    if not MIN_SHARDS <= shards <= MAX_SHARDS:
        raise InvalidShardCountError(
            f"shards must be between {MIN_SHARDS} and {MAX_SHARDS}, got {shards}"
        )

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
            emit(
                LOGGER,
                logging.INFO,
                "ingestion",
                "skipped",
                "Unchanged daily log skipped",
                day=expected_date,
                shard_count=shards,
                valid_lines=existing.valid_lines,
                invalid_lines=existing.invalid_lines,
                duration_ms=0,
            )
            return existing

    with timed_operation(
        LOGGER, "ingestion", day=expected_date, shard_count=shards
    ) as operation:
        started = monotonic()
        valid_lines = 0
        invalid_lines = 0
        country_counts: dict[tuple[str, int], int] = defaultdict(int)
        country_spills = 0
        cleanup_stale_partials(final.parent)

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
                            # Keep this inline to avoid millions of extra calls in the hot path.
                            country_counts[(record.country, record.track_id)] += 1
                            # Bound country cardinality independently of the daily input volume.
                            if len(country_counts) >= COUNTRY_SPILL_LIMIT:
                                _spill_country_counts(staging, country_counts, country_spills)
                                country_spills += 1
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
        operation.add(
            valid_lines=valid_lines,
            invalid_lines=invalid_lines,
            throughput_rows_s=int((valid_lines + invalid_lines) / elapsed),
        )
    return IngestResult(False, valid_lines, invalid_lines)
