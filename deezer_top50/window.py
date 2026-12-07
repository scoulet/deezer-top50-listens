"""Streaming aggregation over the seven-day rolling window."""

import heapq
import json
import logging
import os
import re
import shutil
from collections.abc import Iterator
from contextlib import ExitStack
from datetime import date
from itertools import groupby
from pathlib import Path
from typing import IO, NamedTuple, Union

from deezer_top50.dates import window_dates
from deezer_top50.layout import country_file, success_marker, user_shard_file
from deezer_top50.logutil import emit
from deezer_top50.models import WINDOW_DAYS, DailyManifest, ManifestValidationError

PathInput = Union[str, os.PathLike[str]]
AggregateKey = Union[int, str]
AggregateRow = tuple[AggregateKey, int, int]
LOGGER = logging.getLogger(__name__)
_DAILY_DIRECTORY = re.compile(r"\d{8}", re.ASCII)


class MissingDaysError(ValueError):
    """Raised when required daily aggregates are unavailable."""


class ShardMismatchError(ValueError):
    """Raised when available days use different shard counts."""


class MalformedAggregateError(ValueError):
    """Raised when an internal sorted aggregate is malformed."""


class WindowDayMeta(NamedTuple):
    """Window date and shard count loaded from its daily manifest."""

    day: date
    shard_count: int


def _read_manifest(marker: Path) -> DailyManifest:
    try:
        with marker.open("r", encoding="utf-8") as manifest_file:
            decoded = json.load(manifest_file)
        return DailyManifest.from_json(decoded)
    except (OSError, UnicodeError, json.JSONDecodeError, ManifestValidationError) as exc:
        raise ValueError(f"Cannot read daily manifest: {marker}") from exc


def _manifest_for_day(work_dir: PathInput, day: date) -> WindowDayMeta:
    marker = success_marker(work_dir, day)
    manifest = _read_manifest(marker)
    expected_date = day.strftime("%Y%m%d")
    if manifest.date != expected_date:
        raise ValueError(f"Manifest date does not match its directory: {marker}")
    return WindowDayMeta(day, manifest.n_shards)


def available_days(
    work_dir: PathInput,
    j: date,
    strict: bool = False,
    window_days: int = WINDOW_DAYS,
) -> list[date]:
    """Return available completed window days and validate shard consistency."""
    expected = window_dates(j, window_days)
    present: list[WindowDayMeta] = []
    for day in expected:
        if success_marker(work_dir, day).is_file():
            present.append(_manifest_for_day(work_dir, day))

    missing = [day for day in expected if day not in {item.day for item in present}]
    if j in missing:
        raise MissingDaysError(f"Aggregate for final window day is missing: {j:%Y%m%d}")
    if missing and strict:
        formatted = ", ".join(day.strftime("%Y%m%d") for day in missing)
        raise MissingDaysError(f"Required daily aggregates are missing: {formatted}")
    if missing:
        emit(
            LOGGER,
            logging.WARNING,
            "merge",
            "skipped",
            "Computing window without daily aggregates for some required dates",
            window_date=j.strftime("%Y%m%d"),
            missing_days=",".join(day.strftime("%Y%m%d") for day in missing),
        )

    shard_counts = {item.shard_count for item in present}
    if len(shard_counts) > 1:
        details = ", ".join(
            f"{item.day:%Y%m%d}={item.shard_count}" for item in sorted(present)
        )
        raise ShardMismatchError(f"Inconsistent shard counts in window: {details}")
    return [item.day for item in present]


def _parse_aggregate_row(row: str, path: Path, line_number: int) -> AggregateRow:
    fields = row.rstrip("\n").split("|")
    if len(fields) != 3:
        raise MalformedAggregateError(f"Expected three fields at {path}:{line_number}")
    key_text, song_text, count_text = fields
    try:
        song_id = int(song_text)
        count = int(count_text)
    except ValueError as exc:
        raise MalformedAggregateError(f"Invalid integer at {path}:{line_number}") from exc
    if song_id <= 0 or count <= 0:
        raise MalformedAggregateError(f"Non-positive value at {path}:{line_number}")

    key: AggregateKey
    if key_text.isascii() and key_text.isdigit():
        key = int(key_text)
    elif len(key_text) == 2 and key_text.isascii() and key_text.isupper():
        key = key_text
    else:
        raise MalformedAggregateError(f"Invalid aggregate key at {path}:{line_number}")
    return key, song_id, count


def _aggregate_rows(path: Path, handle: IO[str]) -> Iterator[AggregateRow]:
    for line_number, row in enumerate(handle, 1):
        yield _parse_aggregate_row(row, path, line_number)


def merge_sum(paths: list[PathInput]) -> Iterator[AggregateRow]:
    """Merge sorted daily aggregates and sum identical (key, song) rows."""
    aggregate_paths = [Path(path) for path in paths]
    with ExitStack() as stack:
        streams = [
            _aggregate_rows(path, stack.enter_context(path.open("r", encoding="utf-8")))
            for path in aggregate_paths
        ]
        merged = heapq.merge(*streams, key=lambda item: (item[0], item[1]))
        for aggregate_key, grouped_rows in groupby(merged, key=lambda item: (item[0], item[1])):
            yield aggregate_key[0], aggregate_key[1], sum(row[2] for row in grouped_rows)


def country_stream(
    work_dir: PathInput,
    j: date,
    strict: bool = False,
    window_days: int = WINDOW_DAYS,
) -> Iterator[AggregateRow]:
    """Yield window country aggregates, sorted by country and song."""
    days = available_days(work_dir, j, strict, window_days)
    yield from merge_sum([country_file(work_dir, day) for day in days])


def user_shard_streams(
    work_dir: PathInput,
    j: date,
    strict: bool = False,
    window_days: int = WINDOW_DAYS,
) -> list[Iterator[AggregateRow]]:
    """Return one merged stream per user shard, in shard-number order."""
    manifests = [
        _manifest_for_day(work_dir, day)
        for day in available_days(work_dir, j, strict, window_days)
    ]
    if not manifests:
        raise MissingDaysError("No completed daily aggregates are available")
    shard_count = manifests[0].shard_count
    return [
        merge_sum([user_shard_file(work_dir, day.day, shard) for day in manifests])
        for shard in range(shard_count)
    ]


def cleanup_old_days(
    work_dir: PathInput, j: date, window_days: int = WINDOW_DAYS
) -> int:
    """Remove completed daily directories outside the rolling window."""
    root = Path(work_dir) / "daily"
    if not root.exists():
        return 0
    if not root.is_dir():
        raise NotADirectoryError(str(root))

    cutoff = window_dates(j, window_days)[0]
    removed_dirs = 0
    for entry in root.iterdir():
        if not entry.is_dir() or not _DAILY_DIRECTORY.fullmatch(entry.name):
            continue
        try:
            day = date(int(entry.name[:4]), int(entry.name[4:6]), int(entry.name[6:8]))
        except ValueError:
            continue
        if day < cutoff:
            shutil.rmtree(entry)
            removed_dirs += 1
    return removed_dirs
