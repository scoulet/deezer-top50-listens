"""Streaming aggregation over the seven-day rolling window."""

import heapq
import json
import logging
import os
import re
import shutil
from collections.abc import Iterator
from contextlib import ExitStack
from datetime import date, timedelta
from itertools import groupby
from pathlib import Path
from typing import IO, NamedTuple, Union

from deezer_top50.dates import window_dates
from deezer_top50.layout import country_file, success_marker, user_shard_file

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


class DayManifest(NamedTuple):
    """Daily manifest fields needed for window aggregation."""

    day: date
    shards: int


def _read_manifest(marker: Path) -> dict[str, object]:
    try:
        with marker.open("r", encoding="utf-8") as manifest_file:
            manifest = json.load(manifest_file)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Cannot read daily manifest: {marker}") from exc
    if not isinstance(manifest, dict):
        raise ValueError(f"Daily manifest is not an object: {marker}")
    return manifest


def _manifest_for_day(work_dir: PathInput, day: date) -> DayManifest:
    marker = success_marker(work_dir, day)
    manifest = _read_manifest(marker)
    expected_date = day.strftime("%Y%m%d")
    shards = manifest.get("n_shards")
    if manifest.get("date") != expected_date:
        raise ValueError(f"Manifest date does not match its directory: {marker}")
    if not isinstance(shards, int) or not 1 <= shards <= 1024:
        raise ValueError(f"Invalid shard count in daily manifest: {marker}")
    return DayManifest(day, shards)


def available_days(
    work_dir: PathInput, j: date, strict: bool = False
) -> list[date]:
    """Return available completed days in [J-6, J] and validate shard consistency."""
    expected = window_dates(j)
    present: list[DayManifest] = []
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
        LOGGER.warning(
            "Computing window through %s without daily aggregates for %s",
            j.strftime("%Y%m%d"),
            ", ".join(day.strftime("%Y%m%d") for day in missing),
        )

    shard_counts = {item.shards for item in present}
    if len(shard_counts) > 1:
        details = ", ".join(
            f"{item.day:%Y%m%d}={item.shards}" for item in sorted(present)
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
    work_dir: PathInput, j: date, strict: bool = False
) -> Iterator[AggregateRow]:
    """Yield window country aggregates, sorted by country and song."""
    days = available_days(work_dir, j, strict)
    yield from merge_sum([country_file(work_dir, day) for day in days])


def user_shard_streams(
    work_dir: PathInput, j: date, strict: bool = False
) -> list[Iterator[AggregateRow]]:
    """Return one merged stream per user shard, in shard-number order."""
    manifests = [_manifest_for_day(work_dir, day) for day in available_days(work_dir, j, strict)]
    if not manifests:
        raise MissingDaysError("No completed daily aggregates are available")
    shard_count = manifests[0].shards
    return [
        merge_sum([user_shard_file(work_dir, day.day, shard) for day in manifests])
        for shard in range(shard_count)
    ]


def cleanup_old_days(work_dir: PathInput, j: date) -> None:
    """Remove completed daily directories strictly older than J-6."""
    root = Path(work_dir) / "daily"
    if not root.exists():
        return
    if not root.is_dir():
        raise NotADirectoryError(str(root))

    cutoff = j - timedelta(days=6)
    for entry in root.iterdir():
        if not entry.is_dir() or not _DAILY_DIRECTORY.fullmatch(entry.name):
            continue
        try:
            day = date(int(entry.name[:4]), int(entry.name[4:6]), int(entry.name[6:8]))
        except ValueError:
            continue
        if day < cutoff:
            shutil.rmtree(entry)
