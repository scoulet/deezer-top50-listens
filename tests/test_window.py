import json
import logging
from datetime import date
from pathlib import Path
from typing import Optional

import pytest

from deezer_top50.layout import daily_dir, success_marker
from deezer_top50.window import (
    MissingDaysError,
    ShardMismatchError,
    available_days,
    cleanup_old_days,
    country_stream,
    merge_sum,
    user_shard_streams,
)


def _create_day(
    work_dir: Path,
    day: date,
    shards: int = 1,
    country_rows: str = "",
    user_rows: Optional[list[str]] = None,
) -> None:
    final = daily_dir(work_dir, day)
    final.mkdir(parents=True)
    (final / "country.tsv").write_text(country_rows, encoding="utf-8")
    rows = user_rows if user_rows is not None else [""] * shards
    for shard, content in enumerate(rows):
        (final / f"users-shard-{shard:03d}.tsv").write_text(content, encoding="utf-8")
    success_marker(work_dir, day).write_text(
        json.dumps(
            {
                "date": day.strftime("%Y%m%d"),
                "n_shards": shards,
                "valid_lines": 0,
                "invalid_lines": 0,
                "source_size": 0,
                "source_mtime_ns": 0,
            }
        ),
        encoding="utf-8",
    )


def test_merge_sum_merges_sorted_files_and_sums_duplicates(tmp_path: Path) -> None:
    first = tmp_path / "first.tsv"
    second = tmp_path / "second.tsv"
    first.write_text("FR|1|2\nFR|4|1\nUS|2|3\n", encoding="utf-8")
    second.write_text("DE|8|1\nFR|1|4\nFR|4|2\n", encoding="utf-8")

    assert list(merge_sum([first, second])) == [
        ("DE", 8, 1),
        ("FR", 1, 6),
        ("FR", 4, 3),
        ("US", 2, 3),
    ]


def test_country_stream_merges_complete_window(tmp_path: Path) -> None:
    j = date(2024, 1, 3)
    work_dir = tmp_path / "work"
    for offset in range(6, -1, -1):
        day = j.fromordinal(j.toordinal() - offset)
        _create_day(work_dir, day, country_rows=f"FR|{offset + 1}|1\n")

    assert list(country_stream(work_dir, j)) == [
        ("FR", song, 1) for song in range(1, 8)
    ]


@pytest.mark.parametrize("missing_count", [1, 2, 3])
def test_available_days_tolerates_and_warns_for_missing_days(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, missing_count: int
) -> None:
    j = date(2024, 3, 10)
    work_dir = tmp_path / "work"
    missing_offsets = set(range(1, missing_count + 1))
    for offset in range(7):
        if offset not in missing_offsets:
            _create_day(work_dir, j.fromordinal(j.toordinal() - offset))

    with caplog.at_level(logging.WARNING):
        days = available_days(work_dir, j)

    assert j in days
    assert len(days) == 7 - missing_count
    assert "without daily aggregates" in caplog.text


def test_available_days_strict_rejects_missing_day(tmp_path: Path) -> None:
    j = date(2024, 3, 10)
    work_dir = tmp_path / "work"
    for offset in range(6, 0, -1):
        _create_day(work_dir, j.fromordinal(j.toordinal() - offset))

    with pytest.raises(MissingDaysError, match="final window day"):
        available_days(work_dir, j, strict=True)


def test_available_days_rejects_other_missing_days_in_strict_mode(tmp_path: Path) -> None:
    j = date(2024, 3, 10)
    work_dir = tmp_path / "work"
    for offset in range(6, -1, -1):
        if offset != 2:
            _create_day(work_dir, j.fromordinal(j.toordinal() - offset))

    with pytest.raises(MissingDaysError, match="20240308"):
        available_days(work_dir, j, strict=True)


def test_available_days_rejects_inconsistent_shards(tmp_path: Path) -> None:
    j = date(2024, 3, 10)
    work_dir = tmp_path / "work"
    for offset in range(6, -1, -1):
        _create_day(work_dir, j.fromordinal(j.toordinal() - offset), shards=2 if offset == 1 else 1)

    with pytest.raises(ShardMismatchError):
        available_days(work_dir, j)


def test_user_shard_streams_merge_corresponding_shards(tmp_path: Path) -> None:
    j = date(2024, 1, 1)
    previous = date(2023, 12, 31)
    work_dir = tmp_path / "work"
    _create_day(work_dir, previous, 2, user_rows=["2|1|1\n", "1|2|2\n"])
    _create_day(work_dir, j, 2, user_rows=["2|1|2\n4|3|1\n", "1|2|1\n"])

    streams = user_shard_streams(work_dir, j)

    assert len(streams) == 2
    assert list(streams[0]) == [(2, 1, 3), (4, 3, 1)]
    assert list(streams[1]) == [(1, 2, 3)]


def test_cleanup_old_days_removes_only_strictly_old_daily_directories(tmp_path: Path) -> None:
    work_dir = tmp_path / "work"
    for day in (
        date(2023, 12, 24),
        date(2023, 12, 25),
        date(2023, 12, 28),
        date(2023, 12, 31),
        date(2024, 1, 3),
    ):
        _create_day(work_dir, day)
    malformed = work_dir / "daily" / "2024010x"
    invalid_date = work_dir / "daily" / "20240230"
    unrelated = work_dir / "daily" / "notes"
    malformed.mkdir()
    invalid_date.mkdir()
    unrelated.mkdir()
    raw_log = tmp_path / "listen-20231201.log"
    raw_log.write_text("raw", encoding="utf-8")

    cleanup_old_days(work_dir, date(2024, 1, 3))

    assert not daily_dir(work_dir, date(2023, 12, 24)).exists()
    assert not daily_dir(work_dir, date(2023, 12, 25)).exists()
    assert daily_dir(work_dir, date(2023, 12, 28)).exists()
    assert daily_dir(work_dir, date(2023, 12, 31)).exists()
    assert daily_dir(work_dir, date(2024, 1, 3)).exists()
    assert malformed.exists()
    assert invalid_date.exists()
    assert unrelated.exists()
    assert raw_log.exists()


def test_cleanup_old_days_tolerates_missing_daily_root(tmp_path: Path) -> None:
    cleanup_old_days(tmp_path / "work", date(2024, 1, 3))
