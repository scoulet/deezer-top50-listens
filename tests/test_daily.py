import json
import os
from datetime import date
from pathlib import Path

import pytest

from deezer_top50.daily import InvalidShardCountError, ingest_day
from deezer_top50.layout import country_file, daily_dir, success_marker, user_shard_file
from deezer_top50.models import DailyManifest, ManifestValidationError
from scripts.gen_synthetic import generate_log


def _write_log(path: Path, rows: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(rows), encoding="utf-8")


@pytest.mark.parametrize("shards", [1, 7])
def test_ingest_day_computes_sorted_country_and_user_counts(
    tmp_path: Path, shards: int
) -> None:
    log = tmp_path / "input" / "listen-20240102.log"
    _write_log(
        log,
        [
            "2|1|FR\n",
            "1|1|FR\n",
            "2|1|FR\n",
            "1|2|US\n",
            "broken\n",
            "3|7|US\r\n",
        ],
    )

    result = ingest_day(log, tmp_path / "work", date(2024, 1, 2), shards)

    assert not result.skipped
    assert result.valid_lines == 5
    assert result.invalid_lines == 1
    assert country_file(tmp_path / "work", date(2024, 1, 2)).read_text() == (
        "FR|1|1\nFR|2|2\nUS|1|1\nUS|3|1\n"
    )
    user_counts: dict[tuple[int, int], int] = {}
    for shard in range(shards):
        shard_path = user_shard_file(tmp_path / "work", date(2024, 1, 2), shard)
        for row in shard_path.read_text().splitlines():
            user_id, song_id, count = map(int, row.split("|"))
            assert user_id % shards == shard
            user_counts[(user_id, song_id)] = count
    assert user_counts == {(1, 1): 1, (1, 2): 2, (2, 1): 1, (7, 3): 1}

    result_dir = daily_dir(tmp_path / "work", date(2024, 1, 2))
    for shard in range(shards):
        assert not (result_dir / f"users-bucket-{shard:03d}.tmp").exists()


def test_ingest_day_accepts_empty_file_and_one_user(tmp_path: Path) -> None:
    log = tmp_path / "listen-20240101.log"
    log.write_text("", encoding="utf-8")

    result = ingest_day(log, tmp_path / "work", "20240101", 1)

    assert (result.valid_lines, result.invalid_lines) == (0, 0)
    assert country_file(tmp_path / "work", "20240101").read_text() == ""
    assert user_shard_file(tmp_path / "work", "20240101", 0).read_text() == ""


def test_ingest_day_skips_unchanged_source(tmp_path: Path) -> None:
    log = tmp_path / "listen-20240101.log"
    _write_log(log, ["1|4|FR\n", "bad\n"])
    work = tmp_path / "work"

    first = ingest_day(log, work, "20240101", 3)
    marker_mtime = success_marker(work, "20240101").stat().st_mtime_ns
    second = ingest_day(log, work, "20240101", 3)

    assert not first.skipped
    assert second.skipped
    assert second.valid_lines == 1
    assert success_marker(work, "20240101").stat().st_mtime_ns == marker_mtime


def test_ingest_day_recomputes_when_source_changes(tmp_path: Path) -> None:
    log = tmp_path / "listen-20240101.log"
    _write_log(log, ["1|4|FR\n"])
    work = tmp_path / "work"
    ingest_day(log, work, "20240101", 2)

    old_stat = log.stat()
    with log.open("a", encoding="utf-8") as output:
        output.write("2|4|FR\n")
    os.utime(log, ns=(old_stat.st_atime_ns, old_stat.st_mtime_ns + 1_000_000))
    result = ingest_day(log, work, "20240101", 2)

    assert not result.skipped
    assert result.valid_lines == 2
    assert country_file(work, "20240101").read_text() == "FR|1|1\nFR|2|1\n"
    manifest = json.loads(success_marker(work, "20240101").read_text())
    assert manifest["source_size"] == log.stat().st_size
    assert manifest["source_mtime_ns"] == log.stat().st_mtime_ns


def test_ingest_day_spills_and_merges_country_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from deezer_top50 import daily

    monkeypatch.setattr(daily, "COUNTRY_SPILL_LIMIT", 2)
    log = tmp_path / "listen-20240101.log"
    _write_log(log, ["1|4|FR\n", "2|5|FR\n", "1|6|FR\n", "3|7|US\n"])
    work = tmp_path / "work"

    ingest_day(log, work, "20240101", 2)

    assert country_file(work, "20240101").read_text() == "FR|1|2\nFR|2|1\nUS|3|1\n"
    assert not list((work / "daily" / "20240101").glob("country-spill-*"))


def test_ingest_day_force_recomputes_unchanged_source(tmp_path: Path) -> None:
    log = tmp_path / "listen-20240101.log"
    _write_log(log, ["1|4|FR\n"])
    work = tmp_path / "work"
    ingest_day(log, work, "20240101", 1)

    assert ingest_day(log, work, "20240101", 1, force=True).skipped is False


@pytest.mark.parametrize("shards", [0, -1, 1025])
def test_ingest_day_rejects_invalid_shard_count(tmp_path: Path, shards: int) -> None:
    log = tmp_path / "listen-20240101.log"
    log.write_text("1|4|FR\n", encoding="utf-8")

    with pytest.raises(InvalidShardCountError):
        ingest_day(log, tmp_path / "work", "20240101", shards)


def test_synthetic_generator_is_reproducible_and_streams_corruption(tmp_path: Path) -> None:
    first = tmp_path / "first.log"
    second = tmp_path / "second.log"
    generate_log(first, 20, 20, 50, seed=7, corrupt_every=5, exponent=1.2)
    generate_log(second, 20, 20, 50, seed=7, corrupt_every=5, exponent=1.2)

    assert first.read_bytes() == second.read_bytes()
    assert first.read_text(encoding="utf-8").splitlines().count("corrupted|line") == 4


def test_daily_manifest_round_trips_valid_json() -> None:
    manifest = DailyManifest(
        date="20240101",
        n_shards=4,
        valid_lines=10,
        invalid_lines=2,
        source_size=120,
        source_mtime_ns=123456789,
    )

    assert DailyManifest.from_json(manifest.to_json()) == manifest


@pytest.mark.parametrize(
    "changes",
    [
        {"date": "20240230"},
        {"n_shards": 0},
        {"valid_lines": -1},
        {"invalid_lines": True},
        {"source_size": "120"},
        {"unexpected": 1},
    ],
)
def test_daily_manifest_rejects_invalid_json(changes: dict[str, object]) -> None:
    value: dict[str, object] = {
        "date": "20240101",
        "n_shards": 4,
        "valid_lines": 10,
        "invalid_lines": 2,
        "source_size": 120,
        "source_mtime_ns": 123456789,
    }
    value.update(changes)

    with pytest.raises(ManifestValidationError):
        DailyManifest.from_json(value)


def test_manifest_records_complete_metadata(tmp_path: Path) -> None:
    log = tmp_path / "listen-20240101.log"
    _write_log(log, ["1|4|FR\n", "bad\n"])
    work = tmp_path / "work"

    ingest_day(log, work, "20240101", 4)

    manifest = json.loads(success_marker(work, "20240101").read_text())
    assert manifest == {
        "date": "20240101",
        "n_shards": 4,
        "valid_lines": 1,
        "invalid_lines": 1,
        "source_size": log.stat().st_size,
        "source_mtime_ns": log.stat().st_mtime_ns,
    }
    assert not list((work / "daily").glob("*.partial-*"))
