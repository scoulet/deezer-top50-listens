import os
from pathlib import Path

import pytest

from deezer_top50.fsutil import (
    PipelineLockError,
    atomic_write,
    cleanup_stale_partials,
    pipeline_lock,
    staging_dir,
)
from deezer_top50.layout import (
    country_file,
    country_output,
    daily_dir,
    success_marker,
    user_output,
    user_shard_file,
)


def test_atomic_write_publishes_and_overwrites_file(tmp_path: Path) -> None:
    destination = tmp_path / "output.txt"

    with atomic_write(destination) as output:
        output.write("first\n")
    with atomic_write(destination) as output:
        output.write("second\n")

    assert destination.read_text(encoding="utf-8") == "second\n"
    assert list(tmp_path.iterdir()) == [destination]


def test_atomic_write_failure_leaves_no_file_or_temporary(tmp_path: Path) -> None:
    destination = tmp_path / "output.txt"

    with pytest.raises(RuntimeError, match="simulated crash"), atomic_write(destination) as output:
        output.write("partial")
        raise RuntimeError("simulated crash")

    assert not destination.exists()
    assert not list(tmp_path.iterdir())


def test_atomic_write_failure_preserves_existing_file(tmp_path: Path) -> None:
    destination = tmp_path / "output.txt"
    destination.write_text("stable\n", encoding="utf-8")

    with pytest.raises(RuntimeError), atomic_write(destination) as output:
        output.write("partial")
        raise RuntimeError("failed write")

    assert destination.read_text(encoding="utf-8") == "stable\n"
    assert list(tmp_path.iterdir()) == [destination]


def test_staging_dir_is_sibling_and_publishes_on_success(tmp_path: Path) -> None:
    final = tmp_path / "daily" / "20241231"

    with staging_dir(final) as staging:
        assert staging.parent == final.parent
        assert staging.name.startswith("20241231.partial-")
        (staging / "_SUCCESS").write_text("done", encoding="utf-8")

    assert (final / "_SUCCESS").read_text(encoding="utf-8") == "done"
    assert not list(final.parent.glob("*.partial-*"))


def test_staging_dir_failure_removes_all_partial_data(tmp_path: Path) -> None:
    final = tmp_path / "daily" / "20241231"

    with pytest.raises(RuntimeError, match="simulated crash"), staging_dir(final) as staging:
        (staging / "country.tsv").write_text("partial", encoding="utf-8")
        raise RuntimeError("simulated crash")

    assert not final.exists()
    assert not list(final.parent.glob("*.partial-*"))


def test_cleanup_stale_partials_only_removes_matching_entries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from deezer_top50 import fsutil

    monkeypatch.setattr(fsutil, "_pid_is_running", lambda pid: False)
    stale_directory = tmp_path / "20241230.partial-12"
    stale_file = tmp_path / "20241231.partial-34"
    unrelated = tmp_path / "20241231.complete"
    stale_directory.mkdir()
    (stale_directory / "country.tsv").write_text("stale", encoding="utf-8")
    stale_file.write_text("stale", encoding="utf-8")
    unrelated.write_text("keep", encoding="utf-8")

    cleanup_stale_partials(tmp_path)

    assert not stale_directory.exists()
    assert not stale_file.exists()
    assert unrelated.exists()


def test_cleanup_stale_partials_preserves_live_process(tmp_path: Path) -> None:
    active = tmp_path / f"20241231.partial-{os.getpid()}"
    active.mkdir()

    cleanup_stale_partials(tmp_path)

    assert active.exists()


def test_pipeline_lock_rejects_a_second_owner(tmp_path: Path) -> None:
    work_dir = tmp_path / "work"

    with (
        pipeline_lock(work_dir),
        pytest.raises(PipelineLockError, match="already in use"),
        pipeline_lock(work_dir),
    ):
        pass


def test_cleanup_stale_partials_accepts_missing_directory(tmp_path: Path) -> None:
    cleanup_stale_partials(tmp_path / "missing")


def test_layout_paths_are_pure(tmp_path: Path) -> None:
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "output"
    day = "20241231"

    assert daily_dir(work_dir, day) == work_dir / "daily" / day
    assert country_file(work_dir, day) == daily_dir(work_dir, day) / "country.tsv"
    assert user_shard_file(work_dir, day, 7) == daily_dir(work_dir, day) / "users-shard-007.tsv"
    assert success_marker(work_dir, day) == daily_dir(work_dir, day) / "_SUCCESS"
    assert country_output(output_dir, day) == output_dir / "country_top50_20241231.txt"
    assert user_output(output_dir, day) == output_dir / "user_top50_20241231.txt"
    assert not work_dir.exists()
    assert not output_dir.exists()


def test_staging_dir_fails_without_hiding_existing_collision(tmp_path: Path) -> None:
    final = tmp_path / "20241231"
    collision = final.parent / f"{final.name}.partial-{os.getpid()}"
    collision.mkdir()

    with pytest.raises(FileExistsError), staging_dir(final):
        pass

    assert collision.exists()
