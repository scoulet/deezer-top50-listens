import hashlib
import json
from datetime import date, timedelta
from pathlib import Path

import pytest
from conftest import write_daily_logs

from deezer_top50.daily import ingest_day
from deezer_top50.layout import country_output, daily_dir, user_output
from deezer_top50.pipeline import PipelineConfig, run


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _pipeline_config(input_dir: Path, work_dir: Path, output_dir: Path) -> PipelineConfig:
    return PipelineConfig(
        input_dir=input_dir,
        work_dir=work_dir,
        output_dir=output_dir,
        shards=3,
        top_n=2,
        strict=True,
        keep_all=True,
    )


def test_two_runs_are_identical_without_raw_logs_on_second_run(tmp_path: Path) -> None:
    j = date(2024, 1, 7)
    rows_by_day = {
        j - timedelta(days=offset): [
            (offset + 1, 1, "FR"),
            (offset + 1, 2, "US"),
            (offset + 2, 1, "FR"),
        ]
        for offset in range(7)
    }
    input_dir = tmp_path / "input"
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "output"
    write_daily_logs(input_dir, rows_by_day)
    config = _pipeline_config(input_dir, work_dir, output_dir)

    run(j, config)
    country_hash = _digest(country_output(output_dir, j))
    user_hash = _digest(user_output(output_dir, j))
    for log in input_dir.iterdir():
        log.unlink()

    run(j, config)

    assert _digest(country_output(output_dir, j)) == country_hash
    assert _digest(user_output(output_dir, j)) == user_hash


def test_pipeline_reingests_a_changed_raw_log(tmp_path: Path) -> None:
    j = date(2024, 1, 7)
    rows_by_day = {
        j - timedelta(days=offset): [(1, 10, "FR")]
        for offset in range(7)
    }
    input_dir = tmp_path / "input"
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "output"
    write_daily_logs(input_dir, rows_by_day)
    config = _pipeline_config(input_dir, work_dir, output_dir)

    run(j, config)
    target = input_dir / f"listen-{j:%Y%m%d}.log"
    target.write_text("2|10|FR\n2|20|FR\n", encoding="utf-8")

    run(j, config)

    assert country_output(output_dir, j).read_text(encoding="utf-8") == "FR|1:6,2:2\n"


def test_interrupted_ingestion_leaves_no_partial_result_and_can_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log = tmp_path / "listen-20240107.log"
    log.write_text("1|1|FR\n2|1|FR\ninvalid\n", encoding="utf-8")
    work_dir = tmp_path / "work"
    from deezer_top50 import daily

    original = daily._write_country_file
    monkeypatch.setattr(
        daily,
        "_write_country_file",
        lambda staging, counts: (_ for _ in ()).throw(RuntimeError("simulated crash")),
    )

    with pytest.raises(RuntimeError, match="simulated crash"):
        ingest_day(log, work_dir, date(2024, 1, 7), shards=2)

    assert not daily_dir(work_dir, date(2024, 1, 7)).exists()
    assert not list((work_dir / "daily").glob("*.partial-*"))

    monkeypatch.setattr(daily, "_write_country_file", original)
    result = ingest_day(log, work_dir, date(2024, 1, 7), shards=2)

    assert result.skipped is False
    manifest = json.loads((daily_dir(work_dir, date(2024, 1, 7)) / "_SUCCESS").read_text())
    assert manifest["valid_lines"] == 2
    assert manifest["invalid_lines"] == 1
