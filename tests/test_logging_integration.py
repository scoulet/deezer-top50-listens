import json
from datetime import date
from pathlib import Path

from conftest import write_daily_logs

from deezer_top50.cli import main
from deezer_top50.pipeline import PipelineConfig, run


def _events(text: str) -> list[dict[str, object]]:
    return [json.loads(line) for line in text.splitlines()]


def test_pipeline_json_logs_follow_one_run_contract(tmp_path: Path, capsys) -> None:
    j = date(2024, 1, 7)
    write_daily_logs(tmp_path / "input", {j: [(10, 1, "FR"), (20, 1, "FR")]})

    result = main(
        [
            "--date",
            "20240107",
            "--input-dir",
            str(tmp_path / "input"),
            "--work-dir",
            str(tmp_path / "work"),
            "--output-dir",
            str(tmp_path / "output"),
            "--shards",
            "2",
            "--skip-users",
            "--keep-all",
            "--log-format",
            "json",
            "--run-id",
            "cli-run",
        ]
    )

    assert result == 0
    records = _events(capsys.readouterr().err)
    assert {record["run_id"] for record in records} == {"cli-run"}
    terminals = [
        record
        for record in records
        if record.get("event") == "pipeline"
        and record.get("status") in {"completed", "failed"}
    ]
    assert len(terminals) == 1
    assert terminals[0]["status"] == "completed"
    durations = terminals[0]["stage_durations_ms"]
    assert isinstance(durations, dict)
    assert set(durations) == {"ingestion", "country", "users", "retention"}
    assert any(record["event"] == "ingestion" for record in records)
    assert any(record["event"] == "merge" for record in records)
    assert any(record["event"] == "ranking" for record in records)
    assert any(record["event"] == "output" for record in records)
    ingestion_complete = next(
        record
        for record in records
        if record.get("event") == "ingestion" and record.get("status") == "completed"
    )
    assert ingestion_complete["valid_lines"] == 2
    assert ingestion_complete["invalid_lines"] == 0
    assert ingestion_complete["throughput_rows_s"] >= 0


def test_logging_does_not_emit_one_record_per_shard(tmp_path: Path, capsys) -> None:
    j = date(2024, 1, 7)
    write_daily_logs(tmp_path / "input", {j: [(10, 1, "FR")]})
    config = PipelineConfig(
        input_dir=tmp_path / "input",
        work_dir=tmp_path / "work",
        output_dir=tmp_path / "output",
        shards=16,
        skip_users=False,
        keep_all=True,
    )

    from deezer_top50.logutil import configure_logging, reset_logging, run_context

    configure_logging(level="INFO", log_format="json")
    try:
        with run_context("shards-run"):
            run(j, config)
    finally:
        reset_logging()

    records = _events(capsys.readouterr().err)
    info_records = [record for record in records if record["severity"] == "INFO"]
    assert len(info_records) < 80
