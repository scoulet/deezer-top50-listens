import io
import json
import logging
from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pytest
from conftest import write_daily_logs

from deezer_top50.cli import main
from deezer_top50.logutil import configure_logging, run_context, timed_operation

LOGGER = logging.getLogger("deezer_top50.test")


@pytest.fixture
def package_logger() -> Iterator[logging.Logger]:
    logger = logging.getLogger("deezer_top50")
    old_handlers, old_level = list(logger.handlers), logger.level
    yield logger
    logger.handlers[:] = old_handlers
    logger.setLevel(old_level)


def _records(stream: io.StringIO) -> list[dict[str, object]]:
    return [json.loads(line) for line in stream.getvalue().splitlines()]


def test_json_records_carry_run_id_and_fields(package_logger: logging.Logger) -> None:
    stream = io.StringIO()
    configure_logging(log_format="json", stream=stream)

    with run_context("run-1"):
        LOGGER.info("hello", extra={"event": "demo", "rows": 3})

    (record,) = _records(stream)
    assert record["run_id"] == "run-1"
    assert record["event"] == "demo"
    assert record["rows"] == 3
    assert record["severity"] == "INFO"


def test_configure_logging_replaces_the_handler(package_logger: logging.Logger) -> None:
    first, second = io.StringIO(), io.StringIO()
    configure_logging(stream=first)
    configure_logging(stream=second)

    LOGGER.info("once")

    assert first.getvalue() == ""
    assert second.getvalue().count("once") == 1


def test_nested_run_context_reuses_the_outer_id() -> None:
    with run_context("outer") as outer, run_context() as inner:
        assert inner == outer == "outer"


def test_timed_operation_logs_started_then_completed(package_logger: logging.Logger) -> None:
    stream = io.StringIO()
    configure_logging(log_format="json", stream=stream)

    with timed_operation(LOGGER, "work", day="20240101") as fields:
        fields["rows"] = 5

    started, completed = _records(stream)
    assert (started["status"], completed["status"]) == ("started", "completed")
    assert completed["day"] == "20240101"
    assert completed["rows"] == 5
    assert isinstance(completed["duration_ms"], int)


def test_timed_operation_logs_failure_without_traceback(package_logger: logging.Logger) -> None:
    stream = io.StringIO()
    configure_logging(log_format="json", stream=stream)

    with pytest.raises(RuntimeError), timed_operation(LOGGER, "work"):
        raise RuntimeError("boom")

    failed = _records(stream)[-1]
    assert failed["status"] == "failed"
    assert failed["exception_type"] == "RuntimeError"
    assert "exception" not in failed


def test_cli_emits_one_json_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], package_logger: logging.Logger
) -> None:
    write_daily_logs(tmp_path / "input", {date(2024, 1, 7): [(10, 1, "FR"), (20, 1, "FR")]})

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
            "--log-format",
            "json",
            "--run-id",
            "cli-run",
        ]
    )

    assert result == 0
    records = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert {record["run_id"] for record in records} == {"cli-run"}
    ingestion = next(
        r for r in records if r["event"] == "ingestion" and r["status"] == "completed"
    )
    assert ingestion["valid_lines"] == 2
    pipeline_done = [r for r in records if r["event"] == "pipeline" and r["status"] == "completed"]
    assert len(pipeline_done) == 1
