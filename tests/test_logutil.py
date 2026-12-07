import io
import json
import logging
from collections.abc import Iterator
from datetime import datetime

import pytest

from deezer_top50.logutil import (
    configure_logging,
    emit,
    flush_logging,
    log_context,
    reset_logging,
    run_context,
    stage_durations,
    timed_operation,
    timed_stage,
)


@pytest.fixture
def package_logger() -> Iterator[logging.Logger]:
    logger = logging.getLogger("deezer_top50")
    old_handlers = list(logger.handlers)
    old_level = logger.level
    old_propagate = logger.propagate
    yield logger
    for handler in list(logger.handlers):
        if handler not in old_handlers:
            logger.removeHandler(handler)
            handler.close()
    logger.handlers[:] = old_handlers
    logger.setLevel(old_level)
    logger.propagate = old_propagate


def test_json_logging_has_timestamp_run_id_and_duration(package_logger: logging.Logger) -> None:
    stream = io.StringIO()
    configure_logging(level="INFO", log_format="json", stream=stream)

    with run_context("run-json"), timed_operation(
        package_logger, "merge", window_date="20240107"
    ) as operation:
        operation.add(rows=12)

    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert [record["status"] for record in records] == ["started", "completed"]
    assert {record["run_id"] for record in records} == {"run-json"}
    assert records[1]["event"] == "merge"
    assert records[1]["rows"] == 12
    assert records[1]["duration_ms"] >= 0
    assert records[0]["timestamp"].endswith("Z")
    datetime.fromisoformat(records[0]["timestamp"].replace("Z", "+00:00"))


def test_timed_operation_emits_one_failure_with_traceback(package_logger: logging.Logger) -> None:
    stream = io.StringIO()
    configure_logging(level="INFO", log_format="json", stream=stream)

    with (
        run_context("run-failed"),
        pytest.raises(RuntimeError, match="broken output"),
        timed_operation(package_logger, "output", output_kind="country"),
    ):
        raise RuntimeError("broken output")

    records = [json.loads(line) for line in stream.getvalue().splitlines()]
    assert [record["status"] for record in records] == ["started", "failed"]
    assert records[1]["exception_type"] == "RuntimeError"
    assert "RuntimeError: broken output" in records[1]["exception"]
    assert records[1]["duration_ms"] >= 0


def test_run_context_preserves_explicit_identifier(package_logger: logging.Logger) -> None:
    stream = io.StringIO()
    configure_logging(level="INFO", log_format="text", stream=stream)

    with run_context("outer"), run_context():
        emit(package_logger, logging.INFO, "pipeline", "started", "started")

    output = stream.getvalue()
    assert "run_id=outer" in output
    assert "event=pipeline" in output
    assert "status=started" in output


def test_context_defaults_and_stage_durations_are_aggregated(
    package_logger: logging.Logger,
) -> None:
    stream = io.StringIO()
    configure_logging(level="INFO", log_format="json", stream=stream)

    with run_context("run-context"), log_context(window_date="20240107"):
        with timed_stage("ingestion"):
            pass
        assert set(stage_durations()) == {"ingestion"}
        with timed_operation(package_logger, "pipeline"):
            pass

    terminal = json.loads(stream.getvalue().splitlines()[-1])
    assert terminal["window_date"] == "20240107"
    assert terminal["stage_durations_ms"] == {"ingestion": 0}


class _FlushHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.flushed = 0
        self.closed = False

    def emit(self, record: logging.LogRecord) -> None:
        pass

    def flush(self) -> None:
        self.flushed += 1

    def close(self) -> None:
        self.closed = True
        super().close()


def test_external_handler_can_be_flushed_without_owning_it(
    package_logger: logging.Logger,
) -> None:
    handler = _FlushHandler()
    configure_logging(handler=handler)

    with run_context("external-handler"):
        emit(package_logger, logging.INFO, "pipeline", "started", "started")
    flush_logging()
    assert handler.flushed == 1

    reset_logging()
    assert handler.flushed == 2
    assert not handler.closed
