"""Minimal structured logging, correlation, and operation timing."""

import json
import logging
import sys
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from time import monotonic
from types import TracebackType
from typing import Any, Literal, Optional, TextIO
from uuid import uuid4

LogFormat = Literal["text", "json"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR"]
Status = Literal["started", "completed", "failed", "skipped"]
_RUN_ID: ContextVar[Optional[str]] = ContextVar("run_id", default=None)
_RECORD_FIELDS = {
    "event",
    "status",
    "run_id",
    "day",
    "window_date",
    "shard_count",
    "valid_lines",
    "invalid_lines",
    "duration_ms",
    "throughput_rows_s",
    "output_kind",
    "rows",
    "removed_dirs",
    "stage_durations_ms",
    "exception_type",
}
_STANDARD_RECORD_FIELDS = frozenset(logging.makeLogRecord({}).__dict__)


def _utc_timestamp(record: logging.LogRecord) -> str:
    instant = datetime.fromtimestamp(record.created, tz=timezone.utc)
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _structured_fields(record: logging.LogRecord) -> dict[str, Any]:
    return {
        key: value
        for key, value in record.__dict__.items()
        if key in _RECORD_FIELDS or key not in _STANDARD_RECORD_FIELDS
        if key != "message" and key != "asctime" and value is not None
    }


class JsonFormatter(logging.Formatter):
    """Format one stable JSON object per emitted record."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": _utc_timestamp(record),
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **_structured_fields(record),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


class TextFormatter(logging.Formatter):
    """Keep local output readable while exposing event context."""

    def format(self, record: logging.LogRecord) -> str:
        fields = _structured_fields(record)
        context = " ".join(f"{key}={value}" for key, value in sorted(fields.items()))
        suffix = f" {context}" if context else ""
        result = f"{_utc_timestamp(record)} {record.levelname} {record.name}: "
        result += f"{record.getMessage()}{suffix}"
        if record.exc_info:
            result += "\n" + self.formatException(record.exc_info)
        return result


class RunIdFilter(logging.Filter):
    """Attach the current correlation identifier to records."""

    def filter(self, record: logging.LogRecord) -> bool:
        run_id = _RUN_ID.get()
        if run_id is not None:
            record.run_id = run_id
        return True


def configure_logging(
    level: LogLevel = "INFO", log_format: LogFormat = "text", stream: Optional[TextIO] = None
) -> None:
    """Configure package logging once for a CLI invocation or test."""
    package_logger = logging.getLogger("deezer_top50")
    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler.setFormatter(JsonFormatter() if log_format == "json" else TextFormatter())
    handler.addFilter(RunIdFilter())
    handler._deezer_handler = True  # type: ignore[attr-defined]

    for previous in list(package_logger.handlers):
        if getattr(previous, "_deezer_handler", False):
            package_logger.removeHandler(previous)
            previous.close()
    package_logger.handlers.append(handler)
    package_logger.setLevel(level)
    package_logger.propagate = False


def reset_logging() -> None:
    """Remove handlers installed by :func:`configure_logging`."""
    package_logger = logging.getLogger("deezer_top50")
    for handler in list(package_logger.handlers):
        if getattr(handler, "_deezer_handler", False):
            package_logger.removeHandler(handler)
            handler.close()
    package_logger.propagate = True


@contextmanager
def run_context(run_id: Optional[str] = None) -> Iterator[str]:
    """Establish one run identifier and preserve it through nested calls."""
    current = _RUN_ID.get()
    if run_id is None and current is not None:
        yield current
        return
    identifier = run_id or uuid4().hex
    token = _RUN_ID.set(identifier)
    try:
        yield identifier
    finally:
        _RUN_ID.reset(token)


def emit(
    logger: logging.Logger,
    level: int,
    event: str,
    status: Status,
    message: str,
    **fields: object,
) -> None:
    """Emit one semantic event without exposing logging internals to callers."""
    logger.log(level, message, extra={"event": event, "status": status, **fields})


class TimedOperation:
    """Mutable completion fields and elapsed time for one timed boundary."""

    def __init__(self, logger: logging.Logger, event: str, fields: dict[str, object]) -> None:
        self._logger = logger
        self._event = event
        self._fields = fields
        self._started = monotonic()
        self._status: Status = "completed"

    def add(self, **fields: object) -> None:
        self._fields.update(fields)

    def skip(self, **fields: object) -> None:
        self._status = "skipped"
        self.add(**fields)

    @property
    def duration_ms(self) -> int:
        return max(0, int(round((monotonic() - self._started) * 1000)))

    def __enter__(self) -> "TimedOperation":
        emit(
            self._logger,
            logging.INFO,
            self._event,
            "started",
            f"{self._event} started",
            **self._fields,
        )
        return self

    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> Optional[bool]:
        fields = {**self._fields, "duration_ms": self.duration_ms}
        if exc_type is None:
            emit(
                self._logger,
                logging.INFO,
                self._event,
                self._status,
                f"{self._event} {self._status}",
                **fields,
            )
            return None
        self._logger.error(
            f"{self._event} failed",
            exc_info=True,
            extra={
                "event": self._event,
                "status": "failed",
                "exception_type": exc_type.__name__,
                **fields,
            },
        )
        return None


def timed_operation(
    logger: logging.Logger, event: str, **fields: object
) -> AbstractContextManager[TimedOperation]:
    """Return a context manager emitting started and one terminal event."""
    return TimedOperation(logger, event, fields)


def timed_rows(
    logger: logging.Logger, event: str, rows: Iterator[Any], **fields: object
) -> Iterator[Any]:
    """Time a lazy stream from first iteration through exhaustion or failure."""
    with timed_operation(logger, event, **fields):
        yield from rows
