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
_LOG_CONTEXT: ContextVar[Optional[dict[str, object]]] = ContextVar(
    "log_context", default=None
)
_STAGE_DURATIONS: ContextVar[Optional[dict[str, int]]] = ContextVar(
    "stage_durations", default=None
)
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


class ContextFilter(logging.Filter):
    """Attach correlation and bounded run defaults to records."""

    def filter(self, record: logging.LogRecord) -> bool:
        run_id = _RUN_ID.get()
        if run_id is not None:
            record.run_id = run_id
        for key, value in (_LOG_CONTEXT.get() or {}).items():
            if not hasattr(record, key):
                setattr(record, key, value)
        return True


def configure_logging(
    level: LogLevel = "INFO",
    log_format: LogFormat = "text",
    stream: Optional[TextIO] = None,
    handler: Optional[logging.Handler] = None,
) -> None:
    """Configure stdlib logging, optionally with an externally owned handler."""
    package_logger = logging.getLogger("deezer_top50")
    selected_handler = handler or logging.StreamHandler(stream or sys.stderr)
    if handler is None:
        selected_handler.setFormatter(JsonFormatter() if log_format == "json" else TextFormatter())
    selected_handler.addFilter(ContextFilter())
    selected_handler._deezer_handler = True  # type: ignore[attr-defined]
    selected_handler._deezer_owned = handler is None  # type: ignore[attr-defined]

    for previous in list(package_logger.handlers):
        if getattr(previous, "_deezer_handler", False):
            previous.flush()
            package_logger.removeHandler(previous)
            if getattr(previous, "_deezer_owned", False):
                previous.close()
    package_logger.addHandler(selected_handler)
    package_logger.setLevel(level)
    package_logger.propagate = False


def flush_logging() -> None:
    """Flush configured handlers before checkpointing or process handoff."""
    for handler in logging.getLogger("deezer_top50").handlers:
        handler.flush()


def reset_logging() -> None:
    """Flush and detach handlers installed by :func:`configure_logging`."""
    package_logger = logging.getLogger("deezer_top50")
    for handler in list(package_logger.handlers):
        if getattr(handler, "_deezer_handler", False):
            handler.flush()
            package_logger.removeHandler(handler)
            if getattr(handler, "_deezer_owned", False):
                handler.close()
    package_logger.propagate = True


@contextmanager
def run_context(run_id: Optional[str] = None) -> Iterator[str]:
    """Establish one run identifier and duration accumulator."""
    current = _RUN_ID.get()
    if run_id is None and current is not None:
        yield current
        return
    identifier = run_id or uuid4().hex
    run_token = _RUN_ID.set(identifier)
    duration_token = _STAGE_DURATIONS.set({})
    try:
        yield identifier
    finally:
        _STAGE_DURATIONS.reset(duration_token)
        _RUN_ID.reset(run_token)


@contextmanager
def log_context(**fields: object) -> Iterator[None]:
    """Add bounded defaults to all records emitted in this logical scope."""
    token = _LOG_CONTEXT.set({**(_LOG_CONTEXT.get() or {}), **fields})
    try:
        yield
    finally:
        _LOG_CONTEXT.reset(token)


@contextmanager
def timed_stage(name: str) -> Iterator[None]:
    """Record one aggregate phase without emitting a standalone log event."""
    started = monotonic()
    try:
        yield
    finally:
        durations = dict(_STAGE_DURATIONS.get() or {})
        durations[name] = max(0, int(round((monotonic() - started) * 1000)))
        _STAGE_DURATIONS.set(durations)


def stage_durations() -> dict[str, int]:
    """Return a snapshot of aggregate phase durations for the current run."""
    return dict(_STAGE_DURATIONS.get() or {})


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
        if self._event == "pipeline":
            fields.setdefault("stage_durations_ms", stage_durations())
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
