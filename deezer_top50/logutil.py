"""Minimal logging setup: text or JSON lines, a run identifier, and timed operations."""

import json
import logging
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from time import monotonic
from typing import Any, Optional, TextIO
from uuid import uuid4

_RUN_ID: ContextVar[Optional[str]] = ContextVar("run_id", default=None)
# Anything on a record that stdlib logging did not create is a structured field.
_STANDARD_FIELDS = frozenset(logging.makeLogRecord({}).__dict__) | {"message", "asctime"}


def _timestamp(record: logging.LogRecord) -> str:
    instant = datetime.fromtimestamp(record.created, tz=timezone.utc)
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _fields(record: logging.LogRecord) -> dict[str, Any]:
    fields = {
        key: value
        for key, value in record.__dict__.items()
        if key not in _STANDARD_FIELDS and value is not None
    }
    run_id = _RUN_ID.get()
    if run_id is not None:
        fields["run_id"] = run_id
    return fields


class JsonFormatter(logging.Formatter):
    """One JSON object per line, ready for any log collector."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": _timestamp(record),
            "severity": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **_fields(record),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, sort_keys=True, separators=(",", ":"))


class TextFormatter(logging.Formatter):
    """Human-readable line with the structured fields appended as key=value."""

    def format(self, record: logging.LogRecord) -> str:
        context = " ".join(f"{key}={value}" for key, value in sorted(_fields(record).items()))
        line = f"{_timestamp(record)} {record.levelname} {record.name}: {record.getMessage()}"
        if context:
            line += f" {context}"
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


def configure_logging(
    level: str = "INFO", log_format: str = "text", stream: Optional[TextIO] = None
) -> None:
    """Replace the package handler so repeated calls never duplicate output."""
    handler = logging.StreamHandler(stream or sys.stderr)
    handler.setFormatter(JsonFormatter() if log_format == "json" else TextFormatter())
    package_logger = logging.getLogger("deezer_top50")
    package_logger.handlers[:] = [handler]
    package_logger.setLevel(level)


@contextmanager
def run_context(run_id: Optional[str] = None) -> Iterator[str]:
    """Tag every record of one run with a correlation id; nested calls reuse it."""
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


@contextmanager
def timed_operation(
    logger: logging.Logger, event: str, **fields: object
) -> Iterator[dict[str, object]]:
    """Log started, then completed or failed with a duration.

    The yielded dict lets the caller add result fields (counts, throughput) that
    are only known at the end. Failures are logged without a traceback: the
    exception propagates, and the CLI logs it once at the outermost level.
    """
    started = monotonic()
    logger.info(f"{event} started", extra={"event": event, "status": "started", **fields})
    try:
        yield fields
    except BaseException as exc:
        logger.error(
            f"{event} failed",
            extra={
                **fields,
                "event": event,
                "status": "failed",
                "exception_type": type(exc).__name__,
                "duration_ms": int((monotonic() - started) * 1000),
            },
        )
        raise
    logger.info(
        f"{event} completed",
        extra={
            **fields,
            "event": event,
            "status": "completed",
            "duration_ms": int((monotonic() - started) * 1000),
        },
    )
