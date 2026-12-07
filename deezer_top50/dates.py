"""Strict parsing and rolling-window helpers for log dates."""

import re
from datetime import date, timedelta
from pathlib import Path
from typing import Union

_LOG_FILENAME = re.compile(r"listen-(\d{8})\.log", re.ASCII)


def parse_log_date(path: Union[str, Path]) -> date:
    """Extract and validate the calendar date from a strict log filename."""
    filename = Path(path).name
    match = _LOG_FILENAME.fullmatch(filename)
    if match is None:
        raise ValueError(f"Expected a log filename matching listen-YYYYMMDD.log: {path!r}")

    value = match.group(1)
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:8]))
    except ValueError as exc:
        raise ValueError(f"Invalid calendar date in log filename: {filename!r}") from exc


def window_dates(j: date) -> list[date]:
    """Return the seven dates in the inclusive window [J-6, J], in ascending order."""
    return [j - timedelta(days=offset) for offset in range(6, -1, -1)]
