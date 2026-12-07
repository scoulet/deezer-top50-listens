"""Pure path builders for daily intermediates and final outputs."""

import os
from datetime import date
from pathlib import Path
from typing import Union

PathInput = Union[str, os.PathLike[str]]
DateInput = Union[date, str]


def _date_name(day: DateInput) -> str:
    if isinstance(day, date):
        return day.strftime("%Y%m%d")
    return day


def daily_dir(work_dir: PathInput, day: DateInput) -> Path:
    """Return the completed daily-intermediate directory."""
    return Path(work_dir) / "daily" / _date_name(day)


def country_file(work_dir: PathInput, day: DateInput) -> Path:
    """Return the country aggregate file for one day."""
    return daily_dir(work_dir, day) / "country.tsv"


def user_shard_file(work_dir: PathInput, day: DateInput, shard: int) -> Path:
    """Return the numbered user aggregate file for one day."""
    return daily_dir(work_dir, day) / f"users-shard-{shard:03d}.tsv"


def success_marker(work_dir: PathInput, day: DateInput) -> Path:
    """Return the completion marker for one daily aggregate."""
    return daily_dir(work_dir, day) / "_SUCCESS"


def country_output(output_dir: PathInput, day: DateInput) -> Path:
    """Return the country Top-50 output path."""
    return Path(output_dir) / f"country_top50_{_date_name(day)}.txt"


def user_output(output_dir: PathInput, day: DateInput) -> Path:
    """Return the user Top-50 output path."""
    return Path(output_dir) / f"user_top50_{_date_name(day)}.txt"


def country_output_file(output_dir: PathInput, day: DateInput) -> Path:
    """Return the country Top-50 output path."""
    return country_output(output_dir, day)


def user_output_file(output_dir: PathInput, day: DateInput) -> Path:
    """Return the user Top-50 output path."""
    return user_output(output_dir, day)
