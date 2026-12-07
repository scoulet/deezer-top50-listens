"""End-to-end orchestration for daily ingestion and window ranking."""

import logging
import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date as Date
from pathlib import Path
from typing import Union

from deezer_top50.daily import ingest_day
from deezer_top50.dates import window_dates
from deezer_top50.layout import country_output, success_marker, user_output
from deezer_top50.logutil import (
    emit,
    log_context,
    run_context,
    timed_operation,
    timed_rows,
    timed_stage,
)
from deezer_top50.models import DEFAULT_SHARDS, TOP_N
from deezer_top50.outputs import write_country_output, write_user_output
from deezer_top50.topn import RankedRow, top_n_per_key
from deezer_top50.window import cleanup_old_days, country_stream, user_shard_streams

PathInput = Union[str, os.PathLike[str]]
LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class PipelineConfig:
    """Typed configuration for one pipeline run."""

    input_dir: PathInput
    work_dir: PathInput
    output_dir: PathInput
    shards: int = DEFAULT_SHARDS
    top_n: int = TOP_N
    strict: bool = False
    force: bool = False
    keep_all: bool = False
    skip_users: bool = False


def _chain_streams(streams: list[Iterator[RankedRow]]) -> Iterator[RankedRow]:
    for stream in streams:
        yield from stream


def run(day: Date, config: PipelineConfig) -> None:
    """Ingest available logs, rank the rolling window, and publish both outputs."""
    with run_context():
        _run(day, config)


def _ranked_stream(stream: Iterator[RankedRow], output_kind: str) -> Iterator[RankedRow]:
    yield from timed_rows(LOGGER, "ranking", stream, output_kind=output_kind)


def _run(day: Date, config: PipelineConfig) -> None:
    date_text = day.strftime("%Y%m%d")
    with log_context(window_date=date_text), timed_operation(LOGGER, "pipeline"):
        if config.top_n <= 0:
            raise ValueError(f"top_n must be positive, got {config.top_n}")

        with timed_stage("ingestion"):
            input_dir = Path(config.input_dir)
            for window_day in window_dates(day):
                log_path = input_dir / f"listen-{window_day:%Y%m%d}.log"
                if log_path.is_file() and (
                    config.force or not success_marker(config.work_dir, window_day).is_file()
                ):
                    ingest_day(log_path, config.work_dir, window_day, config.shards, config.force)
                elif log_path.is_file():
                    emit(
                        LOGGER,
                        logging.INFO,
                        "ingestion",
                        "skipped",
                        "Existing daily aggregate reused",
                        day=window_day.strftime("%Y%m%d"),
                        duration_ms=0,
                    )

        with timed_stage("country"):
            country_path = country_output(config.output_dir, date_text)
            merged_countries = timed_rows(
                LOGGER,
                "merge",
                country_stream(config.work_dir, day, config.strict),
                output_kind="country",
            )
            country_rows = top_n_per_key(merged_countries, config.top_n)
            with timed_operation(LOGGER, "output", output_kind="country"):
                write_country_output(country_path, _ranked_stream(country_rows, "country"))

        with timed_stage("users"):
            if not config.skip_users:
                user_path = user_output(config.output_dir, date_text)
                merged_users = timed_rows(
                    LOGGER,
                    "merge",
                    _chain_streams(user_shard_streams(config.work_dir, day, config.strict)),
                    output_kind="user",
                )
                ranked_users = _ranked_stream(
                    top_n_per_key(merged_users, config.top_n), "user"
                )
                with timed_operation(LOGGER, "output", output_kind="user"):
                    write_user_output(user_path, ranked_users)

        with timed_stage("retention"):
            if not config.keep_all:
                with timed_operation(LOGGER, "retention") as operation:
                    operation.add(removed_dirs=cleanup_old_days(config.work_dir, day))
