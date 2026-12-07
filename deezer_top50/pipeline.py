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
from deezer_top50.fsutil import pipeline_lock
from deezer_top50.layout import country_output, user_output
from deezer_top50.logutil import run_context, timed_operation
from deezer_top50.models import DEFAULT_SHARDS, TOP_N, WINDOW_DAYS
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
    window_days: int = WINDOW_DAYS
    strict: bool = False
    force: bool = False
    keep_all: bool = False
    skip_users: bool = False


def _chain_streams(streams: list[Iterator[RankedRow]]) -> Iterator[RankedRow]:
    for stream in streams:
        yield from stream


def run(day: Date, config: PipelineConfig) -> None:
    """Ingest available logs, rank the rolling window, and publish both outputs."""
    with (
        run_context(),
        timed_operation(LOGGER, "pipeline", window_date=day.strftime("%Y%m%d")),
        pipeline_lock(config.work_dir),
    ):
        _run(day, config)


def _run(day: Date, config: PipelineConfig) -> None:
    date_text = day.strftime("%Y%m%d")
    if config.top_n <= 0:
        raise ValueError(f"top_n must be positive, got {config.top_n}")
    if config.window_days <= 0:
        raise ValueError(f"window_days must be positive, got {config.window_days}")

    input_dir = Path(config.input_dir)
    for window_day in window_dates(day, config.window_days):
        log_path = input_dir / f"listen-{window_day:%Y%m%d}.log"
        if log_path.is_file():
            ingest_day(log_path, config.work_dir, window_day, config.shards, config.force)

    country_rows = top_n_per_key(
        country_stream(config.work_dir, day, config.strict, config.window_days),
        config.top_n,
    )
    write_country_output(country_output(config.output_dir, date_text), country_rows)

    if not config.skip_users:
        user_streams = user_shard_streams(
            config.work_dir, day, config.strict, config.window_days
        )
        ranked_users = top_n_per_key(_chain_streams(user_streams), config.top_n)
        write_user_output(user_output(config.output_dir, date_text), ranked_users)

    if not config.keep_all:
        removed = cleanup_old_days(config.work_dir, day, config.window_days)
        LOGGER.info(
            "Old daily aggregates removed",
            extra={"event": "retention", "removed_dirs": removed},
        )
