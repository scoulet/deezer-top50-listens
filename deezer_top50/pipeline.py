"""End-to-end orchestration for daily ingestion and window ranking."""

import os
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date as Date
from pathlib import Path
from typing import Union

from deezer_top50.daily import ingest_day
from deezer_top50.dates import window_dates
from deezer_top50.layout import country_output, success_marker, user_output
from deezer_top50.models import DEFAULT_SHARDS, TOP_N
from deezer_top50.outputs import write_country_output, write_user_output
from deezer_top50.topn import RankedRow, top_n_per_key
from deezer_top50.window import cleanup_old_days, country_stream, user_shard_streams

PathInput = Union[str, os.PathLike[str]]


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
    if config.top_n <= 0:
        raise ValueError(f"top_n must be positive, got {config.top_n}")

    input_dir = Path(config.input_dir)
    date_text = day.strftime("%Y%m%d")
    for window_day in window_dates(day):
        log_path = input_dir / f"listen-{window_day:%Y%m%d}.log"
        if log_path.is_file() and (
            config.force or not success_marker(config.work_dir, window_day).is_file()
        ):
            ingest_day(log_path, config.work_dir, window_day, config.shards, config.force)

    country_path = country_output(config.output_dir, date_text)
    country_rows = top_n_per_key(country_stream(config.work_dir, day, config.strict), config.top_n)
    write_country_output(country_path, country_rows)

    if not config.skip_users:
        user_path = user_output(config.output_dir, date_text)
        ranked_streams = [
            top_n_per_key(stream, config.top_n)
            for stream in user_shard_streams(config.work_dir, day, config.strict)
        ]
        write_user_output(user_path, _chain_streams(ranked_streams))

    if not config.keep_all:
        cleanup_old_days(config.work_dir, day)
