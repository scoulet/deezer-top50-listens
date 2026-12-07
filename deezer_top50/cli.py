"""Command-line interface for the Deezer Top-N pipeline."""

import argparse
import logging
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Optional

from deezer_top50.fsutil import PipelineLockError
from deezer_top50.logutil import configure_logging, run_context
from deezer_top50.models import DEFAULT_SHARDS, MAX_SHARDS, MIN_SHARDS, TOP_N, WINDOW_DAYS
from deezer_top50.pipeline import PipelineConfig, run
from deezer_top50.window import MissingDaysError, ShardMismatchError

LOGGER = logging.getLogger(__name__)


def _parse_date(value: str) -> date:
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except ValueError as exc:
        raise argparse.ArgumentTypeError("--date must be a valid YYYYMMDD date") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Compute rolling seven-day Deezer Top-N rankings.")
    parser.add_argument("--date", required=True, type=_parse_date)
    parser.add_argument("--input-dir", type=Path, default=Path("data"))
    parser.add_argument("--work-dir", type=Path, default=Path("work"))
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--shards", type=int, default=DEFAULT_SHARDS)
    parser.add_argument("--top-n", type=int, default=TOP_N)
    parser.add_argument("--window-days", type=int, default=WINDOW_DAYS)
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--keep-all", action="store_true")
    parser.add_argument("--skip-users", action="store_true")
    parser.add_argument("--log-format", choices=("text", "json"), default="text")
    parser.add_argument(
        "--log-level", choices=("DEBUG", "INFO", "WARNING", "ERROR"), default="INFO"
    )
    parser.add_argument("--run-id")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    configure_logging(level=args.log_level, log_format=args.log_format)

    if not MIN_SHARDS <= args.shards <= MAX_SHARDS:
        parser.error(f"--shards must be between {MIN_SHARDS} and {MAX_SHARDS}")
    if args.top_n <= 0:
        parser.error("--top-n must be positive")
    if args.window_days <= 0:
        parser.error("--window-days must be positive")

    config = PipelineConfig(
        input_dir=args.input_dir,
        work_dir=args.work_dir,
        output_dir=args.output_dir,
        shards=args.shards,
        top_n=args.top_n,
        window_days=args.window_days,
        strict=args.strict,
        force=args.force,
        keep_all=args.keep_all,
        skip_users=args.skip_users,
    )
    try:
        with run_context(args.run_id):
            run(args.date, config)
    except (MissingDaysError, PipelineLockError, ShardMismatchError, OSError, ValueError):
        # Single place where the traceback is logged; inner boundaries only log failed events.
        LOGGER.error("Pipeline aborted", exc_info=True)
        return 1
    return 0
