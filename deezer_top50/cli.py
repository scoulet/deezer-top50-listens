"""Command-line interface for the Deezer Top-N pipeline."""

import argparse
import logging
from collections.abc import Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Optional

from deezer_top50.models import DEFAULT_SHARDS, TOP_N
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
    parser.add_argument("--strict", action="store_true")
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--keep-all", action="store_true")
    parser.add_argument("--skip-users", action="store_true")
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

    if not 1 <= args.shards <= 1024:
        parser.error("--shards must be between 1 and 1024")
    if args.top_n <= 0:
        parser.error("--top-n must be positive")

    config = PipelineConfig(
        input_dir=args.input_dir,
        work_dir=args.work_dir,
        output_dir=args.output_dir,
        shards=args.shards,
        top_n=args.top_n,
        strict=args.strict,
        force=args.force,
        keep_all=args.keep_all,
        skip_users=args.skip_users,
    )
    try:
        run(args.date, config)
    except (MissingDaysError, ShardMismatchError, OSError, ValueError) as exc:
        LOGGER.error("Pipeline failed: %s", exc)
        return 1
    return 0
