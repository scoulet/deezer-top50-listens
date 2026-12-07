#!/usr/bin/env python3
"""Generate a reproducible daily listen log in a streaming manner."""

import argparse
import math
import random
from pathlib import Path

COUNTRIES = ("DE", "ES", "FR", "GB", "IT", "NL", "PT", "US")


def zipf_value(population: int, exponent: float, rng: random.Random) -> int:
    """Sample a truncated Zipf-like rank without allocating a rank table."""
    if population < 1:
        raise ValueError("population must be positive")
    if exponent <= 1.0:
        raise ValueError("exponent must be greater than 1")

    exponent_minus_one = exponent - 1.0
    rejection_base = 2.0**exponent_minus_one
    while True:
        uniform = 1.0 - rng.random()
        candidate = math.floor(uniform ** (-1.0 / exponent_minus_one))
        if candidate > population:
            continue
        threshold = (1.0 + 1.0 / candidate) ** exponent_minus_one
        acceptance = rng.random() * candidate * (threshold - 1.0) / (rejection_base - 1.0)
        if acceptance <= threshold / rejection_base:
            return candidate


def generate_log(
    output: Path,
    lines: int,
    users: int,
    songs: int,
    seed: int,
    corrupt_every: int,
    exponent: float,
) -> None:
    """Write deterministic valid records and optional malformed records."""
    if lines < 0:
        raise ValueError("lines must be non-negative")
    if users < 1 or songs < 1:
        raise ValueError("users and songs must be positive")
    if corrupt_every < 0:
        raise ValueError("corrupt_every must be non-negative")

    rng = random.Random(seed)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="") as destination:
        for line_number in range(1, lines + 1):
            if corrupt_every and line_number % corrupt_every == 0:
                destination.write("corrupted|line\n")
                continue
            user_id = zipf_value(users, exponent, rng)
            song_id = zipf_value(songs, exponent, rng)
            country = COUNTRIES[rng.randrange(len(COUNTRIES))]
            destination.write(f"{song_id}|{user_id}|{country}\n")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="output listen-YYYYMMDD.log path")
    parser.add_argument("--lines", type=int, default=30_000_000)
    parser.add_argument("--users", type=int, default=2_000_000)
    parser.add_argument("--songs", type=int, default=1_000_000)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--corrupt-every", type=int, default=0)
    parser.add_argument("--exponent", type=float, default=1.1)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    generate_log(
        output=args.output,
        lines=args.lines,
        users=args.users,
        songs=args.songs,
        seed=args.seed,
        corrupt_every=args.corrupt_every,
        exponent=args.exponent,
    )


if __name__ == "__main__":
    main()
