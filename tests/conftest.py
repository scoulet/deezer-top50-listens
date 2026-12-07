"""Shared fixtures and small oracle helpers for integration tests."""

from collections import Counter
from datetime import date, timedelta
from pathlib import Path

Rows = list[tuple[int, int, str]]
Pair = tuple[int, int]


def write_daily_logs(input_dir: Path, rows_by_day: dict[date, Rows]) -> None:
    """Write deterministic listen logs from typed day/record fixtures."""
    input_dir.mkdir(parents=True, exist_ok=True)
    for day, rows in rows_by_day.items():
        lines = [f"{song_id}|{user_id}|{country}\n" for song_id, user_id, country in rows]
        (input_dir / f"listen-{day:%Y%m%d}.log").write_text(
            "".join(lines), encoding="utf-8"
        )


def naive_rankings(
    rows_by_day: dict[date, Rows], j: date, top_n: int
) -> tuple[dict[str, list[Pair]], dict[int, list[Pair]]]:
    """Compute expected country and user rankings using an intentionally naive Counter."""
    start = j - timedelta(days=6)
    country_counts: Counter[tuple[str, int]] = Counter()
    user_counts: Counter[tuple[int, int]] = Counter()
    for day, rows in rows_by_day.items():
        if not start <= day <= j:
            continue
        for song_id, user_id, country in rows:
            country_counts[(country, song_id)] += 1
            user_counts[(user_id, song_id)] += 1

    countries: dict[str, list[Pair]] = {}
    users: dict[int, list[Pair]] = {}
    for (country, song_id), total in country_counts.items():
        countries.setdefault(country, []).append((song_id, total))
    for (user_id, song_id), total in user_counts.items():
        users.setdefault(user_id, []).append((song_id, total))

    for ranking in (*countries.values(), *users.values()):
        ranking.sort(key=lambda item: (-item[1], item[0]))
        del ranking[top_n:]
    return countries, users


def parse_ranked_output(path: Path) -> dict[str, list[Pair]]:
    """Parse the documented key|song:count output format."""
    parsed: dict[str, list[Pair]] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, ranking = line.split("|", 1)
        pairs = [item.split(":", 1) for item in ranking.split(",")] if ranking else []
        parsed[key] = [(int(song_id), int(total)) for song_id, total in pairs]
    return parsed
