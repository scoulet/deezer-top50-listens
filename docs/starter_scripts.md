# Scripts de départ (référence)

Base de travail d'origine, à intégrer et refactorer (voir [PLAN.md](PLAN.md)). Points à corriger :
dataclass frozen trop lent en hot path, `parse_date_path` trop permissif, `compute_top_country_daily`
non trié et sans top, `spill_records_n_files` sans nettoyage ni atomicité.

```python
from collections import defaultdict
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
import os
from typing import Optional


@dataclass(frozen=True)
class StreamRecord:
    track_id: int
    user_id: int
    country: str


def validate_values(sng_str: str, usr_str: str, country: str) -> bool:
    if not (sng_str.isascii() and sng_str.isdigit()):
        return False
    if not (usr_str.isascii() and usr_str.isdigit()):
        return False
    if int(sng_str) <= 0 or int(usr_str) <= 0:
        return False
    return (
        len(country) == 2
        and country.isascii()
        and country.isalpha()
        and country.isupper()
    )


def parse_values(row: str) -> Optional[StreamRecord]:
    parts = row.rstrip("\r\n").split("|")
    if len(parts) != 3:
        return None
    sng_str, usr_str, country = parts
    if not validate_values(sng_str, usr_str, country):
        return None
    return StreamRecord(
        track_id=int(sng_str),
        user_id=int(usr_str),
        country=country,
    )


def parse_date_path(path: str) -> str:
    stem = path.split("/")[-1].split(".")[0]
    digits = "".join(ch for ch in stem if ch.isdigit())
    if len(digits) < 8:
        raise ValueError(f"Impossible d'extraire une date YYYYMMDD depuis : {path}")
    return digits[:8]


def parse_date(path: str) -> datetime:
    return datetime.strptime(parse_date_path(path), "%Y%m%d")


def compute_top_country_daily(sample_path: str, top_country_daily_path: str) -> None:
    country_counts: dict[str, dict[int, int]] = defaultdict(dict)

    with open(sample_path, "r", encoding="utf-8", errors="replace") as f:
        for row in f:
            if not row.strip():
                continue
            record = parse_values(row)
            if record is None:
                continue
            per_country = country_counts[record.country]
            per_country[record.track_id] = per_country.get(record.track_id, 0) + 1

    with open(top_country_daily_path, "w", encoding="utf-8") as out:
        for country in sorted(country_counts.keys()):
            songs = country_counts[country]
            country_stats = ",".join(
                f"{song_id}:{count}" for song_id, count in songs.items()
            )
            out.write(f"{country}|{country_stats}\n")


def spill_records_n_files(
    sample_path: str,
    tmp_dir: str,
    date_str: str,
    n: int = 100,
) -> list[str]:
    if n <= 0:
        raise ValueError("n doit être strictement positif")

    os.makedirs(tmp_dir, exist_ok=True)
    bucket_paths = [
        os.path.join(tmp_dir, f"counters-users-{date_str}-{i}.tmp")
        for i in range(n)
    ]

    with ExitStack() as stack:
        handles = [
            stack.enter_context(open(path, "w", encoding="utf-8"))
            for path in bucket_paths
        ]
        with open(sample_path, "r", encoding="utf-8", errors="replace") as f:
            for row in f:
                if not row.strip():
                    continue
                record = parse_values(row)
                if record is None:
                    continue
                bucket_idx = record.user_id % n
                handles[bucket_idx].write(f"{record.user_id}|{record.track_id}\n")

    return bucket_paths
```
