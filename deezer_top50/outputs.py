"""Deterministic writers for ranked country and user outputs."""

from collections.abc import Iterable
from os import PathLike
from typing import Union

from deezer_top50.fsutil import atomic_write
from deezer_top50.topn import RankedRow

PathInput = Union[str, PathLike[str]]


def _format_ranked_line(key: Union[int, str], songs: list[tuple[int, int]]) -> str:
    ranking = ",".join(f"{song_id}:{count}" for song_id, count in songs)
    return f"{key}|{ranking}\n"


def _write_ranked(path: PathInput, rows: Iterable[RankedRow]) -> None:
    from itertools import groupby

    with atomic_write(path) as output:
        for key, group in groupby(rows, key=lambda row: row[0]):
            songs = [(song_id, count) for _key, song_id, count in group]
            output.write(_format_ranked_line(key, songs))


def write_country_output(path: PathInput, rows: Iterable[RankedRow]) -> None:
    """Atomically write ranked country rows using the final output format."""
    _write_ranked(path, rows)


def write_user_output(path: PathInput, rows: Iterable[RankedRow]) -> None:
    """Atomically write ranked user rows using the final output format."""
    _write_ranked(path, rows)
