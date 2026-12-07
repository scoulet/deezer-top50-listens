"""Streaming Top-N selection for sorted aggregate rows."""

import heapq
from collections.abc import Iterable, Iterator
from itertools import groupby
from typing import Union

AggregateKey = Union[int, str]
AggregateRow = tuple[AggregateKey, int, int]
RankedRow = tuple[AggregateKey, int, int]


def top_n_per_key(rows: Iterable[AggregateRow], n: int) -> Iterator[RankedRow]:
    """Yield each key's Top-N songs from a stream sorted by aggregate key."""
    if n <= 0:
        raise ValueError(f"n must be positive, got {n}")

    def rank_key(item: RankedRow) -> tuple[int, int]:
        return -item[2], item[1]

    def ranked(group: Iterable[AggregateRow]) -> list[RankedRow]:
        return heapq.nsmallest(n, group, key=rank_key)

    for _key, group in groupby(rows, key=lambda row: row[0]):
        yield from ranked(group)
