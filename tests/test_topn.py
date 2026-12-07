import pytest

from deezer_top50.topn import top_n_per_key


def _rows_for_counts(counts: list[int]) -> list[tuple[str, int, int]]:
    return [("FR", song_id, value) for song_id, value in enumerate(counts, 1)]


def test_top_n_per_key_keeps_less_than_limit() -> None:
    rows = _rows_for_counts([3, 2, 1])

    assert list(top_n_per_key(rows, 50)) == [("FR", 1, 3), ("FR", 2, 2), ("FR", 3, 1)]


def test_top_n_per_key_keeps_exactly_limit() -> None:
    rows = _rows_for_counts(list(range(50, 0, -1)))

    assert list(top_n_per_key(rows, 50)) == rows


def test_top_n_per_key_applies_boundary_at_51() -> None:
    rows = _rows_for_counts(list(range(50, -1, -1)))

    ranked = list(top_n_per_key(rows, 50))

    assert len(ranked) == 50
    assert ranked[-1] == ("FR", 50, 1)
    assert ("FR", 51, 0) not in ranked


def test_top_n_per_key_breaks_equal_count_ties_by_song_id() -> None:
    rows = [("FR", 9, 4), ("FR", 2, 4), ("FR", 7, 5), ("US", 3, 2)]

    assert list(top_n_per_key(rows, 2)) == [("FR", 7, 5), ("FR", 2, 4), ("US", 3, 2)]


def test_top_n_is_configurable() -> None:
    rows = _rows_for_counts([5, 4, 3, 2, 1])

    assert list(top_n_per_key(rows, 2)) == [("FR", 1, 5), ("FR", 2, 4)]


@pytest.mark.parametrize("n", [0, -1])
def test_top_n_per_key_rejects_non_positive_limit(n: int) -> None:
    with pytest.raises(ValueError, match="positive"):
        list(top_n_per_key([], n))


def test_top_n_per_key_processes_all_rows_without_storing_them_in_a_list() -> None:
    consumed = 0

    def stream():
        nonlocal consumed
        for song_id in range(1, 101):
            consumed += 1
            yield "FR", song_id, 100 - song_id

    ranked = list(top_n_per_key(stream(), 3))

    assert consumed == 100
    assert ranked == [("FR", 1, 99), ("FR", 2, 98), ("FR", 3, 97)]
