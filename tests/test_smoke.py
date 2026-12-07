import deezer_top50
from deezer_top50.models import DEFAULT_SHARDS, TOP_N, WINDOW_DAYS


def test_package_importable() -> None:
    assert deezer_top50.__version__


def test_constants_match_the_statement() -> None:
    assert TOP_N == 50
    assert WINDOW_DAYS == 7
    assert 1 <= DEFAULT_SHARDS <= 1024
