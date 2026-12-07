from datetime import date

import pytest

from deezer_top50.dates import parse_log_date, window_dates


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        ("listen-20240101.log", date(2024, 1, 1)),
        ("logs/listen-20240229.log", date(2024, 2, 29)),
    ],
)
def test_parse_log_date(filename: str, expected: date) -> None:
    assert parse_log_date(filename) == expected


@pytest.mark.parametrize(
    "filename",
    [
        "listen-20230229.log",
        "listen-20241301.log",
        "listen-2024011.log",
        "listen-20240101.txt",
        "prefix-listen-20240101.log",
        "listen-２０２４０１０１.log",
    ],
)
def test_parse_log_date_rejects_invalid_names_and_dates(filename: str) -> None:
    with pytest.raises(ValueError):
        parse_log_date(filename)


def test_window_dates_supports_a_custom_size() -> None:
    assert window_dates(date(2024, 1, 3), 3) == [
        date(2024, 1, 1),
        date(2024, 1, 2),
        date(2024, 1, 3),
    ]


def test_window_dates_rejects_non_positive_size() -> None:
    with pytest.raises(ValueError, match="must be positive"):
        window_dates(date(2024, 1, 3), 0)


def test_window_dates_crosses_month_and_year() -> None:
    assert window_dates(date(2024, 1, 3)) == [
        date(2023, 12, 28),
        date(2023, 12, 29),
        date(2023, 12, 30),
        date(2023, 12, 31),
        date(2024, 1, 1),
        date(2024, 1, 2),
        date(2024, 1, 3),
    ]


def test_window_dates_includes_february_29() -> None:
    assert window_dates(date(2024, 3, 1)) == [
        date(2024, 2, 24),
        date(2024, 2, 25),
        date(2024, 2, 26),
        date(2024, 2, 27),
        date(2024, 2, 28),
        date(2024, 2, 29),
        date(2024, 3, 1),
    ]
