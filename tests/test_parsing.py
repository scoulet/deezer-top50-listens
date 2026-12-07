from pathlib import Path

import pytest

from deezer_top50.models import StreamRecord
from deezer_top50.parsing import parse_values, validate_values


@pytest.mark.parametrize(
    "row",
    [
        "1|2|FR|extra",
        "1|2",
        "",
        "0|2|FR",
        "1|000|FR",
        "-1|2|FR",
        "12a|2|FR",
        "١٢|2|FR",
        "1|2|fr",
        "1|2|FRA",
        "1|2|",
    ],
)
def test_parse_values_rejects_invalid_rows(row: str) -> None:
    assert parse_values(row) is None


def test_parse_values_accepts_valid_record_and_crlf() -> None:
    assert parse_values("0012|34|FR\r\n") == StreamRecord(12, 34, "FR")


@pytest.mark.parametrize(
    ("sng_str", "usr_str", "country"),
    [
        ("12", "34", "FR"),
        ("0", "34", "FR"),
        ("12", "0", "FR"),
        ("12a", "34", "FR"),
        ("١٢", "34", "FR"),
        ("12", "34", "fr"),
        ("12", "34", "FRA"),
    ],
)
def test_validate_values(sng_str: str, usr_str: str, country: str) -> None:
    assert validate_values(sng_str, usr_str, country) is (
        sng_str == "12" and usr_str == "34" and country == "FR"
    )


def test_real_sample_has_expected_invalid_line_count() -> None:
    data_dir = Path(__file__).resolve().parents[1] / "data"
    sample_files = sorted(
        path for path in data_dir.iterdir() if path.is_file() and not path.name.startswith(".")
    )
    if not sample_files:
        pytest.skip("No real sample file is present in data/")

    total_lines = 0
    invalid_lines = 0
    with sample_files[0].open("r", encoding="utf-8", errors="replace") as sample:
        for row in sample:
            total_lines += 1
            if parse_values(row) is None:
                invalid_lines += 1

    assert total_lines == 1_999_998
    assert invalid_lines == 42
