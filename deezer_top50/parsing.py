"""Parsing and validation for raw listen records."""

from typing import Optional

from deezer_top50.models import StreamRecord


def validate_values(sng_str: str, usr_str: str, country: str) -> bool:
    """Return whether the three raw fields match the input contract."""
    if not (sng_str.isascii() and sng_str.isdigit()):
        return False
    if not (usr_str.isascii() and usr_str.isdigit()):
        return False

    # Strip zeroes instead of converting here, so the hot path calls int() only once per field.
    if not sng_str.lstrip("0") or not usr_str.lstrip("0"):
        return False

    return (
        len(country) == 2
        and country.isascii()
        and country.isalpha()
        and country.isupper()
    )


def parse_values(row: str) -> Optional[StreamRecord]:
    """Parse a delimited listen row, returning None for malformed data."""
    parts = row.rstrip("\r\n").split("|")
    if len(parts) != 3:
        return None

    sng_str, usr_str, country = parts
    if not validate_values(sng_str, usr_str, country):
        return None

    try:
        track_id = int(sng_str)
        user_id = int(usr_str)
    except ValueError:
        return None

    return StreamRecord(track_id=track_id, user_id=user_id, country=country)
