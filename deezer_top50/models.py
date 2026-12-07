"""Types and shared constants."""

from dataclasses import dataclass
from datetime import datetime
from typing import NamedTuple, cast


class StreamRecord(NamedTuple):
    """One validated listen event."""

    track_id: int
    user_id: int
    country: str


class ManifestValidationError(ValueError):
    """Raised when a daily manifest does not match its documented schema."""


@dataclass(frozen=True)
class DailyManifest:
    """Typed completion record persisted as JSON in ``_SUCCESS``."""

    date: str
    n_shards: int
    valid_lines: int
    invalid_lines: int
    source_size: int
    source_mtime_ns: int

    @classmethod
    def from_json(cls, value: object) -> "DailyManifest":
        """Build and validate a manifest from a decoded JSON value."""
        if not isinstance(value, dict):
            raise ManifestValidationError("Manifest must be a JSON object")
        raw = cast(dict[str, object], value)
        expected_keys = {
            "date",
            "n_shards",
            "valid_lines",
            "invalid_lines",
            "source_size",
            "source_mtime_ns",
        }
        if set(raw) != expected_keys:
            raise ManifestValidationError("Manifest fields do not match the expected schema")

        date_text = raw["date"]
        if not isinstance(date_text, str):
            raise ManifestValidationError("Manifest date must be a string")
        try:
            parsed_date = datetime.strptime(date_text, "%Y%m%d")
        except ValueError as exc:
            raise ManifestValidationError("Manifest date must be a valid YYYYMMDD date") from exc
        if parsed_date.strftime("%Y%m%d") != date_text:
            raise ManifestValidationError("Manifest date must use strict YYYYMMDD format")

        integer_fields = {
            "n_shards": raw["n_shards"],
            "valid_lines": raw["valid_lines"],
            "invalid_lines": raw["invalid_lines"],
            "source_size": raw["source_size"],
            "source_mtime_ns": raw["source_mtime_ns"],
        }
        for name, integer_value in integer_fields.items():
            if not isinstance(integer_value, int) or isinstance(integer_value, bool):
                raise ManifestValidationError(f"Manifest field {name!r} must be an integer")
            if integer_value < 0:
                raise ManifestValidationError(f"Manifest field {name!r} must be non-negative")

        n_shards = cast(int, raw["n_shards"])
        if not 1 <= n_shards <= 1024:
            raise ManifestValidationError("Manifest n_shards must be between 1 and 1024")

        return cls(
            date=date_text,
            n_shards=n_shards,
            valid_lines=cast(int, raw["valid_lines"]),
            invalid_lines=cast(int, raw["invalid_lines"]),
            source_size=cast(int, raw["source_size"]),
            source_mtime_ns=cast(int, raw["source_mtime_ns"]),
        )

    def to_json(self) -> dict[str, object]:
        """Return the stable JSON-compatible representation."""
        return {
            "date": self.date,
            "n_shards": self.n_shards,
            "valid_lines": self.valid_lines,
            "invalid_lines": self.invalid_lines,
            "source_size": self.source_size,
            "source_mtime_ns": self.source_mtime_ns,
        }


# Requested ranking size.
TOP_N = 50

# Rolling window [J-6, J] = 7 days.
WINDOW_DAYS = 7
# Default number of user shards. It must remain consistent across days (recorded in `_SUCCESS`)
# so the rolling window can be merged. 256 shards plus one output file stays below a usual
# `ulimit -n` of 1024.
DEFAULT_SHARDS = 256
