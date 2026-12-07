"""Types and shared constants."""

from typing import NamedTuple


class StreamRecord(NamedTuple):
    """One validated listen event."""

    track_id: int
    user_id: int
    country: str

# Requested ranking size.
TOP_N = 50

# Rolling window [J-6, J] = 7 days.
WINDOW_DAYS = 7
# Default number of user shards. It must remain consistent across days (recorded in `_SUCCESS`)
# so the rolling window can be merged. 256 shards plus one output file stays below a usual
# `ulimit -n` of 1024.
DEFAULT_SHARDS = 256
