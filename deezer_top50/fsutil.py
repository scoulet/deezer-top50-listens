"""Safe filesystem helpers for atomic files and staged directories."""

import os
import re
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Union

PathInput = Union[str, os.PathLike[str]]


def _remove_partial(path: Path) -> None:
    if path.is_dir() and not path.is_symlink():
        shutil.rmtree(path)
    else:
        path.unlink(missing_ok=True)


@contextmanager
def atomic_write(path: PathInput) -> Iterator[IO[str]]:
    """Yield a text file that atomically replaces *path* on successful exit."""
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=str(destination.parent)
    )
    temporary = Path(temporary_name)

    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="") as handle:
            yield handle
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, destination)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


@contextmanager
def staging_dir(final_dir: PathInput) -> Iterator[Path]:
    """Yield a sibling staging directory and publish it after successful exit."""
    destination = Path(final_dir)
    destination.parent.mkdir(parents=True, exist_ok=True)
    staging = destination.parent / f"{destination.name}.partial-{os.getpid()}"
    staging.mkdir()

    try:
        yield staging
        # A sibling keeps the rename on one filesystem, so publication is atomic.
        os.replace(staging, destination)
    except BaseException:
        _remove_partial(staging)
        raise


def cleanup_stale_partials(parent_dir: PathInput) -> None:
    """Remove staging entries whose names end in ``.partial-<pid>``."""
    parent = Path(parent_dir)
    if not parent.exists():
        return
    if not parent.is_dir():
        raise NotADirectoryError(str(parent))

    partial_pattern = re.compile(r".+\.partial-\d+\Z", re.ASCII)
    for entry in parent.iterdir():
        if partial_pattern.fullmatch(entry.name):
            _remove_partial(entry)
