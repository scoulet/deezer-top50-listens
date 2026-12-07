"""Safe filesystem helpers for atomic files and staged directories."""

import fcntl
import os
import re
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO, Union

PathInput = Union[str, os.PathLike[str]]


class PipelineLockError(RuntimeError):
    """Raised when another process already owns the work directory."""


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


def _pid_is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def cleanup_stale_partials(parent_dir: PathInput) -> None:
    """Remove staging entries owned by processes that are no longer running."""
    parent = Path(parent_dir)
    if not parent.exists():
        return
    if not parent.is_dir():
        raise NotADirectoryError(str(parent))

    partial_pattern = re.compile(r".+\.partial-(\d+)\Z", re.ASCII)
    for entry in parent.iterdir():
        match = partial_pattern.fullmatch(entry.name)
        if match and not _pid_is_running(int(match.group(1))):
            _remove_partial(entry)


@contextmanager
def pipeline_lock(work_dir: PathInput) -> Iterator[None]:
    """Prevent concurrent pipeline processes from sharing a work directory."""
    lock_dir = Path(work_dir)
    lock_dir.mkdir(parents=True, exist_ok=True)
    lock_path = lock_dir / ".pipeline.lock"
    with lock_path.open("a+") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise PipelineLockError(f"Work directory is already in use: {lock_dir}") from error
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)
