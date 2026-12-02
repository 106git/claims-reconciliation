"""Advisory local writer coordination shared by CLI, HTTP and publication tools.

Locks use a stable sidecar inode and are released by the OS on process exit.
Do not delete a lock file to clear contention. This is not a distributed lease,
and arbitrary SQLite clients that bypass these entry points do not cooperate.
"""
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import wraps
import errno
import inspect
import os
from pathlib import Path
import sqlite3
import threading
import sys
from typing import BinaryIO, ParamSpec, TypeVar


class WriterBusy(RuntimeError):
    """Another cooperating writer owns the resource; retry after completion."""


@dataclass
class _State:
    mutex: threading.RLock = field(default_factory=threading.RLock)
    depth: int = 0
    stream: BinaryIO | None = None


_states: dict[str, _State] = {}
_states_mutex = threading.Lock()
P = ParamSpec("P")
T = TypeVar("T")


def _after_fork() -> None:
    global _states, _states_mutex
    for state in _states.values():
        if state.stream is not None:
            state.stream.close()
    _states = {}
    _states_mutex = threading.Lock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_after_fork)


def _file_lock(stream: BinaryIO, unlock: bool = False) -> None:
    stream.seek(0)
    if sys.platform == "win32":
        import msvcrt
        msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK if unlock else msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(stream.fileno(), fcntl.LOCK_UN if unlock else fcntl.LOCK_EX | fcntl.LOCK_NB)


@contextmanager
def writer_lock(path: Path) -> Iterator[None]:
    """Fail fast on another process/thread; re-enter only on the owning thread."""
    canonical = path.resolve()
    key = os.path.normcase(str(canonical))
    with _states_mutex:
        state = _states.setdefault(key, _State())
    if not state.mutex.acquire(blocking=False):
        raise WriterBusy(f"A writer is active for {canonical.name}; retry after completion")
    try:
        if state.depth == 0:
            canonical.parent.mkdir(parents=True, exist_ok=True)
            # A persistent file avoids unlink/open races. Metadata is not lock ownership.
            sidecar = canonical.with_name(canonical.name + ".writer.lock")
            stream = sidecar.open("a+b")
            try:
                stream.seek(0, os.SEEK_END)
                if stream.tell() == 0:
                    stream.write(b"\0")
                    stream.flush()
                _file_lock(stream)
            except OSError as error:
                stream.close()
                if error.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                    raise WriterBusy(f"A writer is active for {canonical.name}; retry after completion") from error
                raise
            except BaseException:
                stream.close()
                raise
            state.stream = stream
        state.depth += 1
        try:
            yield
        finally:
            state.depth -= 1
            if state.depth == 0:
                assert state.stream is not None
                try:
                    _file_lock(state.stream, unlock=True)
                finally:
                    state.stream.close()
                    state.stream = None
    finally:
        state.mutex.release()


def database_path(db: sqlite3.Connection) -> Path:
    filename = next((row[2] for row in db.execute("PRAGMA database_list") if row[1] == "main"), "")
    if not filename:
        raise ValueError("Coordinated writes require a file-backed SQLite database")
    return Path(filename)


def writer_active(path: Path) -> bool:
    try:
        with writer_lock(path):
            return False
    except WriterBusy:
        return True


def path_writer(function: Callable[P, T]) -> Callable[P, T]:
    first = next(iter(inspect.signature(function).parameters))
    @wraps(function)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> T:
        path = args[0] if args else kwargs[first]
        if not isinstance(path, Path):
            raise TypeError("Writer path must be a pathlib.Path")
        with writer_lock(path):
            return function(*args, **kwargs)
    return guarded


def database_writer(function: Callable[P, T]) -> Callable[P, T]:
    first = next(iter(inspect.signature(function).parameters))
    @wraps(function)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> T:
        db = args[0] if args else kwargs[first]
        if not isinstance(db, sqlite3.Connection):
            raise TypeError("Writer database must be a SQLite connection")
        with writer_lock(database_path(db)):
            return function(*args, **kwargs)
    return guarded
