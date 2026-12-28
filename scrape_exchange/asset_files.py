'''
Locked, durable operations on single asset files.

Several processes work on one data directory: scrapers replace files
while uploaders read, move and delete them. The helpers here make each
of those steps safe against the others:

* :class:`FileIdentity` tells whether the file at a path is still the
  file that was read earlier.
* :func:`asset_lock` serialises the check of that identity and the
  move, delete or replace that follows it.
* :func:`install_asset`, :func:`install_scrape` and
  :func:`update_asset` write a file that survives a power loss once
  they return.

Everything here blocks. Call it from a worker thread, and never hold
two asset locks at once.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import fcntl
import logging
import os
import stat
import tempfile
import threading
import time
import zlib

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Self

import brotli

from scrape_exchange.brotli import (
    TMP_SUBDIR_NAME,
    WORLD_READABLE_FILE_MODE,
    brotli_decode,
    brotli_encode,
)
from scrape_exchange.filesystem import (
    UNRELIABLE_LOCK_FS_TYPES,
    detect_fs_type,
)
from scrape_exchange.scrape_time import CLOCK_MARGIN, parse_scraped_at

_LOGGER: logging.Logger = logging.getLogger(__name__)

FAILED_SUFFIX: str = '.failed'

# Records kept on disk but never uploaded, to protect the privacy of
# tiny YouTube channels (below CHANNEL_MIN_SUBSCRIBERS) and of videos
# whose channel is not known to the channel scrape queue.
LOW_SUBS_SUFFIX: str = '.low_subs'
UNKNOWN_CHANNEL_SUFFIX: str = '.unknown_channel'

# Suffixes that mark a file as a status indicator (failure, not-found,
# unresolved, unavailable).  Marker files always have the lowest priority:
# writing a marker file never causes another file to be deleted, and the
# regular write/cleanup logic does not consider marker files as variants of
# any other file.
MARKER_SUFFIXES: tuple[str, ...] = (
    FAILED_SUFFIX, '.not_found', '.unresolved', '.unavailable',
    '.invalid', LOW_SUBS_SUFFIX, UNKNOWN_CHANNEL_SUFFIX,
)

UPLOADED_DIRECTORY: str = 'uploaded'
# Large enough for file systems that do not store nanoseconds.
_MTIME_STEP_NS: int = 1_000_000
# Marker files live outside the upload directory's nonrecursive scans.
MARKED_DIRECTORY: str = 'marked'
REJECTED_DIRECTORY: str = 'rejected'

LOCKS_DIRECTORY: str = '.locks'
# Assets share this many lock files per data directory: one per asset
# would double the number of files in directories that hold millions.
LOCK_SHARDS: int = 1024

_checked_roots: set[Path] = set()
_checked_roots_guard: threading.Lock = threading.Lock()


class FileReplacedError(OSError):
    '''The file at a path is no longer the file that was read.'''


@dataclass(frozen=True)
class FileIdentity:
    '''What identifies one written file. A rename preserves it.'''

    device: int
    inode: int
    size: int
    mtime_ns: int

    @classmethod
    def from_stat(cls, info: os.stat_result) -> Self:
        return cls(
            device=info.st_dev, inode=info.st_ino,
            size=info.st_size, mtime_ns=info.st_mtime_ns,
        )

    def to_list(self) -> list[int]:
        '''The JSON form, see :meth:`from_list`.'''
        return [self.device, self.inode, self.size, self.mtime_ns]

    @classmethod
    def from_list(cls, values: list[int]) -> Self:
        device: int
        inode: int
        size: int
        mtime_ns: int
        device, inode, size, mtime_ns = values
        return cls(device, inode, size, mtime_ns)


@dataclass(frozen=True)
class AssetSnapshot:
    '''The bytes of one file and the identity they belong to.'''

    identity: FileIdentity
    raw: bytes
    source: str = ''

    def decode(self) -> Any:
        '''The parsed content.

        :raises brotli.error: if the bytes cannot be recovered.
        :raises orjson.JSONDecodeError: if the content is not JSON.
        '''
        return brotli_decode(self.raw, source=self.source)


def read_snapshot(path: Path) -> AssetSnapshot:
    '''Read *path* and its identity through one descriptor, so that
    both belong to the same file.'''
    with open(path, 'rb') as handle:
        identity: FileIdentity = FileIdentity.from_stat(
            os.fstat(handle.fileno()),
        )
        return AssetSnapshot(identity, handle.read(), str(path))


def _asset_root(path: Path) -> Path:
    if path.parent.name in (
        UPLOADED_DIRECTORY, MARKED_DIRECTORY, REJECTED_DIRECTORY,
    ):
        return path.parent.parent
    return path.parent


def _lock_path(path: Path) -> Path:
    name: str = path.name
    suffix: str
    for suffix in MARKER_SUFFIXES:
        if name.endswith(suffix):
            name = name[:-len(suffix)]
            break
    shard: int = zlib.crc32(name.encode()) % LOCK_SHARDS
    return _asset_root(path) / LOCKS_DIRECTORY / f'{shard:03x}.lock'


def _warn_about_unreliable_locks(root: Path) -> None:
    with _checked_roots_guard:
        if root in _checked_roots:
            return
        _checked_roots.add(root)
    fs_type: str | None = detect_fs_type(str(root))
    if fs_type in UNRELIABLE_LOCK_FS_TYPES:
        _LOGGER.warning(
            'File locks may not work on this filesystem; do not let '
            'more than one host use this directory',
            extra={'directory': str(root), 'fs_type': fs_type},
        )


def _share_like(fd: int, directory: os.stat_result) -> None:
    '''Give a file or directory this process just made the group and
    the access rights of the data directory. With only the umask to go
    by, a data directory shared by several users would have locks that
    only the first of them can take.'''
    info: os.stat_result = os.fstat(fd)
    if info.st_uid != os.geteuid():
        return
    rights: int = stat.S_IMODE(directory.st_mode) & (
        0o777 if stat.S_ISDIR(info.st_mode) else 0o666
    )
    try:
        if info.st_gid != directory.st_gid:
            os.fchown(fd, -1, directory.st_gid)
        if info.st_mode & 0o777 != rights:
            os.fchmod(fd, stat.S_IMODE(info.st_mode) & ~0o777 | rights)
    except OSError as exc:
        _LOGGER.debug(
            'Could not share a lock file with other users',
            extra={'error': str(exc)},
        )


def _open_lock(lock_path: Path) -> int:
    root: Path = lock_path.parent.parent
    flags: int = os.O_RDWR | os.O_CLOEXEC
    try:
        return os.open(lock_path, flags)
    except FileNotFoundError:
        pass
    info: os.stat_result = os.stat(root)
    fd: int
    try:
        lock_path.parent.mkdir()
    except FileExistsError:
        pass
    else:
        fd = os.open(lock_path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            _share_like(fd, info)
        finally:
            os.close(fd)
    fd = os.open(lock_path, flags | os.O_CREAT, 0o666)
    _share_like(fd, info)
    return fd


@contextmanager
def asset_lock(path: Path) -> Iterator[None]:
    '''Hold the lock of the asset at *path*, across processes.

    A file keeps its lock when it moves between the data directory and
    ``uploaded/``, ``marked/`` or ``rejected/``, also when the move adds
    a status suffix. Different assets can share a lock, so taking a
    second one while holding the first can deadlock.
    '''
    lock_path: Path = _lock_path(path)
    _warn_about_unreliable_locks(lock_path.parent.parent)
    fd: int = _open_lock(lock_path)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        # Closing the descriptor releases the lock.
        os.close(fd)


def check_identity(path: Path, expected: FileIdentity | None) -> None:
    '''Raise unless the file at *path* is still *expected*. The caller
    holds the lock of *path*. ``None`` accepts any file.

    :raises FileReplacedError: if another file is at *path*.
    :raises FileNotFoundError: if there is none.
    '''
    if expected is None:
        return
    if FileIdentity.from_stat(os.stat(path)) != expected:
        raise FileReplacedError(f'File was replaced: {path}')


def _write_temp(
    path: Path, encoded: bytes, mtime_ns: int | None = None,
) -> str:
    '''Write *encoded* durably to a temp file next to *path*.'''
    tmp_dir: Path = path.parent / TMP_SUBDIR_NAME
    tmp_dir.mkdir(exist_ok=True)
    fd: int
    tmp: str
    fd, tmp = tempfile.mkstemp(dir=str(tmp_dir))
    try:
        with open(fd, 'wb') as handle:
            handle.write(encoded)
            handle.flush()
            os.fchmod(handle.fileno(), WORLD_READABLE_FILE_MODE)
            if mtime_ns is not None:
                os.utime(handle.fileno(), ns=(mtime_ns, mtime_ns))
            os.fsync(handle.fileno())
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return tmp


def _sync_directory(directory: Path) -> None:
    fd: int = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _replace_locked(tmp: str, path: Path) -> FileIdentity:
    '''Move the temp file into place. The caller holds the lock.'''
    os.replace(tmp, path)
    identity: FileIdentity = FileIdentity.from_stat(os.stat(path))
    _sync_directory(path.parent)
    return identity


def install_asset(
    path: Path,
    data: Any,
    *,
    expected: FileIdentity | None = None,
    create_only: bool = False,
    consume: tuple[Path, FileIdentity] | None = None,
    indent: int | None = 2,
    mtime_ns: int | None = None,
) -> FileIdentity:
    '''Write *data* to *path* as Brotli-compressed JSON. The file is on
    disk, not only in the page cache, once this returns.

    :param expected: only replace this file.
    :param create_only: never replace a file.
    :param consume: a source file and its identity: turn that file into
        *path* in one step. Nothing is written if the source was
        replaced, or if *path* or its copy in ``uploaded/`` exists.
    :param indent: see :func:`scrape_exchange.brotli.brotli_encode`.
    :param mtime_ns: the mtime to give the file, for a rewrite that is
        not a newer scrape. Of two copies, the newer one is kept.
    :returns: the identity of the written file.
    :raises FileReplacedError: if *expected* or the source was replaced.
    :raises FileNotFoundError: if *expected* or the source is gone.
    :raises FileExistsError: see *create_only* and *consume*.
    :raises OSError: if writing fails. The new file can already be
        visible when only syncing its directory failed.
    '''
    if consume is not None and _lock_path(consume[0]) != _lock_path(path):
        raise ValueError(f'{consume[0]} and {path} are different assets')
    tmp: str = _write_temp(
        path, brotli_encode(data, indent=indent), mtime_ns,
    )
    try:
        with asset_lock(path):
            check_identity(path, expected)
            if consume is not None:
                check_identity(*consume)
            uploaded: Path = (
                _asset_root(path) / UPLOADED_DIRECTORY / path.name
            )
            if (
                (create_only or consume is not None) and path.exists()
                or consume is not None and uploaded.exists()
            ):
                raise FileExistsError(f'File already exists: {path}')
            identity: FileIdentity = _replace_locked(tmp, path)
            if consume is not None:
                os.remove(consume[0])
            return identity
    finally:
        Path(tmp).unlink(missing_ok=True)


def _content_or_none(path: Path) -> Any | None:
    try:
        return read_snapshot(path).decode()
    except FileNotFoundError:
        return None
    except (brotli.error, ValueError) as exc:
        _LOGGER.warning(
            'Ignoring unreadable asset file',
            extra={'path': str(path), 'error': repr(exc)},
        )
        return None


def update_asset(
    path: Path, merge: Callable[[Any | None, Any | None], Any],
) -> FileIdentity:
    '''Replace *path* with ``merge(pending, uploaded)``: the content of
    *path* and of its copy in ``uploaded/``, each ``None`` if missing or
    unreadable. The lock is held throughout, so concurrent updates do
    not lose each other's changes.'''
    with asset_lock(path):
        data: Any = merge(
            _content_or_none(path),
            _content_or_none(
                _asset_root(path) / UPLOADED_DIRECTORY / path.name,
            ),
        )
        tmp: str = _write_temp(path, brotli_encode(data))
        try:
            return _replace_locked(tmp, path)
        finally:
            Path(tmp).unlink(missing_ok=True)


def _is_newer_scrape(path: Path, scraped_at: datetime) -> bool:
    '''Whether *path* holds a scrape from after *scraped_at*. A time in
    the future comes from a wrong clock and does not count.'''
    data: Any | None = _content_or_none(path)
    if not isinstance(data, dict):
        return False
    existing: datetime | None = parse_scraped_at(
        data.get('scraped_timestamp'),
    )
    return (
        existing is not None
        and scraped_at < existing <= datetime.now(UTC) + CLOCK_MARGIN
    )


def _mtime_ns(path: Path) -> int:
    try:
        return path.stat().st_mtime_ns
    except FileNotFoundError:
        return 0


def install_scrape(
    path: Path, data: dict[str, Any],
) -> FileIdentity | None:
    '''Write a new scrape like :func:`install_asset`, unless *path* or
    its copy in ``uploaded/`` is a newer scrape of the same target.

    :param data: the record, with a valid ``scraped_timestamp``.
    :returns: the identity of the written file, or ``None`` if a newer
        scrape was kept.
    '''
    scraped_at: datetime | None = parse_scraped_at(
        data.get('scraped_timestamp'),
    )
    if scraped_at is None:
        raise ValueError(f'Scrape has no valid time: {path}')
    uploaded: Path = _asset_root(path) / UPLOADED_DIRECTORY / path.name
    tmp: str = _write_temp(path, brotli_encode(data))
    try:
        with asset_lock(path):
            if (
                _is_newer_scrape(path, scraped_at)
                or _is_newer_scrape(uploaded, scraped_at)
            ):
                return None
            # The uploader and the cleanup keep the copy with the later
            # mtime, so make that this one, whatever the clock says.
            mtime_ns: int = max(
                time.time_ns(),
                _mtime_ns(path) + _MTIME_STEP_NS,
                _mtime_ns(uploaded) + _MTIME_STEP_NS,
            )
            os.utime(tmp, ns=(mtime_ns, mtime_ns))
            return _replace_locked(tmp, path)
    finally:
        Path(tmp).unlink(missing_ok=True)
