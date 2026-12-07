'''Resume checkpoint for a channel-ID import: records the input file
identity, the batch byte offset and the cumulative counters, and is
written atomically.
'''

import dataclasses
import fcntl
import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any

import redis.asyncio as aioredis

CHECKPOINT_VERSION: int = 1
_IDENTITY_BYTES: int = 65536
_LOCK_SUFFIX: str = '.lock'
_TMP_SUFFIX: str = '.tmp'


@dataclass(frozen=True)
class FileIdentity:
    '''What identifies one version of the input file.'''

    path: str
    dev: int
    ino: int
    size: int
    mtime_ns: int
    ctime_ns: int
    head_sha256: str
    tail_sha256: str


@dataclass
class CheckpointState:
    '''Everything a resumed run needs to continue.'''

    version: int
    input: FileIdentity
    known_scope: str
    source: str
    priority: bool
    backend_digest: str
    next_offset: int
    next_line: int
    classifications: dict[str, int] = field(default_factory=dict)
    stats: dict[str, int] = field(default_factory=dict)
    completed: bool = False


class CheckpointError(Exception):
    '''The checkpoint cannot be used for this run.'''


class CheckpointSaveError(Exception):
    '''The checkpoint could not be written.'''


def file_identity(fd: int, path: str) -> FileIdentity:
    '''Identity of the open file at *fd*, without moving its offset.'''
    info: os.stat_result = os.fstat(fd)
    head: bytes = os.pread(fd, _IDENTITY_BYTES, 0)
    tail: bytes = os.pread(
        fd, _IDENTITY_BYTES, max(info.st_size - _IDENTITY_BYTES, 0),
    )
    return FileIdentity(
        path=path,
        dev=info.st_dev,
        ino=info.st_ino,
        size=info.st_size,
        mtime_ns=info.st_mtime_ns,
        ctime_ns=info.st_ctime_ns,
        head_sha256=hashlib.sha256(head).hexdigest(),
        tail_sha256=hashlib.sha256(tail).hexdigest(),
    )


def new_state(
    identity: FileIdentity,
    *,
    known_scope: str,
    source: str,
    priority: bool,
    backend_digest: str,
) -> CheckpointState:
    '''A fresh checkpoint for a run starting at byte offset 0.'''
    return CheckpointState(
        version=CHECKPOINT_VERSION,
        input=identity,
        known_scope=known_scope,
        source=source,
        priority=priority,
        backend_digest=backend_digest,
        next_offset=0,
        next_line=1,
    )


def backend_digest(redis: aioredis.Redis, key_prefix: str) -> str:
    '''Digest of the backend address and key prefix.

    Only host, port, db and the prefix are hashed: the digest is written
    to a plain file, so a password, a username or a full DSN must never
    reach it.
    '''
    kwargs: dict[str, Any] = redis.connection_pool.connection_kwargs
    host: str = str(kwargs.get('host', ''))
    port: int = int(kwargs.get('port', 6379))
    db: int = int(kwargs.get('db', 0))
    payload: str = f'{host}:{port}/{db}|{key_prefix}'
    return hashlib.sha256(payload.encode()).hexdigest()


class CheckpointStore:
    '''Read/modify/write access to one checkpoint file.'''

    def __init__(self, path: str) -> None:
        '''A store for the checkpoint file at *path*.'''
        self.path: str = path
        self._lock_fd: int | None = None

    def acquire(self, *, resume: bool) -> CheckpointState | None:
        '''Take the exclusive lock and load the state when resuming.'''
        lock_path: str = f'{self.path}{_LOCK_SUFFIX}'
        fd: int = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            os.close(fd)
            raise CheckpointError(
                f'checkpoint {self.path!r} is locked by another run'
            ) from error
        self._lock_fd = fd
        exists: bool = os.path.exists(self.path)
        if resume and not exists:
            self.release()
            raise CheckpointError(
                f'checkpoint {self.path!r} does not exist; drop --resume'
            )
        if not resume and exists:
            self.release()
            raise CheckpointError(
                f'checkpoint {self.path!r} exists; pass --resume or '
                f'remove it'
            )
        if not resume:
            return None
        return self._load()

    def _load(self) -> CheckpointState:
        '''Read the checkpoint file, raising CheckpointError when bad.'''
        try:
            with open(self.path, encoding='utf-8') as handle:
                payload: dict[str, Any] = json.load(handle)
            identity: FileIdentity = FileIdentity(**payload['input'])
            rest: dict[str, Any] = {
                key: value for key, value in payload.items()
                if key != 'input'
            }
            return CheckpointState(input=identity, **rest)
        except (OSError, ValueError, TypeError, KeyError) as error:
            raise CheckpointError(
                f'checkpoint {self.path!r} is unreadable'
            ) from error

    def save(self, state: CheckpointState) -> None:
        '''Write the state atomically: tmp file, fsync, replace, fsync dir.'''
        tmp: str = f'{self.path}{_TMP_SUFFIX}'
        data: bytes = json.dumps(
            dataclasses.asdict(state), sort_keys=True,
        ).encode()
        try:
            fd: int = os.open(
                tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600,
            )
            try:
                os.write(fd, data)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, self.path)
            directory: int = os.open(
                os.path.dirname(self.path) or '.', os.O_RDONLY,
            )
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        except OSError as error:
            raise CheckpointSaveError(
                f'cannot save checkpoint {self.path!r}: {error}'
            ) from error

    def release(self) -> None:
        '''Drop the lock; safe to call twice.'''
        if self._lock_fd is None:
            return
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(self._lock_fd)
            self._lock_fd = None


def validate_resume(
    state: CheckpointState,
    current: FileIdentity,
    *,
    known_scope: str,
    source: str,
    priority: bool,
    backend_digest: str,
    fd: int,
) -> None:
    '''Refuse to resume when the file, options or backend changed.

    The byte before next_offset must be a newline, so a resume never
    restarts in the middle of a line; an offset at end of file is
    allowed because the last line may have no newline.
    '''
    if state.version != CHECKPOINT_VERSION:
        raise CheckpointError(
            f'checkpoint version {state.version} is not '
            f'{CHECKPOINT_VERSION}'
        )
    name: str
    for name in (
        'path', 'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns',
        'head_sha256', 'tail_sha256',
    ):
        if getattr(state.input, name) != getattr(current, name):
            raise CheckpointError(
                f'input file changed since the checkpoint ({name})'
            )
    if (
        state.known_scope != known_scope
        or state.source != source
        or state.priority != priority
    ):
        raise CheckpointError(
            'import options changed since the checkpoint'
        )
    if state.backend_digest != backend_digest:
        raise CheckpointError(
            'redis backend changed since the checkpoint'
        )
    if state.next_offset > current.size:
        raise CheckpointError(
            'checkpoint offset is past the end of the input'
        )
    if 0 < state.next_offset < current.size:
        last: bytes = os.pread(fd, 1, state.next_offset - 1)
        if last != b'\n':
            raise CheckpointError(
                'checkpoint offset is in the middle of a line'
            )
