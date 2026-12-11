'''Unit tests for the resumable channel import checkpoint store.'''

import dataclasses
import os
import stat
import tempfile
import types
import unittest
from unittest.mock import patch

from scrape_exchange.channel_import_checkpoint import (
    CHECKPOINT_VERSION,
    CheckpointError,
    CheckpointSaveError,
    CheckpointStore,
    FileIdentity,
    backend_digest,
    file_identity,
    new_state,
    validate_resume,
)

ID_A: str = 'UC' + 'A' * 22
ID_B: str = 'UC' + 'B' * 22


class TestChannelImportCheckpoint(unittest.TestCase):
    '''Behaviour of CheckpointStore, file_identity and validate_resume.'''

    def setUp(self) -> None:
        '''Create a temp dir, a two-line input file and its identity.'''
        self.tmp = tempfile.TemporaryDirectory()
        self.input_path: str = os.path.join(self.tmp.name, 'ids.txt')
        with open(self.input_path, 'w', encoding='utf-8') as handle:
            handle.write(f'{ID_A}\n{ID_B}\n')
        self.fd: int = os.open(self.input_path, os.O_RDONLY)
        self.identity: FileIdentity = file_identity(self.fd, self.input_path)

    def tearDown(self) -> None:
        '''Close the input fd and remove the temp dir.'''
        os.close(self.fd)
        self.tmp.cleanup()

    def _state(self):
        '''A fresh checkpoint state for the fixture identity.'''
        return new_state(
            self.identity,
            known_scope='queue',
            source='cli',
            priority=False,
            backend_digest='digest-1',
        )

    def _store(self) -> CheckpointStore:
        '''A store for the standard checkpoint path.'''
        return CheckpointStore(
            os.path.join(self.tmp.name, 'checkpoint.json')
        )

    def _validate(
        self,
        state,
        *,
        known_scope: str = 'queue',
        source: str = 'cli',
        priority: bool = False,
        backend_digest: str = 'digest-1',
    ) -> None:
        '''Run validate_resume with the fixture options.'''
        validate_resume(
            state,
            self.identity,
            known_scope=known_scope,
            source=source,
            priority=priority,
            backend_digest=backend_digest,
            fd=self.fd,
        )

    def test_round_trip(self) -> None:
        '''A saved state reloads identically and pread left the offset.'''
        store: CheckpointStore = self._store()
        self.assertIsNone(store.acquire(resume=False))
        state = self._state()
        state.next_offset = len(ID_A) + 1
        state.next_line = 2
        state.classifications = {'new': 3}
        state.stats = {'lines': 5}
        state.completed = False
        store.save(state)
        store.release()

        second: CheckpointStore = CheckpointStore(store.path)
        reloaded = second.acquire(resume=True)
        self.addCleanup(second.release)
        assert reloaded is not None
        self.assertEqual(reloaded.version, state.version)
        self.assertEqual(reloaded.input, self.identity)
        self.assertEqual(reloaded.input, state.input)
        self.assertEqual(reloaded.known_scope, state.known_scope)
        self.assertEqual(reloaded.source, state.source)
        self.assertEqual(reloaded.priority, state.priority)
        self.assertEqual(reloaded.backend_digest, state.backend_digest)
        self.assertEqual(reloaded.next_offset, state.next_offset)
        self.assertEqual(reloaded.next_line, state.next_line)
        self.assertEqual(reloaded.classifications, state.classifications)
        self.assertEqual(reloaded.classifications, {'new': 3})
        self.assertEqual(reloaded.stats, state.stats)
        self.assertEqual(reloaded.stats, {'lines': 5})
        self.assertEqual(reloaded.completed, state.completed)
        position: int = os.lseek(self.fd, 0, os.SEEK_CUR)
        self.assertEqual(position, 0)

    def test_checkpoint_mode_is_0600(self) -> None:
        '''The checkpoint and its lock file are owner-only.'''
        store: CheckpointStore = self._store()
        store.acquire(resume=False)
        store.save(self._state())
        mode: int = stat.S_IMODE(os.stat(store.path).st_mode)
        self.assertEqual(mode, 0o600)
        lock_mode: int = stat.S_IMODE(
            os.stat(f'{store.path}.lock').st_mode
        )
        self.assertEqual(lock_mode, 0o600)
        store.release()

    def test_existing_without_resume_refused(self) -> None:
        '''acquire(resume=False) refuses to clobber a checkpoint.'''
        first: CheckpointStore = self._store()
        first.acquire(resume=False)
        first.save(self._state())
        first.release()
        second: CheckpointStore = self._store()
        with self.assertRaises(CheckpointError):
            second.acquire(resume=False)

    def test_resume_missing_refused(self) -> None:
        '''acquire(resume=True) refuses when no checkpoint exists.'''
        store: CheckpointStore = CheckpointStore(
            os.path.join(self.tmp.name, 'absent.json')
        )
        with self.assertRaises(CheckpointError):
            store.acquire(resume=True)

    def test_second_acquire_refused_while_locked(self) -> None:
        '''A held lock blocks a second store until it is released.'''
        first: CheckpointStore = self._store()
        first.acquire(resume=False)
        second: CheckpointStore = self._store()
        with self.assertRaises(CheckpointError):
            second.acquire(resume=False)
        first.release()
        self.assertIsNone(second.acquire(resume=False))
        second.release()

    def test_lock_survives_replace(self) -> None:
        '''os.replace of the checkpoint never drops the flock.'''
        first: CheckpointStore = self._store()
        first.acquire(resume=False)
        state = self._state()
        first.save(state)
        state.next_offset = len(ID_A) + 1
        first.save(state)
        second: CheckpointStore = self._store()
        with self.assertRaises(CheckpointError):
            second.acquire(resume=True)
        first.release()
        self.assertIsNotNone(second.acquire(resume=True))
        second.release()

    def test_reject_changed_identity(self) -> None:
        '''Any changed identity field invalidates a resume.'''
        state = self._state()
        int_fields: set[str] = {
            'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns',
        }
        for name in (
            'dev', 'ino', 'size', 'mtime_ns', 'ctime_ns',
            'head_sha256', 'tail_sha256',
        ):
            with self.subTest(field=name):
                changed: FileIdentity
                if name in int_fields:
                    changed = dataclasses.replace(
                        self.identity,
                        **{name: getattr(self.identity, name) + 1},
                    )
                else:
                    changed = dataclasses.replace(
                        self.identity, **{name: 'x'}
                    )
                with self.assertRaises(CheckpointError):
                    validate_resume(
                        state,
                        changed,
                        known_scope='queue',
                        source='cli',
                        priority=False,
                        backend_digest='digest-1',
                        fd=self.fd,
                    )
        self._validate(state)

    def test_reject_option_and_backend_mismatch(self) -> None:
        '''Changed import options or backend invalidate a resume.'''
        state = self._state()
        overrides: list[tuple[str, object]] = [
            ('known_scope', 'inventories'),
            ('source', 'other'),
            ('priority', True),
            ('backend_digest', 'other-digest'),
        ]
        for name, value in overrides:
            with self.subTest(option=name), self.assertRaises(
                CheckpointError,
            ):
                self._validate(state, **{name: value})

    def test_reject_version_mismatch(self) -> None:
        '''A checkpoint from another version is refused.'''
        state = dataclasses.replace(
            self._state(), version=CHECKPOINT_VERSION + 1
        )
        with self.assertRaises(CheckpointError):
            self._validate(state)

    def test_reject_offset_mid_line(self) -> None:
        '''An offset inside a line is refused; after a newline passes.'''
        state = self._state()
        state.next_offset = 2
        with self.assertRaises(CheckpointError):
            self._validate(state)
        state.next_offset = len(ID_A) + 1
        self._validate(state)

    def test_accept_eof_without_newline(self) -> None:
        '''An offset at EOF is accepted when the last line has no \\n.'''
        path: str = os.path.join(self.tmp.name, 'no-newline.txt')
        with open(path, 'w', encoding='utf-8') as handle:
            handle.write(ID_A)
        fd: int = os.open(path, os.O_RDONLY)
        self.addCleanup(os.close, fd)
        identity: FileIdentity = file_identity(fd, path)
        state = new_state(
            identity,
            known_scope='queue',
            source='cli',
            priority=False,
            backend_digest='digest-1',
        )
        state.next_offset = identity.size
        validate_resume(
            state,
            identity,
            known_scope='queue',
            source='cli',
            priority=False,
            backend_digest='digest-1',
            fd=fd,
        )

    def test_reject_offset_past_end(self) -> None:
        '''An offset past end of file is refused.'''
        state = self._state()
        state.next_offset = self.identity.size + 1
        with self.assertRaises(CheckpointError):
            self._validate(state)

    def test_kill_during_save_leaves_old_or_new(self) -> None:
        '''A failed save leaves the previous checkpoint intact.'''
        store: CheckpointStore = self._store()
        store.acquire(resume=False)
        state = self._state()
        state.next_offset = len(ID_A) + 1
        store.save(state)
        with open(store.path, 'rb') as handle:
            old_bytes: bytes = handle.read()

        state.next_offset = 0
        with patch(
            'scrape_exchange.channel_import_checkpoint.os.replace',
            side_effect=OSError('disk full'),
        ), self.assertRaises(CheckpointSaveError):
            store.save(state)
        with open(store.path, 'rb') as handle:
            self.assertEqual(handle.read(), old_bytes)

        with patch(
            'scrape_exchange.channel_import_checkpoint.os.fsync',
            side_effect=OSError('fsync failed'),
        ), self.assertRaises(CheckpointSaveError):
            store.save(state)
        with open(store.path, 'rb') as handle:
            self.assertEqual(handle.read(), old_bytes)

        store.release()
        tail_store: CheckpointStore = CheckpointStore(store.path)
        reloaded = tail_store.acquire(resume=True)
        self.addCleanup(tail_store.release)
        assert reloaded is not None
        self.assertEqual(reloaded.next_offset, len(ID_A) + 1)
        self.assertEqual(reloaded.next_line, 1)

    def test_backend_digest_has_no_password(self) -> None:
        '''The digest ignores credentials and only hashes the address.'''
        kwargs: dict[str, object] = {
            'host': 'localhost',
            'port': 6379,
            'db': 1,
            'password': 'secret',
            'username': 'user',
        }

        def fake(**overrides: object):
            merged: dict[str, object] = {**kwargs, **overrides}
            return types.SimpleNamespace(
                connection_pool=types.SimpleNamespace(
                    connection_kwargs=merged
                )
            )

        digest: str = backend_digest(fake(), 'prefix')
        no_creds: str = backend_digest(
            fake(password=None, username=None), 'prefix'
        )
        other_db: str = backend_digest(fake(db=2), 'prefix')
        self.assertEqual(digest, no_creds)
        self.assertNotEqual(digest, other_db)
        self.assertNotIn('secret', digest)

    def test_acquire_refuses_corrupt_file(self) -> None:
        '''A corrupt checkpoint raises instead of resuming blind.'''
        path: str = os.path.join(self.tmp.name, 'checkpoint.json')
        with open(path, 'w', encoding='utf-8') as handle:
            handle.write('not json')
        store: CheckpointStore = CheckpointStore(path)
        with self.assertRaises(CheckpointError):
            store.acquire(resume=True)


if __name__ == '__main__':
    unittest.main()
