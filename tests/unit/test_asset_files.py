'''Unit tests for the locked, durable asset file operations.'''

from __future__ import annotations

import os
import shutil
import stat
import tempfile
import threading
import time
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import brotli
import orjson

from scrape_exchange import asset_files
from scrape_exchange.asset_files import (
    FileIdentity,
    FileReplacedError,
    asset_lock,
    install_asset,
    install_scrape,
    read_snapshot,
    update_asset,
)

NAME: str = 'video-min-abc.json.br'


class AssetFilesTestCase(unittest.TestCase):

    def setUp(self) -> None:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root: Path = Path(tmp.name)
        self.path: Path = self.root / NAME
        self.uploaded: Path = self.root / 'uploaded' / NAME
        self.marker: Path = self.root / 'marked' / f'{NAME}.low_subs'
        for directory in ('uploaded', 'marked', 'rejected'):
            (self.root / directory).mkdir()

    def content(self, path: Path) -> Any:
        return orjson.loads(brotli.decompress(path.read_bytes()))

    def assert_no_temp_files(self) -> None:
        self.assertEqual(list(self.root.glob('**/.tmp/*')), [])


class TestInstall(AssetFilesTestCase):

    def test_install_returns_identity_of_installed_file(self) -> None:
        identity: FileIdentity = install_asset(self.path, {'a': 1})
        self.assertEqual(
            identity, FileIdentity.from_stat(self.path.stat()),
        )
        self.assertEqual(read_snapshot(self.path).identity, identity)
        self.assertEqual(read_snapshot(self.path).decode(), {'a': 1})
        self.assertEqual(
            stat.S_IMODE(self.path.stat().st_mode), 0o644,
        )

    def test_install_rejects_replaced_file(self) -> None:
        first: FileIdentity = install_asset(self.path, {'v': 'a'})
        install_asset(self.path, {'v': 'bb'})
        with self.assertRaises(FileReplacedError):
            install_asset(self.path, {'v': 'c'}, expected=first)
        self.assertEqual(self.content(self.path), {'v': 'bb'})
        self.assert_no_temp_files()

    def test_create_only_keeps_existing_file(self) -> None:
        install_asset(self.path, {'v': 1})
        with self.assertRaises(FileExistsError):
            install_asset(self.path, {'v': 2}, create_only=True)
        self.assertEqual(self.content(self.path), {'v': 1})
        self.assert_no_temp_files()

    def test_file_is_synced_before_rename_and_directory_after(
        self,
    ) -> None:
        events: list[tuple[str, int]] = []
        real_fsync: Any = os.fsync
        real_replace: Any = os.replace

        def fsync(fd: int) -> None:
            info: os.stat_result = os.fstat(fd)
            if stat.S_ISDIR(info.st_mode):
                events.append(('directory', 0))
            else:
                events.append(('file', info.st_size))
            real_fsync(fd)

        def replace(src: Any, dst: Any) -> None:
            events.append(('replace', 0))
            real_replace(src, dst)

        with (
            patch.object(asset_files.os, 'fsync', fsync),
            patch.object(asset_files.os, 'replace', replace),
        ):
            install_asset(self.path, {'a': 'x' * 500})
        self.assertEqual(events, [
            ('file', self.path.stat().st_size),
            ('replace', 0),
            ('directory', 0),
        ])

    def test_identity_survives_json(self) -> None:
        identity: FileIdentity = install_asset(self.path, {'a': 1})
        stored: list[int] = orjson.loads(
            orjson.dumps(identity.to_list()),
        )
        self.assertEqual(FileIdentity.from_list(stored), identity)


class TestLock(AssetFilesTestCase):

    def test_lock_is_shared_between_directories(self) -> None:
        other: Path
        for other in (
            self.root / 'uploaded' / NAME,
            self.root / 'rejected' / NAME,
            self.root / 'marked' / f'{NAME}.invalid',
        ):
            with self.subTest(other=other.parent.name):
                started: threading.Event = threading.Event()
                acquired: threading.Event = threading.Event()

                def take(path: Path = other) -> None:
                    started.set()
                    with asset_lock(path):
                        acquired.set()

                thread: threading.Thread = threading.Thread(target=take)
                with asset_lock(self.path):
                    thread.start()
                    self.assertTrue(started.wait(5))
                    self.assertFalse(acquired.wait(0.2))
                self.assertTrue(acquired.wait(5))
                thread.join(5)

    def test_lock_files_are_bounded(self) -> None:
        index: int
        for index in range(3000):
            with asset_lock(self.root / f'video-min-{index}.json.br'):
                pass
        locks: list[Path] = list((self.root / '.locks').iterdir())
        self.assertLessEqual(len(locks), 1024)

    def test_locks_are_as_accessible_as_the_directory(self) -> None:
        # Another user who may write in the data directory must be able
        # to take the locks, whatever the umask of the first user.
        root_mode: int
        lock_mode: int
        for root_mode, lock_mode in ((0o770, 0o660), (0o755, 0o644)):
            with self.subTest(root_mode=oct(root_mode)):
                shutil.rmtree(self.root / '.locks', ignore_errors=True)
                self.root.chmod(root_mode)
                umask: int = os.umask(0o022)
                try:
                    with asset_lock(self.path):
                        pass
                finally:
                    os.umask(umask)
                locks: Path = self.root / '.locks'
                file: Path
                file, = locks.iterdir()
                self.assertEqual(
                    stat.S_IMODE(locks.stat().st_mode), root_mode,
                )
                self.assertEqual(
                    stat.S_IMODE(file.stat().st_mode), lock_mode,
                )

    def test_network_filesystem_warns_once(self) -> None:
        with (
            patch.object(
                asset_files, 'detect_fs_type', return_value='nfs4',
            ),
            self.assertLogs(asset_files.__name__, 'WARNING') as logs,
        ):
            install_asset(self.path, {'a': 1})
            install_asset(self.path, {'a': 2})
        self.assertEqual(len(logs.records), 1)
        self.assertEqual(self.content(self.path), {'a': 2})


class TestUpdate(AssetFilesTestCase):

    def test_update_passes_pending_and_uploaded_content(self) -> None:
        good: bytes = brotli.compress(b'{"v":1}')
        cases: list[tuple[bytes | None, bytes | None, Any, Any]] = [
            (good, good, {'v': 1}, {'v': 1}),
            (None, good, None, {'v': 1}),
            (b'corrupt', good, None, {'v': 1}),
            (good, None, {'v': 1}, None),
            (good, b'corrupt', {'v': 1}, None),
        ]
        for pending, uploaded, want_pending, want_uploaded in cases:
            with self.subTest(pending=pending, uploaded=uploaded):
                for path, raw in (
                    (self.path, pending), (self.uploaded, uploaded),
                ):
                    path.unlink(missing_ok=True)
                    if raw is not None:
                        path.write_bytes(raw)
                seen: list[tuple[Any, Any]] = []

                def merge(first: Any, second: Any) -> dict:
                    seen.append((first, second))
                    return {'merged': True}

                identity: FileIdentity = update_asset(self.path, merge)
                self.assertEqual(seen, [(want_pending, want_uploaded)])
                self.assertEqual(
                    self.content(self.path), {'merged': True},
                )
                self.assertEqual(
                    identity, FileIdentity.from_stat(self.path.stat()),
                )

    def test_concurrent_updates_keep_both_changes(self) -> None:
        barrier: threading.Barrier = threading.Barrier(2)

        def add(key: str) -> None:
            barrier.wait(5)
            for index in range(20):
                update_asset(
                    self.path,
                    lambda old, _up, i=index: {
                        **(old or {}), f'{key}{i}': i,
                    },
                )

        threads: list[threading.Thread] = [
            threading.Thread(target=add, args=(key,)) for key in 'ab'
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        self.assertEqual(len(self.content(self.path)), 40)


class TestConsume(AssetFilesTestCase):

    def test_consume_installs_and_removes_source(self) -> None:
        source: FileIdentity = install_asset(self.marker, {'v': 1})
        install_asset(
            self.path, {'v': 2}, consume=(self.marker, source),
        )
        self.assertEqual(self.content(self.path), {'v': 2})
        self.assertFalse(self.marker.exists())

    def test_consume_rejects_replaced_source(self) -> None:
        source: FileIdentity = install_asset(self.marker, {'v': 1})
        install_asset(self.marker, {'v': 'new'})
        with self.assertRaises(FileReplacedError):
            install_asset(
                self.path, {'v': 1}, consume=(self.marker, source),
            )
        self.assertFalse(self.path.exists())
        self.assertEqual(self.content(self.marker), {'v': 'new'})
        self.assert_no_temp_files()

    def test_consume_rejects_existing_copy(self) -> None:
        existing: Path
        for existing in (self.path, self.uploaded):
            with self.subTest(existing=existing.parent.name):
                source: FileIdentity = install_asset(
                    self.marker, {'v': 1},
                )
                install_asset(existing, {'v': 'old'})
                with self.assertRaises(FileExistsError):
                    install_asset(
                        self.path, {'v': 1},
                        consume=(self.marker, source),
                    )
                self.assertEqual(self.content(existing), {'v': 'old'})
                self.assertTrue(self.marker.exists())
                existing.unlink()

    def test_consume_requires_a_shared_lock(self) -> None:
        other: Path = self.root / 'marked' / 'video-min-x.json.br.low_subs'
        source: FileIdentity = install_asset(other, {'v': 1})
        with self.assertRaises(ValueError):
            install_asset(self.path, {'v': 1}, consume=(other, source))



class TestInstallScrape(AssetFilesTestCase):

    NOW: datetime = datetime.now(UTC)

    def record(self, hours_ago: float, **extra: Any) -> dict[str, Any]:
        scraped_at: datetime = self.NOW - timedelta(hours=hours_ago)
        return {'scraped_timestamp': scraped_at.isoformat(), **extra}

    def test_keeps_newer_file(self) -> None:
        kept: Path
        for kept in (self.path, self.uploaded):
            with self.subTest(kept=kept):
                before: FileIdentity = install_asset(kept, self.record(1))
                self.assertIsNone(
                    install_scrape(self.path, self.record(2)),
                )
                self.assertEqual(read_snapshot(kept).identity, before)
                self.assertEqual(self.path.exists(), kept == self.path)
                self.assert_no_temp_files()
                kept.unlink()

    def test_replaces_file_that_is_not_newer(self) -> None:
        old: dict[str, Any] | bytes | None
        for old in (
            self.record(2), self.record(1), {'v': 'no timestamp'},
            self.record(-24 * 30), b'corrupt', [1], None,
        ):
            with self.subTest(old=old):
                if isinstance(old, bytes):
                    self.path.write_bytes(old)
                elif old is not None:
                    install_asset(self.path, old)
                new: dict[str, Any] = self.record(1, v='new')
                identity: FileIdentity | None = install_scrape(
                    self.path, new,
                )
                self.assertEqual(
                    read_snapshot(self.path).identity, identity,
                )
                self.assertEqual(self.content(self.path), new)
                self.path.unlink()

    def test_requires_timestamp(self) -> None:
        with self.assertRaises(ValueError):
            install_scrape(self.path, {'v': 1})
        self.assertFalse(self.path.exists())
        self.assert_no_temp_files()

    def test_mtime_is_later_than_what_it_replaces(self) -> None:
        # Of two copies, the uploader and the cleanup keep the one with
        # the later mtime; a tie goes to the uploaded copy.
        ahead: int = time.time_ns() + 3600 * 10**9
        existing: Path
        for existing in (self.path, self.uploaded):
            with self.subTest(existing=existing):
                install_asset(existing, self.record(2), mtime_ns=ahead)
                identity: FileIdentity | None = install_scrape(
                    self.path, self.record(1),
                )
                assert identity is not None
                self.assertGreater(identity.mtime_ns, ahead)
                self.path.unlink()
                self.uploaded.unlink(missing_ok=True)

    def test_mtime_is_set_when_installed(self) -> None:
        # A temp file that waited for the lock.
        write_temp: Any = asset_files._write_temp

        def waited(*args: Any, **kwargs: Any) -> str:
            tmp: str = write_temp(*args, **kwargs)
            os.utime(tmp, (1000, 1000))
            return tmp

        before: int = time.time_ns()
        with patch.object(asset_files, '_write_temp', waited):
            identity: FileIdentity | None = install_scrape(
                self.path, self.record(1),
            )
        assert identity is not None
        self.assertGreaterEqual(identity.mtime_ns, before)


if __name__ == '__main__':
    unittest.main()
