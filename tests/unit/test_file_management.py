'''
Unit tests for scrape_exchange.file_management.AssetFileManagement.
'''

import os
import stat
import json
import time
import asyncio
import threading
import unittest
import tempfile
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import patch

import brotli

from scrape_exchange import asset_files, file_management
from scrape_exchange.asset_files import (
    AssetSnapshot,
    FileIdentity,
    FileReplacedError,
    asset_lock,
)
from scrape_exchange.file_management import (
    AssetFileManagement,
    DEFAULT_PREFIX_RANKINGS,
    MARKER_SUFFIXES,
    WORLD_READABLE_FILE_MODE,
    atomic_write_bytes,
)


def _file_mode(path: str | os.PathLike) -> int:
    return stat.S_IMODE(os.stat(path).st_mode)


class TestAssetFileManagementInit(unittest.TestCase):

    def test_uploaded_dir_created(self):
        with tempfile.TemporaryDirectory() as base:
            AssetFileManagement(base)
            self.assertTrue(os.path.isdir(os.path.join(base, 'uploaded')))

    def test_uploaded_dir_already_exists(self):
        with tempfile.TemporaryDirectory() as base:
            os.makedirs(os.path.join(base, 'uploaded'))
            AssetFileManagement(base)  # must not raise
            self.assertTrue(os.path.isdir(os.path.join(base, 'uploaded')))

    def test_default_prefix_rankings_used_when_none_given(self):
        with tempfile.TemporaryDirectory() as base:
            fm = AssetFileManagement(base)
            self.assertEqual(fm.prefix_rankings, DEFAULT_PREFIX_RANKINGS)

    def test_custom_prefix_rankings_stored(self):
        custom = {'rss': ['rss-min-', 'rss-full-']}
        with tempfile.TemporaryDirectory() as base:
            fm = AssetFileManagement(base, prefix_rankings=custom)
            self.assertEqual(fm.prefix_rankings, custom)


class TestReadWriteFile(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    def _write_raw(self, directory: str, filename: str, mtime: float) -> str:
        '''Write a brotli-compressed placeholder with a specific mtime.'''
        import brotli as _brotli
        import orjson as _orjson
        path = os.path.join(directory, filename)
        data = _brotli.compress(
            _orjson.dumps({'placeholder': True}), quality=1
        )
        with open(path, 'wb') as f:
            f.write(data)
        os.utime(path, (mtime, mtime))
        return path

    async def test_write_then_read_roundtrip(self):
        data = {'video_id': 'ABC123', 'title': 'Test video', 'views': 42}
        await self.fm.write_file('video-dlp-ABC123.json.br', data)
        result = await self.fm.read_file('video-dlp-ABC123.json.br')
        self.assertEqual(result, data)

    async def test_write_creates_file_in_base_dir(self):
        await self.fm.write_file('video-min-XYZ.json.br', {'x': 1})
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'video-min-XYZ.json.br')
        ))

    async def test_write_file_is_world_readable(self):
        path = os.path.join(self.base, 'video-min-XYZ.json.br')
        await self.fm.write_file('video-min-XYZ.json.br', {'x': 1})
        self.assertEqual(_file_mode(path), WORLD_READABLE_FILE_MODE)

    async def test_write_overwrites_existing_file(self):
        await self.fm.write_file('video-dlp-XYZ.json.br', {'v': 1})
        await self.fm.write_file('video-dlp-XYZ.json.br', {'v': 2})
        result = await self.fm.read_file('video-dlp-XYZ.json.br')
        self.assertEqual(result['v'], 2)

    async def test_written_file_is_brotli_compressed(self):
        import aiofiles
        import brotli
        await self.fm.write_file('video-dlp-XYZ.json.br', {'k': 'v'})
        async with aiofiles.open(
            os.path.join(self.base, 'video-dlp-XYZ.json.br'), 'rb'
        ) as f:
            raw = await f.read()
        self.assertIn(b'"k"', brotli.decompress(raw))

    async def test_read_missing_file_raises(self):
        with self.assertRaises(FileNotFoundError):
            await self.fm.read_file('nonexistent.json.br')

    async def test_read_preserves_nested_structures(self):
        data = {'tags': ['a', 'b'], 'meta': {'count': 3, 'flag': True}}
        await self.fm.write_file('video-dlp-NEST.json.br', data)
        self.assertEqual(
            await self.fm.read_file('video-dlp-NEST.json.br'), data
        )

    # -- post-write cleanup ---------------------------------------------------

    async def test_write_deletes_older_lower_ranked_in_base(self):
        self._write_raw(self.base, 'video-min-ABC.json.br', 1000.0)
        await self.fm.write_file('video-dlp-ABC.json.br', {'x': 1})
        self.assertFalse(os.path.exists(
            os.path.join(self.base, 'video-min-ABC.json.br')
        ))

    async def test_write_deletes_older_lower_ranked_in_uploaded(self):
        self._write_raw(self.uploaded, 'video-min-ABC.json.br', 1000.0)
        await self.fm.write_file('video-dlp-ABC.json.br', {'x': 1})
        self.assertFalse(os.path.exists(
            os.path.join(self.uploaded, 'video-min-ABC.json.br')
        ))

    async def test_write_deletes_older_equal_ranked_in_uploaded(self):
        self._write_raw(self.uploaded, 'video-dlp-ABC.json.br', 1000.0)
        await self.fm.write_file('video-dlp-ABC.json.br', {'x': 1})
        self.assertFalse(os.path.exists(
            os.path.join(self.uploaded, 'video-dlp-ABC.json.br')
        ))

    async def test_write_keeps_newer_equal_ranked_in_uploaded(self):
        # uploaded copy is newer than what we are about to write — keep it
        self._write_raw(self.uploaded, 'video-dlp-ABC.json.br', 9_999_999_999.0)
        await self.fm.write_file('video-dlp-ABC.json.br', {'x': 1})
        self.assertTrue(os.path.exists(
            os.path.join(self.uploaded, 'video-dlp-ABC.json.br')
        ))

    async def test_write_keeps_newer_lower_ranked_file(self):
        # Lower-ranked file is newer than what we write — must not be deleted.
        self._write_raw(self.base, 'video-min-ABC.json.br', 9_999_999_999.0)
        await self.fm.write_file('video-dlp-ABC.json.br', {'x': 1})
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'video-min-ABC.json.br')
        ))

    async def test_write_single_prefix_group_cleans_uploaded_copy(self):
        # 'channel' is a single-prefix group: writing channel-foo.json.br
        # should still clean up an older uploaded copy of the same filename.
        self._write_raw(self.uploaded, 'channel-foo.json.br', 1000.0)
        await self.fm.write_file('channel-foo.json.br', {'name': 'foo'})
        self.assertFalse(os.path.exists(
            os.path.join(self.uploaded, 'channel-foo.json.br')
        ))

    async def test_write_truly_unknown_prefix_cleans_uploaded_copy(self):
        # Filenames whose prefix matches no registered group must still have
        # their equal-priority uploaded copy cleaned up.
        self._write_raw(self.uploaded, 'mystery-zzz.json.br', 1000.0)
        await self.fm.write_file('mystery-zzz.json.br', {'k': 1})
        self.assertFalse(os.path.exists(
            os.path.join(self.uploaded, 'mystery-zzz.json.br')
        ))

    async def test_write_does_not_delete_different_identifier(self):
        self._write_raw(self.base, 'video-min-OTHER.json.br', 1000.0)
        await self.fm.write_file('video-dlp-ABC.json.br', {'x': 1})
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'video-min-OTHER.json.br')
        ))


class TestWriteScrape(unittest.IsolatedAsyncioTestCase):

    async def test_cleans_up_only_when_written(self) -> None:
        name: str = 'channel-UC1.json.br'
        partial_name: str = 'channel-partial-UC1.json.br'
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            older: dict = {'scraped_timestamp': '2026-05-01T10:00:00Z'}
            newer: dict = {'scraped_timestamp': '2026-05-01T11:00:00Z'}
            await fm.write_file(partial_name, {'v': 1})
            self.assertTrue(await fm.write_scrape(name, newer))
            self.assertFalse((Path(tmp) / partial_name).exists())

            await fm.write_file(partial_name, {'v': 2})
            self.assertFalse(await fm.write_scrape(name, older))
            self.assertTrue((Path(tmp) / partial_name).exists())
            self.assertEqual(await fm.read_file(name), newer)

    async def test_late_cleanup_keeps_newer_uploaded_scrape(self) -> None:
        name: str = 'channel-UC1.json.br'
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            older: dict = {'scraped_timestamp': '2026-05-01T10:00:00Z'}
            newer: dict = {'scraped_timestamp': '2026-05-01T11:00:00Z'}
            cleanup: Any = fm._cleanup_stale_files

            def overtaken(filename: str, mtime_ns: int) -> None:
                # Before the older scrape cleans up, a newer one is
                # saved and uploaded, on a clock that was set back.
                with (
                    patch.object(fm, '_cleanup_stale_files', cleanup),
                    patch.object(
                        asset_files.time, 'time_ns',
                        return_value=mtime_ns - 10**9,
                    ),
                ):
                    self.assertTrue(fm._write_scrape(filename, newer))
                    asyncio.run(fm.mark_uploaded(filename))
                    cleanup(filename, mtime_ns)

            with patch.object(fm, '_cleanup_stale_files', overtaken):
                await fm.write_scrape(name, older)
            self.assertEqual(
                brotli.decompress(
                    (fm.uploaded_dir / name).read_bytes(),
                ).count(b'T11:00'), 1,
            )


class TestAtomicWriteBytesPermissions(unittest.TestCase):

    def test_atomic_write_bytes_creates_world_readable_file(self):
        with tempfile.TemporaryDirectory() as base:
            path = os.path.join(base, 'bulk-state.json')
            asyncio.run(atomic_write_bytes(path, b'{}'))
            self.assertEqual(_file_mode(path), WORLD_READABLE_FILE_MODE)


class TestIsMarker(unittest.TestCase):

    def test_recognizes_all_marker_suffixes(self):
        for suffix in MARKER_SUFFIXES:
            self.assertTrue(
                AssetFileManagement.is_marker(f'channel-foo{suffix}'),
                f'expected {suffix} to be recognized as a marker',
            )

    def test_data_files_are_not_markers(self):
        self.assertFalse(AssetFileManagement.is_marker('channel-foo.json.br'))
        self.assertFalse(AssetFileManagement.is_marker('video-dlp-ABC.json.br'))
        self.assertFalse(AssetFileManagement.is_marker('something-else'))

    def test_filename_with_marker_substring_but_wrong_suffix(self):
        # The marker suffix must be at the end of the filename.
        self.assertFalse(
            AssetFileManagement.is_marker('channel-foo.failed.json.br')
        )


class TestMarkerWriteBehavior(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    def _write_raw(self, directory: str, filename: str, mtime: float) -> str:
        import brotli as _brotli
        import orjson as _orjson
        path = os.path.join(directory, filename)
        data = _brotli.compress(
            _orjson.dumps({'placeholder': True}), quality=1
        )
        with open(path, 'wb') as f:
            f.write(data)
        os.utime(path, (mtime, mtime))
        return path

    async def test_writing_marker_does_not_delete_data_file(self):
        # An older real data file must survive writing a newer marker.
        self._write_raw(self.base, 'channel-foo.json.br', 1000.0)
        await self.fm.write_file(
            'channel-foo.not_found', {'placeholder': True}
        )
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'channel-foo.json.br')
        ))

    async def test_writing_marker_does_not_delete_uploaded_copy(self):
        self._write_raw(self.uploaded, 'channel-foo.json.br', 1000.0)
        await self.fm.write_file(
            'channel-foo.failed', {'placeholder': True}
        )
        self.assertTrue(os.path.exists(
            os.path.join(self.uploaded, 'channel-foo.json.br')
        ))

    async def test_writing_lower_ranked_keeps_higher_ranked(self):
        # The crucial invariant: writing video-min must NEVER delete the
        # corresponding video-dlp file, regardless of mtimes.
        self._write_raw(self.base, 'video-dlp-ABC.json.br', 1000.0)
        await self.fm.write_file('video-min-ABC.json.br', {'x': 1})
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'video-dlp-ABC.json.br')
        ))
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'video-min-ABC.json.br')
        ))

    async def test_writing_lower_ranked_keeps_higher_ranked_in_uploaded(
        self
    ):
        self._write_raw(self.uploaded, 'video-dlp-ABC.json.br', 1000.0)
        await self.fm.write_file('video-min-ABC.json.br', {'x': 1})
        self.assertTrue(os.path.exists(
            os.path.join(self.uploaded, 'video-dlp-ABC.json.br')
        ))


class TestMarkerHelpers(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    async def test_mark_not_found_creates_empty_marker(self):
        path = await self.fm.mark_not_found('channel-foo')
        self.assertTrue(os.path.exists(path))
        self.assertEqual(
            str(path),
            os.path.join(self.base, 'marked', 'channel-foo.not_found'),
        )
        with open(path) as f:
            self.assertEqual(f.read(), '')
        self.assertEqual(_file_mode(path), WORLD_READABLE_FILE_MODE)

    async def test_mark_not_found_writes_content(self):
        path = await self.fm.mark_not_found('channel-foo', content='foo\n')
        with open(path) as f:
            self.assertEqual(f.read(), 'foo\n')

    async def test_mark_unresolved_creates_marker(self):
        path = await self.fm.mark_unresolved(
            'channel-UCxyz', content='UCxyz\n'
        )
        self.assertEqual(
            str(path),
            os.path.join(self.base, 'marked', 'channel-UCxyz.unresolved'),
        )
        with open(path) as f:
            self.assertEqual(f.read(), 'UCxyz\n')

    async def test_mark_not_found_does_not_delete_data_file(self):
        # Even if a stale data file exists for the same identifier, the
        # marker write must not remove it.
        with open(os.path.join(self.base, 'channel-foo.json.br'), 'w') as f:
            f.write('x')
        await self.fm.mark_not_found('channel-foo')
        self.assertTrue(os.path.exists(
            os.path.join(self.base, 'channel-foo.json.br')
        ))

    async def test_mark_uploaded_moves_file(self):
        src = os.path.join(self.base, 'channel-foo.json.br')
        with open(src, 'w') as f:
            f.write('x')
        os.chmod(src, 0o600)
        dst = await self.fm.mark_uploaded('channel-foo.json.br')
        self.assertFalse(os.path.exists(src))
        self.assertTrue(os.path.exists(dst))
        self.assertEqual(
            str(dst),
            os.path.join(self.uploaded, 'channel-foo.json.br'),
        )
        self.assertEqual(_file_mode(dst), WORLD_READABLE_FILE_MODE)

    async def test_mark_uploaded_deletes_when_configured(self):
        fm = AssetFileManagement(self.base, delete_after_upload=True)
        src = os.path.join(self.base, 'channel-foo.json.br')
        Path(src).write_text('x')
        result = await fm.mark_uploaded('channel-foo.json.br')
        self.assertIsNone(result)
        self.assertFalse(os.path.exists(src))
        self.assertFalse(os.path.exists(
            os.path.join(self.uploaded, 'channel-foo.json.br')
        ))

    async def test_delete_mode_missing_source_is_success(self):
        # The upload succeeded; a file another process already removed
        # must not turn that into a failure.
        fm = AssetFileManagement(self.base, delete_after_upload=True)
        self.assertIsNone(await fm.mark_uploaded('already-gone.json.br'))

    async def test_delete_mode_is_off_by_default(self):
        self.assertFalse(self.fm.delete_after_upload)

    async def test_mark_uploaded_missing_source_raises(self):
        with self.assertRaises((FileNotFoundError, OSError)):
            await self.fm.mark_uploaded('does-not-exist.json.br')

    async def test_touch_marker_rejects_non_marker_filename(self):
        with self.assertRaises(ValueError):
            await self.fm._touch_marker('channel-foo.json.br', None)

    async def test_mark_unavailable_renames_with_suffix(self):
        src = os.path.join(self.base, 'video-min-ABC.json.br')
        with open(src, 'w') as f:
            f.write('x')
        new_name = await self.fm.mark_unavailable('video-min-ABC.json.br')
        self.assertEqual(new_name, 'video-min-ABC.json.br.unavailable')
        self.assertFalse(os.path.exists(src))
        self.assertTrue(os.path.exists(
            os.path.join(
                self.base, 'marked', 'video-min-ABC.json.br.unavailable',
            )
        ))

    async def test_mark_unavailable_missing_source_raises(self):
        with self.assertRaises((FileNotFoundError, OSError)):
            await self.fm.mark_unavailable('does-not-exist.json.br')

    async def test_delete_removes_file_in_base(self):
        path = os.path.join(self.base, 'channel-foo.json.br')
        with open(path, 'w') as f:
            f.write('x')
        await self.fm.delete('channel-foo.json.br')
        self.assertFalse(os.path.exists(path))

    async def test_delete_missing_raises_by_default(self):
        with self.assertRaises(FileNotFoundError):
            await self.fm.delete('does-not-exist.json.br')

    async def test_delete_fail_ok_false_suppresses_missing(self):
        with self.assertLogs(
            'scrape_exchange.file_management', level='WARNING',
        ):
            await self.fm.delete(
                'does-not-exist.json.br', fail_ok=False
            )  # must not raise

    async def test_delete_fail_ok_false_suppresses_arbitrary_oserror(self):
        # An OSError other than FileNotFoundError must also be swallowed.
        import unittest.mock as mock
        with mock.patch(
            'scrape_exchange.file_management.os.remove',
            side_effect=PermissionError('nope'),
        ):
            with self.assertLogs(
                'scrape_exchange.file_management', level='WARNING',
            ):
                await self.fm.delete(
                    'channel-foo.json.br', fail_ok=False
                )  # must not raise

    async def test_delete_fail_ok_true_propagates_oserror(self):
        import unittest.mock as mock
        with mock.patch(
            'scrape_exchange.file_management.os.remove',
            side_effect=PermissionError('nope'),
        ):
            with self.assertRaises(PermissionError):
                await self.fm.delete(
                    'channel-foo.json.br', fail_ok=True
                )

    async def test_delete_does_not_touch_uploaded_dir(self):
        # delete() only operates on base_dir; an uploaded copy must survive.
        uploaded_path = os.path.join(self.uploaded, 'channel-foo.json.br')
        base_path = os.path.join(self.base, 'channel-foo.json.br')
        with open(uploaded_path, 'w') as f:
            f.write('x')
        with open(base_path, 'w') as f:
            f.write('x')
        await self.fm.delete('channel-foo.json.br')
        self.assertFalse(os.path.exists(
            os.path.join(self.base, 'channel-foo.json.br')
        ))
        self.assertTrue(os.path.exists(
            os.path.join(self.uploaded, 'channel-foo.json.br')
        ))


class TestIsSuperseded(unittest.TestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    def _write(self, directory: str, filename: str, mtime: float) -> str:
        path = os.path.join(directory, filename)
        with open(path, 'w') as f:
            f.write('x')
        os.utime(path, (mtime, mtime))
        return path

    def test_returns_false_when_base_file_missing(self):
        self.assertFalse(self.fm.is_superseded('video-dlp-ABC.json.br'))

    def test_returns_false_when_no_uploaded_variant(self):
        self._write(self.base, 'video-dlp-ABC.json.br', 1000.0)
        self.assertFalse(self.fm.is_superseded('video-dlp-ABC.json.br'))

    # Same-name uploaded copy --------------------------------------------

    def test_same_name_uploaded_newer_returns_true(self):
        self._write(self.base, 'video-dlp-ABC.json.br', 1000.0)
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 2000.0)
        self.assertTrue(self.fm.is_superseded('video-dlp-ABC.json.br'))

    def test_same_name_uploaded_equal_mtime_returns_true(self):
        # >= semantics: ties go to the uploaded copy.
        self._write(self.base, 'video-dlp-ABC.json.br', 1000.0)
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 1000.0)
        self.assertTrue(self.fm.is_superseded('video-dlp-ABC.json.br'))

    def test_same_name_uploaded_older_returns_false(self):
        self._write(self.base, 'video-dlp-ABC.json.br', 2000.0)
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 1000.0)
        self.assertFalse(self.fm.is_superseded('video-dlp-ABC.json.br'))

    # Higher-ranked variant in uploaded ----------------------------------

    def test_higher_ranked_uploaded_newer_returns_true(self):
        # video-min-X (lower) in base, video-dlp-X (higher) in uploaded.
        self._write(self.base, 'video-min-ABC.json.br', 1000.0)
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 2000.0)
        self.assertTrue(self.fm.is_superseded('video-min-ABC.json.br'))

    def test_bare_video_id_superseded_by_uploaded_min_file(self):
        self._write(self.base, 'dQw4w9WgXcQ', 1000.0)
        self._write(
            self.uploaded, 'video-min-dQw4w9WgXcQ.json.br', 2000.0,
        )
        self.assertTrue(self.fm.is_superseded('dQw4w9WgXcQ'))

    def test_bare_video_id_marker_superseded_by_uploaded_dlp_file(self):
        self._write(self.base, 'dQw4w9WgXcQ.failed', 1000.0)
        self._write(
            self.uploaded, 'video-dlp-dQw4w9WgXcQ.json.br', 2000.0,
        )
        self.assertTrue(self.fm.is_superseded('dQw4w9WgXcQ.failed'))

    def test_higher_ranked_uploaded_equal_mtime_returns_true(self):
        self._write(self.base, 'video-min-ABC.json.br', 1000.0)
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 1000.0)
        self.assertTrue(self.fm.is_superseded('video-min-ABC.json.br'))

    def test_higher_ranked_uploaded_older_returns_false(self):
        # The min file was refreshed (e.g. by RSS) after the dlp upload —
        # not superseded, the local data is fresher.
        self._write(self.base, 'video-min-ABC.json.br', 2000.0)
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 1000.0)
        self.assertFalse(self.fm.is_superseded('video-min-ABC.json.br'))

    # Higher-ranked variant in base (NOT considered) ---------------------

    def test_higher_ranked_in_base_does_not_count(self):
        # is_superseded() only checks the uploaded directory for higher
        # variants.
        self._write(self.base, 'video-min-ABC.json.br', 1000.0)
        self._write(self.base, 'video-dlp-ABC.json.br', 2000.0)
        self.assertFalse(self.fm.is_superseded('video-min-ABC.json.br'))

    # Highest-ranked file --------------------------------------------------

    def test_highest_ranked_file_only_checks_same_name(self):
        # video-dlp-X has no higher rank in the 'video' group.
        self._write(self.base, 'video-dlp-ABC.json.br', 1000.0)
        self.assertFalse(self.fm.is_superseded('video-dlp-ABC.json.br'))
        # And a same-name uploaded copy still counts.
        self._write(self.uploaded, 'video-dlp-ABC.json.br', 1500.0)
        self.assertTrue(self.fm.is_superseded('video-dlp-ABC.json.br'))

    # Different identifiers ------------------------------------------------

    def test_different_identifier_does_not_count(self):
        self._write(self.base, 'video-min-ABC.json.br', 1000.0)
        self._write(self.uploaded, 'video-dlp-OTHER.json.br', 2000.0)
        self.assertFalse(self.fm.is_superseded('video-min-ABC.json.br'))

    # Unknown prefix -------------------------------------------------------

    def test_unknown_prefix_only_checks_same_name(self):
        self._write(self.base, 'mystery-ABC.json.br', 1000.0)
        self.assertFalse(self.fm.is_superseded('mystery-ABC.json.br'))
        self._write(self.uploaded, 'mystery-ABC.json.br', 1500.0)
        self.assertTrue(self.fm.is_superseded('mystery-ABC.json.br'))


class TestListHelpers(unittest.TestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    def _touch(self, directory: str, name: str) -> None:
        with open(os.path.join(directory, name), 'w') as f:
            f.write('x')

    def test_list_base_returns_all_files_when_unfiltered(self):
        self._touch(self.base, 'a.txt')
        self._touch(self.base, 'b.txt')
        self._touch(self.uploaded, 'c.txt')
        self.assertEqual(set(self.fm.list_base()), {'a.txt', 'b.txt'})

    def test_list_base_filters_by_prefix(self):
        self._touch(self.base, 'channel-foo.json.br')
        self._touch(self.base, 'video-min-bar.json.br')
        self.assertEqual(
            self.fm.list_base(prefix='channel-'),
            ['channel-foo.json.br'],
        )

    def test_list_base_filters_by_suffix(self):
        self._touch(self.base, 'channel-foo.json.br')
        self._touch(self.base, 'channel-foo.not_found')
        self.assertEqual(
            self.fm.list_base(suffix='.json.br'),
            ['channel-foo.json.br'],
        )

    def test_list_base_filters_by_prefix_and_suffix(self):
        self._touch(self.base, 'channel-foo.json.br')
        self._touch(self.base, 'channel-foo.not_found')
        self._touch(self.base, 'video-min-bar.json.br')
        self.assertEqual(
            self.fm.list_base(prefix='channel-', suffix='.json.br'),
            ['channel-foo.json.br'],
        )

    def test_list_base_skips_subdirectories(self):
        # The uploaded subdirectory is itself a file system entry under
        # base_dir but should not appear in list_base().
        self._touch(self.base, 'a.txt')
        self.assertEqual(self.fm.list_base(), ['a.txt'])

    def test_list_uploaded_returns_only_uploaded_files(self):
        self._touch(self.base, 'a.txt')
        self._touch(self.uploaded, 'b.txt')
        self._touch(self.uploaded, 'c.txt')
        self.assertEqual(set(self.fm.list_uploaded()), {'b.txt', 'c.txt'})

    def test_list_uploaded_filters(self):
        self._touch(self.uploaded, 'channel-foo.json.br')
        self._touch(self.uploaded, 'video-min-bar.json.br')
        self.assertEqual(
            self.fm.list_uploaded(prefix='channel-'),
            ['channel-foo.json.br'],
        )

    def test_list_base_empty_when_no_match(self):
        self._touch(self.base, 'a.txt')
        self.assertEqual(self.fm.list_base(prefix='nope'), [])


class TestReadUploaded(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    async def test_read_uploaded_roundtrip(self):
        # Write to base, mark uploaded, then read from uploaded.
        data = {'channel_id': 'UCxyz', 'name': 'foo'}
        await self.fm.write_file('channel-foo.json.br', data)
        await self.fm.mark_uploaded('channel-foo.json.br')
        result = await self.fm.read_uploaded('channel-foo.json.br')
        self.assertEqual(result, data)

    async def test_read_uploaded_missing_raises(self):
        with self.assertRaises(FileNotFoundError):
            await self.fm.read_uploaded('nonexistent.json.br')


class TestDeleteUploaded(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = self._tmp.name
        self.uploaded = os.path.join(self.base, 'uploaded')
        self.fm = AssetFileManagement(self.base)

    def tearDown(self):
        self._tmp.cleanup()

    async def test_delete_uploaded_removes_file_in_uploaded(self):
        path = os.path.join(self.uploaded, 'channel-foo.json.br')
        with open(path, 'w') as f:
            f.write('x')
        await self.fm.delete_uploaded('channel-foo.json.br')
        self.assertFalse(os.path.exists(path))

    async def test_delete_uploaded_does_not_touch_base(self):
        # Symmetric guarantee with delete(): only the targeted directory.
        base_path = os.path.join(self.base, 'channel-foo.json.br')
        uploaded_path = os.path.join(self.uploaded, 'channel-foo.json.br')
        with open(base_path, 'w') as f:
            f.write('x')
        with open(uploaded_path, 'w') as f:
            f.write('x')
        await self.fm.delete_uploaded('channel-foo.json.br')
        self.assertTrue(os.path.exists(base_path))
        self.assertFalse(os.path.exists(uploaded_path))

    async def test_delete_uploaded_missing_raises_by_default(self):
        with self.assertRaises(FileNotFoundError):
            await self.fm.delete_uploaded('does-not-exist.json.br')

    async def test_delete_uploaded_fail_ok_false_suppresses(self):
        with self.assertLogs(
            'scrape_exchange.file_management', level='WARNING',
        ):
            await self.fm.delete_uploaded(
                'does-not-exist.json.br', fail_ok=False
            )  # must not raise




class TestMarkInvalid(unittest.TestCase):

    def test_invalid_suffix_is_marker(self) -> None:
        self.assertTrue(
            AssetFileManagement.is_marker('foo.json.br.invalid'),
        )
        self.assertIn('.invalid', MARKER_SUFFIXES)

    def test_mark_invalid_renames_file(self) -> None:
        with tempfile.TemporaryDirectory() as base:
            fm: AssetFileManagement = AssetFileManagement(base)
            src: str = os.path.join(base, 'foo.json.br')
            with open(src, 'wb') as f:
                f.write(b'payload')
            new_name: str = asyncio.run(
                fm.mark_invalid('foo.json.br'),
            )
            self.assertEqual(new_name, 'foo.json.br.invalid')
            self.assertFalse(os.path.exists(src))
            self.assertTrue(
                os.path.exists(os.path.join(
                    base, 'marked', 'foo.json.br.invalid',
                )),
            )


class TestBareVideoIdFiles(unittest.TestCase):

    def test_all_supported_marker_suffixes_apply_to_bare_video_id(self):
        with tempfile.TemporaryDirectory() as base:
            fm = AssetFileManagement(base)
            for suffix in (
                '.not_found',
                '.failed',
                '.unresolved',
                '.unavailable',
                '.invalid',
            ):
                path = fm.marker_path('dQw4w9WgXcQ', suffix)
                self.assertEqual(
                    str(path),
                    os.path.join(
                        base, 'marked',
                        f'dQw4w9WgXcQ{suffix}',
                    ),
                )
                self.assertTrue(
                    fm.is_marker(f'dQw4w9WgXcQ{suffix}'),
                )

    def test_iter_assets_includes_bare_video_id_files(self):
        with tempfile.TemporaryDirectory() as base:
            fm = AssetFileManagement(base)
            path = os.path.join(base, 'dQw4w9WgXcQ')
            with open(path, 'w') as f:
                f.write('dQw4w9WgXcQ\n')
            with open(os.path.join(base, 'dQw4w9WgXcQ.failed'), 'w') as f:
                f.write('dQw4w9WgXcQ\n')

            assets = list(fm.iter_assets('video'))

            self.assertEqual(len(assets), 1)
            self.assertEqual(assets[0][0], 'dQw4w9WgXcQ')
            self.assertFalse(assets[0][1])


class TestAtomicWriteBytes(unittest.TestCase):
    '''
    The atomic-write helper is the mitigation for the corrupted-
    brotli-files-after-kill failure mode that the YouTube scrapers
    hit in production. Cover the happy path, the temp-file
    cleanup-on-error path, and the no-orphan-temp-file invariant.
    '''

    def test_writes_payload_and_no_temp_files_remain(self) -> None:
        from scrape_exchange.file_management import (
            atomic_write_bytes,
            TMP_SUBDIR_NAME,
        )

        with tempfile.TemporaryDirectory() as base:
            target: str = os.path.join(base, 'foo.json.br')
            asyncio.run(atomic_write_bytes(target, b'payload'))
            self.assertEqual(
                open(target, 'rb').read(), b'payload',
            )
            # The temp file is created in ``.tmp/`` and renamed
            # onto the target, so the base dir contains the
            # target plus the (empty) ``.tmp/`` sub-directory.
            entries: list[str] = sorted(os.listdir(base))
            self.assertEqual(entries, [TMP_SUBDIR_NAME, 'foo.json.br'])
            tmp_entries: list[str] = os.listdir(
                os.path.join(base, TMP_SUBDIR_NAME),
            )
            self.assertEqual(tmp_entries, [])

    def test_overwrites_existing_file_atomically(self) -> None:
        from scrape_exchange.file_management import (
            atomic_write_bytes,
        )

        with tempfile.TemporaryDirectory() as base:
            target: str = os.path.join(base, 'foo.json.br')
            with open(target, 'wb') as f:
                f.write(b'old')
            asyncio.run(atomic_write_bytes(target, b'new'))
            self.assertEqual(
                open(target, 'rb').read(), b'new',
            )

    def test_temp_file_cleaned_up_on_rename_failure(
        self,
    ) -> None:
        '''When the rename step raises, the temp file must not
        be left behind in the ``.tmp/`` sub-directory.'''
        from unittest.mock import patch
        from scrape_exchange.file_management import (
            atomic_write_bytes,
            TMP_SUBDIR_NAME,
        )
        with tempfile.TemporaryDirectory() as base:
            target: str = os.path.join(base, 'foo.json.br')

            def boom(*_args, **_kwargs):
                raise OSError('rename blew up')

            with patch(
                'scrape_exchange.file_management.os.rename',
                new=boom,
            ):
                with self.assertRaises(OSError):
                    asyncio.run(
                        atomic_write_bytes(target, b'payload'),
                    )
            # The target should be absent and the ``.tmp/``
            # sub-directory should hold no orphan temp files.
            entries: list[str] = os.listdir(base)
            self.assertNotIn('foo.json.br', entries)
            tmp_dir: str = os.path.join(base, TMP_SUBDIR_NAME)
            if os.path.isdir(tmp_dir):
                self.assertEqual(os.listdir(tmp_dir), [])


class MarkRejectedTest(unittest.IsolatedAsyncioTestCase):
    '''A record the server will never accept leaves the upload loop.'''

    _NAME: str = 'channel-UC1.json.br'

    def _tree(self) -> tuple[tempfile.TemporaryDirectory, str]:
        tmp = tempfile.TemporaryDirectory()
        return tmp, tmp.name

    def _write(self, base: str, name: str = _NAME) -> Path:
        path = Path(base) / name
        path.write_bytes(b'payload')
        return path

    async def test_moves_file_and_writes_the_reason(self) -> None:
        tmp, base = self._tree()
        with tmp:
            source: Path = self._write(base)
            four_days: float = time.time() - 4 * 86400
            os.utime(source, (four_days, four_days))
            fm = AssetFileManagement(base)

            moved: Path | None = await fm.mark_rejected(
                self._NAME, 'INVALID_PLATFORM_CREATOR_ID',
                'INVALID_PLATFORM_CREATOR_ID', 'job1',
            )

            self.assertIsNotNone(moved)
            assert moved is not None
            self.assertEqual(moved.parent, fm.rejected_dir)
            self.assertTrue(moved.exists())
            self.assertFalse(source.exists())
            self.assertGreater(moved.stat().st_mtime, four_days + 86400)

            reason_path: Path = (
                fm.rejected_dir / f'{self._NAME}.reason.json')
            payload: dict = json.loads(reason_path.read_text())
            self.assertEqual(
                payload['reason'], 'INVALID_PLATFORM_CREATOR_ID')
            self.assertEqual(
                payload['error_class'], 'INVALID_PLATFORM_CREATOR_ID')
            self.assertEqual(payload['job_id'], 'job1')
            self.assertIn('rejected_at', payload)

    async def test_moves_even_when_uploads_are_deleted(self) -> None:
        tmp, base = self._tree()
        with tmp:
            source: Path = self._write(base)
            fm = AssetFileManagement(base, delete_after_upload=True)

            moved: Path | None = await fm.mark_rejected(
                self._NAME, 'x', 'INVALID_REQUEST_MODEL', 'job2')

            self.assertIsNotNone(moved)
            assert moved is not None
            self.assertTrue(moved.exists())
            self.assertFalse(source.exists())

    async def test_second_process_gets_the_destination(self) -> None:
        tmp, base = self._tree()
        with tmp:
            self._write(base)
            fm = AssetFileManagement(base)
            first: Path | None = await fm.mark_rejected(
                self._NAME, 'x', 'MALFORMED_RECORD', 'job3')

            second: Path | None = await fm.mark_rejected(
                self._NAME, 'x', 'MALFORMED_RECORD', 'job3')

            self.assertEqual(first, second)
            assert second is not None
            self.assertTrue(second.exists())

    async def test_rejected_file_is_not_listed(self) -> None:
        tmp, base = self._tree()
        with tmp:
            self._write(base)
            fm = AssetFileManagement(base)
            await fm.mark_rejected(
                self._NAME, 'x', 'NON_OBJECT_RECORD', 'job4')

            self.assertEqual(fm.list_base(), [])

    async def test_missing_source_and_destination_returns_none(self) -> None:
        tmp, base = self._tree()
        with tmp:
            fm = AssetFileManagement(base)
            self.assertIsNone(await fm.mark_rejected(
                self._NAME, 'x', 'NON_OBJECT_RECORD', 'job5'))

    def test_purge_removes_only_files_past_retention(self) -> None:
        tmp, base = self._tree()
        with tmp:
            fm = AssetFileManagement(base)
            now: float = time.time()
            old: Path = fm.rejected_dir / 'old.json.br'
            new: Path = fm.rejected_dir / 'new.json.br'
            old.write_bytes(b'x')
            new.write_bytes(b'x')
            (fm.rejected_dir / 'old.json.br.reason.json').write_bytes(b'{}')
            (fm.rejected_dir / 'new.json.br.reason.json').write_bytes(b'{}')
            four_days: float = now - 4 * 86400
            os.utime(old, (four_days, four_days))
            os.utime(new, (now - 86400, now - 86400))

            removed: int = fm.purge_rejected(3 * 86400, now)

            self.assertEqual(removed, 1)
            self.assertFalse(old.exists())
            self.assertFalse(
                (fm.rejected_dir / 'old.json.br.reason.json').exists())
            self.assertTrue(new.exists())

    def test_purge_counts_a_file_without_reason_file(self) -> None:
        '''A rejected file whose reason file is already gone is still
        purged and counted.'''
        tmp, base = self._tree()
        with tmp:
            fm = AssetFileManagement(base)
            now: float = time.time()
            old: Path = fm.rejected_dir / 'old.json.br'
            old.write_bytes(b'x')
            four_days: float = now - 4 * 86400
            os.utime(old, (four_days, four_days))

            removed: int = fm.purge_rejected(3 * 86400, now)

            self.assertEqual(removed, 1)
            self.assertFalse(old.exists())


class TestConditionalOperations(unittest.IsolatedAsyncioTestCase):
    '''Operations on a file that another process may have replaced.'''

    NAME: str = 'video-min-ABC.json.br'

    def setUp(self) -> None:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root: Path = Path(tmp.name)
        self.path: Path = self.root / self.NAME
        self.fm: AssetFileManagement = AssetFileManagement(tmp.name)

    def operations(
        self, fm: AssetFileManagement,
    ) -> dict[str, Callable[..., Awaitable[Any]]]:
        return {
            'delete': partial(fm.delete, self.NAME),
            'delete_quiet': partial(fm.delete, self.NAME, fail_ok=False),
            'mark_uploaded': partial(fm.mark_uploaded, self.NAME),
            'mark_rejected': partial(
                fm.mark_rejected, self.NAME, 'why', 'cls', 'job',
            ),
            'mark_invalid': partial(fm.mark_invalid, self.NAME),
            'mark_unavailable': partial(fm.mark_unavailable, self.NAME),
        }

    async def test_operations_leave_a_replaced_file(self) -> None:
        name: str
        operation: Callable[..., Awaitable[Any]]
        for name, operation in self.operations(self.fm).items():
            with self.subTest(operation=name):
                await self.fm.write_file(self.NAME, {'v': 'a'})
                old: FileIdentity = (
                    await self.fm.snapshot(self.NAME)
                ).identity
                await self.fm.write_file(self.NAME, {'v': 'bb'})
                with self.assertRaises(FileReplacedError):
                    await operation(expected=old)
                self.assertEqual(
                    await self.fm.read_file(self.NAME), {'v': 'bb'},
                )
                self.assertEqual(os.listdir(self.root / 'rejected'), [])

    async def test_delete_after_upload_leaves_a_replaced_file(
        self,
    ) -> None:
        fm: AssetFileManagement = AssetFileManagement(
            str(self.root), delete_after_upload=True,
        )
        old: FileIdentity = await fm.write_file(self.NAME, {'v': 'a'})
        await fm.write_file(self.NAME, {'v': 'bb'})
        with self.assertRaises(FileReplacedError):
            await fm.mark_uploaded(self.NAME, expected=old)
        self.assertEqual(await fm.read_file(self.NAME), {'v': 'bb'})

    async def test_operations_accept_matching_identity(self) -> None:
        name: str
        operation: Callable[..., Awaitable[Any]]
        for name, operation in self.operations(self.fm).items():
            with self.subTest(operation=name):
                current: FileIdentity = await self.fm.write_file(
                    self.NAME, {'v': name},
                )
                await operation(expected=current)
                self.assertFalse(self.path.exists())

    async def test_mark_uploaded_is_idempotent_with_identity(
        self,
    ) -> None:
        current: FileIdentity = await self.fm.write_file(
            self.NAME, {'v': 1},
        )
        first: Path | None = await self.fm.mark_uploaded(
            self.NAME, expected=current,
        )
        second: Path | None = await self.fm.mark_uploaded(
            self.NAME, expected=current,
        )
        self.assertEqual(first, self.root / 'uploaded' / self.NAME)
        self.assertEqual(second, first)

    async def test_missing_source_leaves_other_destination(self) -> None:
        old: FileIdentity = await self.fm.write_file(
            self.NAME, {'v': 'a'},
        )
        await self.fm.delete(self.NAME)
        directory: str
        for directory in ('uploaded', 'rejected'):
            with self.subTest(directory=directory):
                other: Path = self.root / directory / self.NAME
                reason: Path = other.with_name(
                    f'{other.name}.reason.json',
                )
                for path in (other, reason):
                    path.write_bytes(b'other')
                    path.chmod(0o600)
                    os.utime(path, (1000, 1000))
                if directory == 'uploaded':
                    with self.assertRaises(FileNotFoundError):
                        await self.fm.mark_uploaded(
                            self.NAME, expected=old,
                        )
                else:
                    self.assertIsNone(await self.fm.mark_rejected(
                        self.NAME, 'why', 'cls', 'job', expected=old,
                    ))
                for path in (other, reason):
                    self.assertEqual(path.read_bytes(), b'other')
                    self.assertEqual(_file_mode(path), 0o600)
                    self.assertEqual(path.stat().st_mtime, 1000)

    async def test_purge_keeps_newly_rejected_file(self) -> None:
        rejected: Path = self.root / 'rejected' / self.NAME
        reason: Path = rejected.with_name(f'{self.NAME}.reason.json')
        rejected.write_bytes(b'old')
        reason.write_bytes(b'old')
        os.utime(rejected, (1000, 1000))

        @contextmanager
        def lock_after_new_rejection(path: Path) -> Iterator[None]:
            rejected.write_bytes(b'new')
            reason.write_bytes(b'new')
            with asset_lock(path):
                yield

        with patch.object(
            file_management, 'asset_lock', lock_after_new_rejection,
        ):
            removed: int = self.fm.purge_rejected(3600, time.time())
        self.assertEqual(removed, 0)
        self.assertEqual(rejected.read_bytes(), b'new')
        self.assertEqual(reason.read_bytes(), b'new')

    async def test_username_files_are_never_retired_by_name(
        self,
    ) -> None:
        name: str = 'instagram-creator-alex.json.br'
        fm: AssetFileManagement = AssetFileManagement(
            str(self.root),
            prefix_rankings={'creator': ['instagram-creatorid-']},
            username_prefixes=('instagram-creator-',),
        )
        uploaded: Path = self.root / 'uploaded' / name
        uploaded.write_bytes(b'x')
        os.utime(uploaded, (1000, 1000))
        await fm.write_file(name, {'v': 1})
        self.assertTrue(uploaded.exists())
        os.utime(uploaded, (time.time() + 100, time.time() + 100))
        self.assertFalse(fm.is_superseded(name))
        self.assertFalse((await fm.probe(name))[1])

    async def test_probe_returns_identity_and_supersession(self) -> None:
        current: FileIdentity = await self.fm.write_file(
            self.NAME, {'v': 1},
        )
        self.assertEqual(await self.fm.probe(self.NAME), (current, False))
        uploaded: Path = self.root / 'uploaded' / self.NAME
        uploaded.write_bytes(b'x')
        os.utime(uploaded, (time.time() + 100, time.time() + 100))
        self.assertEqual(await self.fm.probe(self.NAME), (current, True))
        with self.assertRaises(FileNotFoundError):
            await self.fm.probe('video-min-gone.json.br')

    async def test_cleanup_takes_no_lock_for_missing_candidates(
        self,
    ) -> None:
        locked: list[Path] = []

        @contextmanager
        def counting_lock(path: Path) -> Iterator[None]:
            locked.append(path)
            with asset_lock(path):
                yield

        with (
            patch.object(file_management, 'asset_lock', counting_lock),
            patch.object(asset_files, 'asset_lock', counting_lock),
        ):
            await self.fm.write_file('video-dlp-ABC.json.br', {'v': 1})
        self.assertEqual(locked, [self.root / 'video-dlp-ABC.json.br'])

    async def test_snapshot_keeps_identity_of_corrupt_file(self) -> None:
        self.path.write_bytes(b'totally not brotli')
        snapshot: AssetSnapshot = await self.fm.snapshot(self.NAME)
        with self.assertRaises(brotli.error):
            snapshot.decode()
        await self.fm.mark_invalid(self.NAME, expected=snapshot.identity)
        self.assertTrue(
            (self.root / 'marked' / f'{self.NAME}.invalid').exists(),
        )

    async def test_snapshot_reads_uploaded_file(self) -> None:
        await self.fm.write_file(self.NAME, {'v': 1})
        await self.fm.mark_uploaded(self.NAME)
        snapshot: AssetSnapshot = await self.fm.snapshot(
            self.NAME, uploaded=True,
        )
        self.assertEqual(snapshot.decode(), {'v': 1})

    async def test_waiting_for_lock_does_not_block_event_loop(
        self,
    ) -> None:
        await self.fm.write_file(self.NAME, {'v': 1})
        held: threading.Event = threading.Event()
        release: threading.Event = threading.Event()

        def hold() -> None:
            with asset_lock(self.path):
                held.set()
                release.wait(10)

        thread: threading.Thread = threading.Thread(target=hold)
        thread.start()
        try:
            self.assertTrue(await asyncio.to_thread(held.wait, 5))
            task: asyncio.Task = asyncio.create_task(
                self.fm.mark_uploaded(self.NAME),
            )
            for _ in range(10):
                await asyncio.sleep(0.01)
            self.assertFalse(task.done())
        finally:
            release.set()
            thread.join(5)
        await asyncio.wait_for(task, 5)
        self.assertFalse(self.path.exists())

    async def test_write_file_create_only(self) -> None:
        await self.fm.write_file(self.NAME, {'v': 1})
        with self.assertRaises(FileExistsError):
            await self.fm.write_file(
                self.NAME, {'v': 2}, create_only=True,
            )
        self.assertEqual(await self.fm.read_file(self.NAME), {'v': 1})

    async def test_update_file_passes_only_json_objects(self) -> None:
        self.path.write_bytes(brotli.compress(b'[1]'))
        seen: list[tuple[Any, Any]] = []

        def merge(pending: Any, uploaded: Any) -> dict:
            seen.append((pending, uploaded))
            return {'v': 2}

        await self.fm.update_file(self.NAME, merge)
        await self.fm.update_file(self.NAME, merge)
        self.assertEqual(seen, [(None, None), ({'v': 2}, None)])


if __name__ == '__main__':
    unittest.main()
