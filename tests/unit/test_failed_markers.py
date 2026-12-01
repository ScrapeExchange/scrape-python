'''Failed payload storage and legacy marker compatibility.'''

import os
import tempfile
import unittest
from pathlib import Path

from scrape_exchange.file_management import (
    MARKER_SUFFIXES,
    AssetFileManagement,
    FailedMarkerMigration,
)


class TestFailedMarkers(unittest.IsolatedAsyncioTestCase):

    async def test_marker_payloads_are_written_outside_upload_directory(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            suffix: str
            for suffix in MARKER_SUFFIXES:
                name: str = f'channel-example.json.br{suffix}'
                await fm.write_file(name, {'id': 'example'})
                self.assertTrue(Path(tmp, 'marked', name).is_file())
                self.assertFalse(Path(tmp, name).exists())
                self.assertEqual(await fm.read_file(name), {'id': 'example'})
                await fm.delete(name)
                self.assertFalse(Path(tmp, 'marked', name).exists())

    async def test_mark_invalid_preserves_bytes_and_mtime(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            source: Path = Path(tmp, 'asset.json.br')
            source.write_bytes(b'payload')
            mtime: int = source.stat().st_mtime_ns
            name: str = await fm.mark_invalid(source.name)
            destination: Path = Path(tmp, 'marked', name)
            self.assertEqual(destination.read_bytes(), b'payload')
            self.assertEqual(destination.stat().st_mtime_ns, mtime)
            self.assertEqual(fm.marker_path(source.name, '.invalid'),
                             destination)

    async def test_legacy_marker_can_be_read_found_and_deleted(self) -> None:
        from scrape_exchange.brotli import brotli_write

        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            name: str = 'asset.json.br.low_subs'
            legacy: Path = Path(tmp, name)
            brotli_write(legacy, {'id': 'legacy'})
            self.assertEqual(fm.marker_path('asset.json.br', '.low_subs'),
                             legacy)
            self.assertEqual(await fm.read_file(name), {'id': 'legacy'})
            await fm.delete(name)
            self.assertFalse(legacy.exists())

    async def test_not_found_and_unresolved_are_created_in_marked(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            marker: Path = await fm.mark_not_found('asset')
            self.assertEqual(marker, Path(tmp, 'marked', 'asset.not_found'))
            self.assertEqual(fm.marker_path('asset', '.not_found'), marker)
            unresolved: Path = await fm.mark_unresolved('asset', 'content')
            self.assertEqual(unresolved,
                             Path(tmp, 'marked', 'asset.unresolved'))
            self.assertEqual(unresolved.read_text(), 'content')

    async def test_new_marked_copy_takes_precedence_over_legacy(self) -> None:
        from scrape_exchange.brotli import brotli_write

        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = AssetFileManagement(tmp)
            name: str = 'asset.json.br.invalid'
            brotli_write(Path(tmp, name), {'id': 'old'})
            await fm.write_file(name, {'id': 'new'})
            self.assertEqual(await fm.read_file(name), {'id': 'new'})
            self.assertEqual(fm.marker_path('asset.json.br', '.invalid'),
                             Path(tmp, 'marked', name))


class TestFailedMarkerMigration(unittest.TestCase):

    def test_all_recognized_markers_are_migrated(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            suffix: str
            for suffix in MARKER_SUFFIXES:
                Path(tmp, f'asset{suffix}').write_text(suffix)
            result: FailedMarkerMigration = (
                AssetFileManagement.migrate_failed_markers(tmp, apply=True)
            )
            self.assertEqual(result.moved, len(MARKER_SUFFIXES))
            for suffix in MARKER_SUFFIXES:
                self.assertEqual(
                    Path(tmp, 'marked', f'asset{suffix}').read_text(), suffix,
                )
                self.assertFalse(Path(tmp, f'asset{suffix}').exists())

    def test_priority_failure_is_created_in_marked(self) -> None:
        from tools.yt_channel_scrape import _rename_priority_to_failed

        with tempfile.TemporaryDirectory() as tmp:
            source: Path = Path(tmp, 'channel-input')
            source.write_text('preserved')
            _rename_priority_to_failed(source)
            self.assertFalse(source.exists())
            self.assertEqual(
                Path(tmp, 'marked', 'channel-input.failed').read_text(),
                'preserved',
            )

    def test_dry_run_does_not_create_directories_or_move_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source: Path = Path(tmp, 'asset.json.br.low_subs')
            source.write_bytes(b'payload')
            result: FailedMarkerMigration = (
                AssetFileManagement.migrate_failed_markers(tmp)
            )
            self.assertEqual(result.candidates, 1)
            self.assertEqual(result.moved, 0)
            self.assertTrue(source.exists())
            self.assertFalse(Path(tmp, 'marked').exists())

    def test_apply_preserves_payload_timestamp_and_other_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            name: str = 'asset.json.br.invalid'
            source: Path = Path(tmp, name)
            source.write_bytes(b'payload')
            os.utime(source, (1000, 1000))
            other: Path = Path(tmp, 'asset.json.br')
            other.touch()
            result: FailedMarkerMigration = (
                AssetFileManagement.migrate_failed_markers(
                    tmp, apply=True,
                )
            )
            destination: Path = Path(tmp, 'marked', name)
            self.assertEqual(result.moved, 1)
            self.assertEqual(destination.read_bytes(), b'payload')
            self.assertEqual(destination.stat().st_mtime, 1000)
            self.assertFalse(source.exists())
            self.assertTrue(other.exists())
            self.assertEqual(AssetFileManagement.migrate_failed_markers(
                tmp, apply=True,
            ).moved, 0)

    def test_destination_collision_preserves_both_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            name: str = 'asset.json.br.low_subs'
            source: Path = Path(tmp, name)
            source.write_bytes(b'old')
            Path(tmp, 'marked').mkdir()
            destination: Path = Path(tmp, 'marked', name)
            destination.write_bytes(b'new')
            result: FailedMarkerMigration = (
                AssetFileManagement.migrate_failed_markers(
                    tmp, apply=True,
                )
            )
            self.assertEqual(result.conflicts, 1)
            self.assertEqual(source.read_bytes(), b'old')
            self.assertEqual(destination.read_bytes(), b'new')

    def test_limit_bounds_scanning(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            index: int
            for index in range(10):
                Path(tmp, f'asset-{index}.json.br.invalid').touch()
            result: FailedMarkerMigration = (
                AssetFileManagement.migrate_failed_markers(
                    tmp, limit=3,
                )
            )
            self.assertEqual(result.scanned, 3)
            self.assertEqual(result.candidates, 3)

    def test_symlink_is_not_migrated(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source: Path = Path(tmp, 'asset.json.br.invalid')
            source.symlink_to(Path(tmp, 'missing'))
            result: FailedMarkerMigration = (
                AssetFileManagement.migrate_failed_markers(
                    tmp, apply=True,
                )
            )
            self.assertEqual(result.candidates, 0)
            self.assertTrue(source.is_symlink())
