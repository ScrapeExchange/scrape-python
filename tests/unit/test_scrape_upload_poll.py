'''Unit tests for the scrape-upload polling state hooks.'''

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
import unittest
from collections import deque
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.schema_validator import SchemaValidator
from tests.unit._bulk_upload_fakes import FakeBulkExchange
from tools import scrape_upload


def _descriptor() -> scrape_upload.AssetDescriptor:
    return scrape_upload.AssetDescriptor(
        platform='example',
        entity='thing',
        prefixes=('asset-',),
        schema_owner='owner',
        schema_version='1.0.0',
        filename_prefix='assets',
        load_record=lambda data: dict(data),
    )


def _validator() -> SchemaValidator:
    return SchemaValidator({
        'type': 'object',
        'required': ['id', 'url'],
        'properties': {
            'id': {'type': 'string'},
            'url': {'type': 'string'},
        },
        'additionalProperties': True,
    })


def _settings(**overrides: object) -> SimpleNamespace:
    data: dict[str, object] = {
        'video_publish_cutoff': date(2022, 1, 1),
        'schema_owner': None,
        'schema_version': None,
        'exchange_url': 'https://scrape.exchange',
        'bulk_progress_timeout_seconds': 1.0,
        'bulk_batch_size': 1000,
        'bulk_max_batch_bytes': 1024 * 1024,
        'max_active_bulk_jobs': 2,
        'partial_batch_interval_seconds': 0.0,
        'bulk_orphan_max_age_hours': 3.0,
        'scrape_upload_concurrency': 2,
        'memory_profile_interval_seconds': 0,
        'upload_mode': 'bulk',
        'rejected_retention_days': 3,
        'delete_after_upload': False,
        'background_drain_timeout_seconds': 1.0,
        'twitch_creator_data_directory': None,
        'onlyfans_creator_data_directory': None,
        'instagram_creator_priority_queues': (
            '72:10000000,168:1000000,336:100000,720:10000,4320:0'
        ),
    }
    data.update(overrides)
    return SimpleNamespace(**data)


class TestReleaseAndForcePass(unittest.IsolatedAsyncioTestCase):

    async def _write(
        self, fm: AssetFileManagement, *ids: str,
    ) -> None:
        for asset_id in ids:
            await fm.write_file(
                f'asset-{asset_id}.json.br',
                {'id': asset_id, 'url': f'https://scrape.exchange/{asset_id}'},
            )

    def _fm(self, directory: str) -> AssetFileManagement:
        return AssetFileManagement(
            directory, prefix_rankings=_descriptor().prefix_rankings,
        )

    def _target(
        self, fm: AssetFileManagement,
    ) -> scrape_upload.AssetUploadTarget:
        return scrape_upload.AssetUploadTarget(
            descriptor=_descriptor(), fm=fm, validator=_validator(),
        )

    def test_consume_force_pass_resets_listing(self) -> None:
        upload: scrape_upload.TargetUploadState = (
            scrape_upload.TargetUploadState()
        )
        listing: MagicMock = MagicMock()
        upload.listing = listing
        upload.pending = deque(['a'])
        upload.pass_ended = True
        upload.candidate_mtime_ns = 1
        upload.force_pass = True
        upload.in_flight_files = {'b'}
        upload.files_released = True
        upload.last_post_at = 12.5
        upload.partial_deferred = True

        self.assertTrue(scrape_upload.consume_force_pass(upload))

        listing.close.assert_called_once_with()
        self.assertIsNone(upload.listing)
        self.assertEqual(list(upload.pending), [])
        self.assertFalse(upload.pass_ended)
        self.assertIsNone(upload.candidate_mtime_ns)
        self.assertFalse(upload.force_pass)
        self.assertEqual(upload.in_flight_files, {'b'})
        self.assertTrue(upload.files_released)
        self.assertEqual(upload.last_post_at, 12.5)
        self.assertTrue(upload.partial_deferred)
        self.assertFalse(scrape_upload.consume_force_pass(upload))

    async def test_finalize_increments_release_count(self) -> None:
        for raises in (False, True):
            with self.subTest(raises=raises):
                fake: FakeBulkExchange = FakeBulkExchange()
                if raises:
                    fake.finalize_error = RuntimeError('boom')
                logs: contextlib.AbstractContextManager = (
                    self.assertLogs(level='ERROR')
                    if raises else contextlib.nullcontext()
                )
                with (
                    tempfile.TemporaryDirectory() as tmp,
                    fake.patched(),
                    logs,
                ):
                    fm: AssetFileManagement = self._fm(tmp)
                    await self._write(fm, 'a')
                    target: scrape_upload.AssetUploadTarget = (
                        self._target(fm)
                    )
                    posted: int = await (
                        scrape_upload.drain_bulk_target_once(
                            settings=_settings(),
                            target=target,
                            client=object(),
                        )
                    )
                    await asyncio.gather(
                        *target.upload.in_flight_jobs,
                        return_exceptions=True,
                    )

                self.assertEqual(posted, 1)
                self.assertEqual(target.upload.release_count, 1)
                self.assertTrue(target.upload.files_released)

    async def test_force_pass_consumed_on_early_return(self) -> None:
        for case in ('cap', 'resume', 'partial'):
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory() as tmp,
            ):
                fake: FakeBulkExchange = FakeBulkExchange()
                fm: AssetFileManagement = self._fm(tmp)
                target: scrape_upload.AssetUploadTarget = (
                    self._target(fm)
                )
                target.upload.force_pass = True
                task: asyncio.Task | None = None
                try:
                    if case == 'cap':
                        task = asyncio.create_task(asyncio.sleep(60))
                        target.upload.in_flight_jobs.add(task)
                        settings: SimpleNamespace = _settings(
                            max_active_bulk_jobs=1,
                        )
                    elif case == 'resume':
                        task = asyncio.create_task(asyncio.sleep(60))
                        target.upload.resume_task = task
                        settings = _settings()
                    else:
                        target.upload.last_post_at = (
                            scrape_upload.monotonic()
                        )
                        settings = _settings(
                            partial_batch_interval_seconds=300.0,
                        )
                    with fake.patched():
                        posted: int = await (
                            scrape_upload.drain_bulk_target_once(
                                settings=settings,
                                target=target,
                                client=object(),
                            )
                        )
                    self.assertEqual(posted, 0)
                    self.assertFalse(target.upload.force_pass)
                finally:
                    if task is not None:
                        task.cancel()
                        with contextlib.suppress(
                            asyncio.CancelledError,
                        ):
                            await task

    async def test_force_pass_finds_file_under_unchanged_mtime(
        self,
    ) -> None:
        for force in (False, True):
            with self.subTest(force=force):
                fake: FakeBulkExchange = FakeBulkExchange()
                with (
                    tempfile.TemporaryDirectory() as tmp,
                    fake.patched(),
                ):
                    directory: Path = Path(tmp)
                    before: int = directory.stat().st_mtime_ns
                    listing: scrape_upload.StreamingListing = (
                        scrape_upload.StreamingListing(directory)
                    )
                    names, ended = await listing.next_chunk()
                    self.assertEqual((names, ended), ([], True))
                    fm: AssetFileManagement = self._fm(tmp)
                    await self._write(fm, 'new')
                    os.utime(directory, ns=(before, before))
                    target: scrape_upload.AssetUploadTarget = (
                        self._target(fm)
                    )
                    target.upload.listing = listing
                    target.upload.pending = deque()
                    target.upload.pass_ended = True
                    target.upload.candidate_mtime_ns = before
                    target.upload.last_post_at = (
                        scrape_upload.monotonic()
                    )
                    target.upload.force_pass = force
                    settings: SimpleNamespace = _settings(
                        bulk_batch_size=1000,
                        partial_batch_interval_seconds=300.0,
                    )
                    posted: int = await (
                        scrape_upload.drain_bulk_target_once(
                            settings=settings,
                            target=target,
                            client=object(),
                        )
                    )
                    self.assertEqual(posted, 0)
                    self.assertEqual(fake.posts, [])
                    if force:
                        self.assertEqual(
                            list(target.upload.pending),
                            ['asset-new.json.br'],
                        )
                        self.assertTrue(target.upload.partial_deferred)
                        self.assertFalse(target.upload.force_pass)
                        # The fresh listing read the single-file
                        # directory to its end; the partial is held.
                        self.assertTrue(target.upload.pass_ended)
                    else:
                        self.assertEqual(list(target.upload.pending), [])
                        self.assertTrue(target.upload.pass_ended)

    async def test_cap_and_resume_clear_partial_deferred(self) -> None:
        for case in ('cap', 'resume'):
            with (
                self.subTest(case=case),
                tempfile.TemporaryDirectory() as tmp,
            ):
                fm: AssetFileManagement = self._fm(tmp)
                target: scrape_upload.AssetUploadTarget = (
                    self._target(fm)
                )
                target.upload.partial_deferred = True
                task: asyncio.Task = asyncio.create_task(
                    asyncio.sleep(60),
                )
                try:
                    if case == 'cap':
                        target.upload.in_flight_jobs.add(task)
                        settings: SimpleNamespace = _settings(
                            max_active_bulk_jobs=1,
                        )
                    else:
                        target.upload.resume_task = task
                        settings = _settings()
                    posted: int = await (
                        scrape_upload.drain_bulk_target_once(
                            settings=settings,
                            target=target,
                            client=object(),
                        )
                    )
                    self.assertEqual(posted, 0)
                    self.assertFalse(
                        target.upload.partial_deferred,
                    )
                finally:
                    task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await task

    async def test_force_pass_skips_in_flight_files(self) -> None:
        fake: FakeBulkExchange = FakeBulkExchange(hold_finalize=True)
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm: AssetFileManagement = self._fm(tmp)
            await self._write(fm, 'a')
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            settings: SimpleNamespace = _settings(
                bulk_batch_size=1, max_active_bulk_jobs=2,
            )
            first: int = await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            self.assertEqual(first, 1)
            target.upload.force_pass = True
            second: int = await scrape_upload.drain_bulk_target_once(
                settings=settings, target=target, client=object(),
            )
            self.assertEqual(second, 0)
            pending: list[str] = list(target.upload.pending)
            self.assertEqual(len(pending), len(set(pending)))
            self.assertEqual(len(fake.posts), 1)
            fake.release.set()
            await asyncio.gather(*target.upload.in_flight_jobs)

    async def test_background_drain_consumes_force_pass(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fm: AssetFileManagement = self._fm(tmp)
            target: scrape_upload.AssetUploadTarget = self._target(fm)
            target.upload.force_pass = True
            posted: int = await (
                scrape_upload.drain_background_target_once(
                    settings=_settings(upload_mode='background'),
                    target=target,
                    client=object(),
                )
            )
            self.assertEqual(posted, 0)
            self.assertFalse(target.upload.force_pass)


if __name__ == '__main__':
    unittest.main()
