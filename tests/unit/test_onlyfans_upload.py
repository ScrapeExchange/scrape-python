'''OnlyFans records participate in the generic uploader pipelines.'''

import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.bulk_upload import (
    BulkResults,
    apply_bulk_results,
)
from scrape_exchange.onlyfans.onlyfans_creator import extract_profile
from tests.unit._bulk_upload_fakes import FakeBulkExchange
from tests.unit.test_onlyfans_creator import public_profile
from tools import scrape_upload as uploader


class TestOnlyFansUpload(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.directory: tempfile.TemporaryDirectory[str] = (
            tempfile.TemporaryDirectory()
        )
        self.addCleanup(self.directory.cleanup)
        with patch.dict('os.environ', {}, clear=True):
            self.settings: uploader.ScrapeUploadSettings = (
                uploader.ScrapeUploadSettings(
                    _env_file=None, onlyfans_creator_data_directory=(
                        self.directory.name
                    ),
                    redis_dsn=None, proxy_files=None, proxies_env=None,
                )
            )
        self.record: dict[str, Any] = extract_profile(
            public_profile(favoritedCount=0, subscribersCount=None), 'example',
        ).to_dict()
        self.schema: dict[str, Any] = json.loads(Path(
            'tests/collateral/drand-onlyfans-creator-schema.json',
        ).read_text())
        self.filename: str = 'onlyfans-creator-example.json.br'
        self.client: MagicMock = MagicMock()

    async def target(self) -> uploader.AssetUploadTarget:
        with patch.object(uploader, 'fetch_schema_dict', AsyncMock(
            return_value=self.schema,
        )) as fetch:
            targets: list[uploader.AssetUploadTarget] = (
                await uploader.build_upload_targets(self.settings, self.client)
            )
        self.assertEqual(len(targets), 1)
        self.assertEqual(fetch.await_args.args[2:], (
            'drand', 'onlyfans', 'creator', '0.0.1',
        ))
        return targets[0]

    async def test_directory_env_and_filename_detection(self) -> None:
        with patch.dict('os.environ', {
            'ONLYFANS_CREATOR_DATA_DIR': '/data/onlyfans/a,/data/onlyfans/b',
        }, clear=True):
            settings: uploader.ScrapeUploadSettings = (
                uploader.ScrapeUploadSettings(_env_file=None)
            )
        specs: list[uploader.AssetTargetSpec] = (
            uploader.configured_asset_target_specs(settings)
        )
        self.assertEqual([s.directory for s in specs], [
            '/data/onlyfans/a', '/data/onlyfans/b',
        ])
        descriptor: uploader.AssetDescriptor = specs[0].descriptor
        self.assertTrue(uploader.is_upload_file(self.filename, descriptor))
        self.assertFalse(uploader.is_upload_file(
            'instagram-creator-example.json.br', descriptor,
        ))
        self.assertFalse(uploader.is_upload_file(
            f'{self.filename}.invalid', descriptor,
        ))

    async def test_bulk_validates_and_routes_onlyfans_record(self) -> None:
        target: uploader.AssetUploadTarget = await self.target()
        await target.fm.write_file(self.filename, self.record)
        fake: FakeBulkExchange = FakeBulkExchange()
        with fake.patched():
            count: int = await uploader.drain_bulk_target_once(
                settings=self.settings, target=target, client=self.client,
            )
            await asyncio.gather(*target.upload.in_flight_jobs)
        self.assertEqual(count, 1)
        payload: bytes
        records: list[tuple[str, str]]
        config: uploader.BulkUploadConfig
        config, payload, records = fake.posts[0]
        self.assertEqual(json.loads(payload), self.record)
        self.assertEqual(records, [
            (self.record['user_id'], self.filename),
        ])
        self.assertEqual((config.platform, config.entity),
                         ('onlyfans', 'creator'))
        self.assertEqual(config.filename_prefix, 'onlyfans-creators')

    async def _post_files(
        self, files: dict[str, dict[str, Any]],
    ) -> tuple[
        uploader.AssetUploadTarget, bytes, list[tuple[str, str]],
        dict[str, list[str]],
    ]:
        '''POST *files* as one batch and leave them unreconciled.'''
        target: uploader.AssetUploadTarget = await self.target()
        name: str
        record: dict[str, Any]
        for name, record in files.items():
            await target.fm.write_file(name, record)
        fake: FakeBulkExchange = FakeBulkExchange()
        fake.finalize_status = 'progress_failed'
        with fake.patched():
            await uploader.drain_bulk_target_once(
                settings=self.settings, target=target, client=self.client,
            )
            await asyncio.gather(*target.upload.in_flight_jobs)
        self.assertEqual(len(fake.posts), 1)
        _config, payload, records = fake.posts[0]
        return target, payload, records, fake.post_companions[0]

    def _creator(self, username: str, user_id: str) -> dict[str, Any]:
        return self.record | {
            'username': username, 'handle': f'@{username}',
            'user_id': user_id, 'url': f'https://onlyfans.com/{username}',
        }

    async def test_rejected_record_does_not_block_its_batch(self) -> None:
        '''The API names a failure by user_id, the file by username.'''
        good: str = 'onlyfans-creator-good.json.br'
        bad: str = 'onlyfans-creator-bad.json.br'
        target, _payload, records, _companions = await self._post_files({
            good: self._creator('good', '111'),
            bad: self._creator('bad', '222'),
        })
        results: BulkResults = BulkResults(
            total=2, succeeded=1, failed=1, duplicate=0,
            failures=[{
                'platform_content_id': '222', 'record_index': None,
                'status': 'failed', 'retryable': False,
                'reason': 'Data does not conform to schema',
                'error_class': 'DATA_VALIDATION_FAILED',
            }],
        )
        success, failed, missing, _ids = await apply_bulk_results(
            records, results, target.fm, 'batch', 'job',
        )
        self.assertEqual((success, failed, missing), (1, 1, 0))
        self.assertFalse((target.fm.base_dir / good).exists())
        self.assertFalse((target.fm.base_dir / bad).exists())
        self.assertTrue((target.fm.base_dir / 'rejected' / bad).exists())

    async def test_renamed_creator_is_sent_as_one_record(self) -> None:
        '''Two usernames with one user_id would be ambiguous.'''
        old: str = 'onlyfans-creator-old.json.br'
        new: str = 'onlyfans-creator-new.json.br'
        _target, payload, records, companions = await self._post_files({
            old: self._creator('old', '333'),
            new: self._creator('new', '333'),
        })
        self.assertEqual(len(payload.splitlines()), 1)
        self.assertEqual([cid for cid, _name in records], ['333'])
        primary: str = records[0][1]
        self.assertEqual({primary, *companions[primary]}, {old, new})

    async def test_background_routes_and_preserves_public_fields(self) -> None:
        target: uploader.AssetUploadTarget = await self.target()
        await target.fm.write_file(self.filename, self.record)
        self.client.enqueue_upload.return_value = True
        queued: set[tuple[str, str]] = set()
        count: int = await uploader.drain_background_target_once(
            settings=self.settings, target=target, client=self.client,
            queued_files=queued,
        )
        self.assertEqual(count, 1)
        payload: dict[str, Any] = (
            self.client.enqueue_upload.call_args.kwargs['json']
        )
        self.assertEqual(payload['platform'], 'onlyfans')
        self.assertEqual(payload['entity'], 'creator')
        self.assertEqual(payload['username'], 'drand')
        self.assertEqual(payload['version'], '0.0.1')
        self.assertEqual(payload['data'], self.record)
        self.assertEqual(payload['data']['like_count'], 0)
        self.assertIsNone(payload['data']['fan_count'])

    async def test_invalid_record_is_not_uploaded(self) -> None:
        target: uploader.AssetUploadTarget = await self.target()
        invalid: dict[str, Any] = {**self.record, 'like_count': -1}
        await target.fm.write_file(self.filename, invalid)
        count: int = await uploader.drain_background_target_once(
            settings=self.settings, target=target, client=self.client,
            queued_files=set(),
        )
        self.assertEqual(count, 0)
        self.client.enqueue_upload.assert_not_called()
        self.assertTrue(Path(
            self.directory.name, 'marked', f'{self.filename}.invalid',
        ).exists())

    async def test_bulk_results_keep_failed_numeric_id_record_for_retry(
        self,
    ) -> None:
        target: uploader.AssetUploadTarget = await self.target()
        failed_filename: str = 'onlyfans-creator-failed.json.br'
        await target.fm.write_file(self.filename, self.record)
        await target.fm.write_file(failed_filename, self.record)
        outcome: tuple[int, int, int, set[str]] = await apply_bulk_results(
            [('example', self.filename), ('failed', failed_filename)],
            BulkResults(
                total=2, succeeded=1, failed=1, duplicate=0,
                failures=[{
                    'platform_content_id': self.record['user_id'],
                    'record_index': 1,
                }],
            ),
            target.fm, 'test-batch', 'test-job',
        )
        self.assertEqual(outcome, (1, 1, 0, {'example'}))
        self.assertTrue(Path(
            self.directory.name, 'uploaded', self.filename,
        ).exists())
        self.assertTrue(Path(self.directory.name, failed_filename).exists())
