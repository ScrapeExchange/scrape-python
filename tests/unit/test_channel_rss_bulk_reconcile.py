'''RSS channel files (``channel-rss-<channel_id>.json.br``) must be
reconciled against bulk results by their canonical channel id, the
id the API reports in ``platform_content_id``.'''

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from scrape_exchange.bulk_upload import (
    BulkResults,
    BulkUploadState,
    apply_bulk_results,
    list_bulk_states,
    resume_pending_bulk_uploads,
    write_bulk_state,
)
from scrape_exchange.file_management import (
    CHANNEL_FILE_PREFIX,
    AssetFileManagement,
)
from scrape_exchange.schema_validator import SchemaValidator
from tests.unit._bulk_upload_fakes import FakeBulkExchange
from tests.unit.test_scrape_upload import _settings as _upload_settings
from tools import scrape_upload


def _channel_descriptor() -> scrape_upload.AssetDescriptor:
    return scrape_upload.descriptor_for('youtube', 'channel')


class _StubFM:
    def __init__(self) -> None:
        self.uploaded: list[str] = []

    async def mark_uploaded(self, filename: str) -> None:
        self.uploaded.append(filename)


class TestChannelContentId(unittest.TestCase):

    def test_rss_file_yields_canonical_channel_id(self) -> None:
        self.assertEqual(
            scrape_upload.content_id_from_filename(
                'channel-rss-UCabc.json.br', _channel_descriptor(),
            ),
            'UCabc',
        )

    def test_full_channel_file_unchanged(self) -> None:
        self.assertEqual(
            scrape_upload.content_id_from_filename(
                'channel-UCabc.json.br', _channel_descriptor(),
            ),
            'UCabc',
        )

    def test_rss_prefix_does_not_join_prefix_rankings(self) -> None:
        '''Ranking channel-rss- below channel- would let the file
        manager clean up RSS files as superseded.'''
        self.assertEqual(
            _channel_descriptor().prefix_rankings,
            {'channel': [CHANNEL_FILE_PREFIX]},
        )

    def test_bulk_id_from_filename_is_canonical(self) -> None:
        context = MagicMock()
        context.descriptor = _channel_descriptor()
        kwargs = scrape_upload.AssetProcessor().bulk_kwargs(context)
        self.assertEqual(
            kwargs['id_from_filename']('channel-rss-UCabc.json.br'),
            'UCabc',
        )


class TestRssFailureReconcile(unittest.IsolatedAsyncioTestCase):

    async def test_failed_rss_record_is_matched_and_rest_salvaged(
        self,
    ) -> None:
        descriptor = _channel_descriptor()
        filenames: list[str] = [
            'channel-rss-UC1.json.br',
            'channel-rss-UC2.json.br',
            'channel-UC3.json.br',
        ]
        records: list[tuple[str, str]] = [
            (scrape_upload.content_id_from_filename(f, descriptor), f)
            for f in filenames
        ]
        fm = _StubFM()
        res = BulkResults(
            total=3, succeeded=2, failed=1, duplicate=0,
            failures=[{'platform_content_id': 'UC2',
                       'status': 'failed'}],
        )
        success, failed, missing, ids = await apply_bulk_results(
            records, res, fm, 'b', 'j',
        )
        self.assertEqual((success, failed, missing), (2, 1, 0))
        self.assertCountEqual(
            fm.uploaded,
            ['channel-rss-UC1.json.br', 'channel-UC3.json.br'],
        )
        self.assertEqual(ids, {'UC1', 'UC3'})

    async def test_failure_on_id_shared_by_two_files_keeps_batch(
        self,
    ) -> None:
        '''Two files for one channel in a batch cannot be told apart by
        platform_content_id: keep the whole batch for retry rather
        than mark the wrong file uploaded.'''
        records: list[tuple[str, str]] = [
            ('UC1', 'channel-UC1.json.br'),
            ('UC1', 'channel-rss-UC1.json.br'),
            ('UC2', 'channel-UC2.json.br'),
        ]
        fm = _StubFM()
        res = BulkResults(
            total=3, succeeded=2, failed=1, duplicate=0,
            failures=[{'platform_content_id': 'UC1',
                       'status': 'failed'}],
        )
        success, failed, missing, _ids = await apply_bulk_results(
            records, res, fm, 'b', 'j',
        )
        self.assertEqual((success, failed, missing), (0, 0, 3))
        self.assertEqual(fm.uploaded, [])


def _resp(status_code: int, body: dict | None = None) -> MagicMock:
    r = MagicMock()
    r.status_code = status_code
    r.json = MagicMock(return_value=body or {})
    r.text = ''
    return r


class TestResumeRewritesLegacyKeys(unittest.IsolatedAsyncioTestCase):

    async def test_resume_matches_failure_on_legacy_rss_key(
        self,
    ) -> None:
        '''State written before the fix keys RSS files as rss-<id>;
        resume re-derives the keys so the failure still matches.'''
        descriptor = _channel_descriptor()
        with tempfile.TemporaryDirectory() as base:
            fm = MagicMock()
            fm.base_dir = Path(base)
            fm.mark_uploaded = AsyncMock()
            await write_bulk_state(fm, BulkUploadState(
                job_id='legacy', batch_id='b', schema_owner='boinko',
                schema_version='0.0.2', platform='youtube',
                entity='channel', upload_filename='channels-legacy.jsonl',
                batch_records=[
                    ('rss-UC1', 'channel-rss-UC1.json.br'),
                    ('rss-UC2', 'channel-rss-UC2.json.br'),
                ],
                created_at=datetime.now(UTC).isoformat(),
            ))
            client = MagicMock()
            client.get = AsyncMock(side_effect=[
                _resp(200, {'status': 'completed'}),
                _resp(200, {
                    'total': 2, 'succeeded': 1, 'failed': 1,
                    'duplicate': 0,
                    'results': [{'platform_content_id': 'UC2',
                                 'status': 'failed'}],
                }),
            ])

            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=timedelta(hours=3),
                id_from_filename=lambda f: (
                    scrape_upload.content_id_from_filename(f, descriptor)
                ),
            )

            fm.mark_uploaded.assert_awaited_once_with(
                'channel-rss-UC1.json.br',
            )
            self.assertEqual(list_bulk_states(fm), [])


class TestCompanionsReconcile(unittest.IsolatedAsyncioTestCase):

    async def test_success_marks_companions_uploaded(self) -> None:
        fm = _StubFM()
        res = BulkResults(
            total=1, succeeded=1, failed=0, duplicate=0, failures=[],
        )
        await apply_bulk_results(
            [('UC1', 'channel-rss-UC1.json.br')], res, fm, 'b', 'j',
            companions={'channel-rss-UC1.json.br': ['channel-UC1.json.br']},
        )
        self.assertCountEqual(
            fm.uploaded,
            ['channel-rss-UC1.json.br', 'channel-UC1.json.br'],
        )

    async def test_failure_keeps_companions(self) -> None:
        fm = _StubFM()
        res = BulkResults(
            total=2, succeeded=1, failed=1, duplicate=0,
            failures=[{'platform_content_id': 'UC1',
                       'status': 'failed'}],
        )
        await apply_bulk_results(
            [('UC1', 'channel-rss-UC1.json.br'),
             ('UC2', 'channel-UC2.json.br')],
            res, fm, 'b', 'j',
            companions={'channel-rss-UC1.json.br': ['channel-UC1.json.br']},
        )
        self.assertEqual(fm.uploaded, ['channel-UC2.json.br'])

    def test_state_round_trips_companions(self) -> None:
        state = BulkUploadState(
            job_id='j', batch_id='b', schema_owner='o',
            schema_version='1', platform='youtube', entity='channel',
            upload_filename='u.jsonl',
            batch_records=[('UC1', 'channel-rss-UC1.json.br')],
            companions={'channel-rss-UC1.json.br': ['channel-UC1.json.br']},
        )
        self.assertEqual(
            BulkUploadState.from_dict(state.to_dict()), state,
        )

    def test_state_without_companions_loads(self) -> None:
        data: dict = BulkUploadState(
            job_id='j', batch_id='b', schema_owner='o',
            schema_version='1', platform='youtube', entity='channel',
            upload_filename='u.jsonl',
        ).to_dict()
        del data['companions']
        self.assertEqual(BulkUploadState.from_dict(data).companions, {})


def _merge_descriptor() -> scrape_upload.AssetDescriptor:
    return scrape_upload.AssetDescriptor(
        platform='example', entity='thing', prefixes=('asset-',),
        schema_owner='owner', schema_version='1.0.0',
        filename_prefix='assets', load_record=lambda data: dict(data),
        id_prefixes=('asset-rss-',),
    )


def _merge_settings(**overrides: object) -> SimpleNamespace:
    settings: SimpleNamespace = _upload_settings(
        scrape_upload_concurrency=4,
    )
    for key, value in overrides.items():
        setattr(settings, key, value)
    return settings


class TestDrainMergesSameIdFiles(unittest.IsolatedAsyncioTestCase):

    async def _drain(
        self, tmp: str, fake: FakeBulkExchange,
    ) -> AssetFileManagement:
        descriptor = _merge_descriptor()
        fm = AssetFileManagement(
            tmp, prefix_rankings=descriptor.prefix_rankings,
        )
        url: str = 'https://scrape.exchange/a'
        await fm.write_file(
            'asset-a.json.br',
            {'id': 'a', 'url': url, 'banner': 'b1', 'subs': 10},
        )
        await fm.write_file(
            'asset-rss-a.json.br', {'id': 'a', 'url': url, 'subs': 20},
        )
        await fm.write_file('asset-b.json.br', {'id': 'b', 'url': url})
        os.utime(fm.base_dir / 'asset-a.json.br', (1000, 1000))
        os.utime(fm.base_dir / 'asset-rss-a.json.br', (2000, 2000))
        target = scrape_upload.AssetUploadTarget(
            descriptor=descriptor, fm=fm,
            validator=SchemaValidator({
                'type': 'object', 'required': ['id', 'url'],
                'additionalProperties': True,
            }),
        )
        await asyncio.wait_for(
            scrape_upload.drain_targets_round_robin(
                settings=_merge_settings(), targets=[target],
                client=object(),
            ),
            5,
        )
        return fm

    async def test_one_merged_record_newest_values_win(self) -> None:
        fake = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            fm = await self._drain(tmp, fake)

            self.assertEqual(len(fake.posts), 1)
            _config, buf, records = fake.posts[0]
            self.assertCountEqual(records, [
                ('a', 'asset-rss-a.json.br'), ('b', 'asset-b.json.br'),
            ])
            lines: list[dict] = [
                json.loads(line) for line in buf.splitlines()
            ]
            merged: dict = next(r for r in lines if r['id'] == 'a')
            self.assertEqual(merged['subs'], 20)
            self.assertEqual(merged['banner'], 'b1')
            self.assertEqual(fake.post_companions[0], {
                'asset-rss-a.json.br': ['asset-a.json.br'],
            })
            self.assertEqual(
                sorted(p.name for p in fm.uploaded_dir.iterdir()),
                ['asset-a.json.br', 'asset-b.json.br',
                 'asset-rss-a.json.br'],
            )

    async def test_older_file_newer_values_win_regardless_of_name(
        self,
    ) -> None:
        '''When the full file is the newer one its values win.'''
        fake = FakeBulkExchange()
        with tempfile.TemporaryDirectory() as tmp, fake.patched():
            descriptor = _merge_descriptor()
            fm = AssetFileManagement(
                tmp, prefix_rankings=descriptor.prefix_rankings,
            )
            url: str = 'https://scrape.exchange/a'
            await fm.write_file(
                'asset-rss-a.json.br', {'id': 'a', 'url': url, 'subs': 5},
            )
            await fm.write_file(
                'asset-a.json.br', {'id': 'a', 'url': url, 'subs': 7},
            )
            os.utime(fm.base_dir / 'asset-rss-a.json.br', (1000, 1000))
            os.utime(fm.base_dir / 'asset-a.json.br', (2000, 2000))
            target = scrape_upload.AssetUploadTarget(
                descriptor=descriptor, fm=fm,
                validator=SchemaValidator({
                    'type': 'object', 'required': ['id', 'url'],
                    'additionalProperties': True,
                }),
            )
            await asyncio.wait_for(
                scrape_upload.drain_targets_round_robin(
                    settings=_merge_settings(), targets=[target],
                    client=object(),
                ),
                5,
            )
            _config, buf, records = fake.posts[0]
            self.assertEqual(records, [('a', 'asset-a.json.br')])
            self.assertEqual(json.loads(buf)['subs'], 7)


if __name__ == '__main__':
    unittest.main()
