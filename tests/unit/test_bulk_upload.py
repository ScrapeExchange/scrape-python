'''
Unit tests for the shared bulk-upload helpers in
``scrape_exchange.bulk_upload``. The reconciliation logic decides
which source files get moved to ``uploaded_dir``; bugs here
either lose data (mark a failed record as uploaded and delete the
file) or wedge the pipeline (never mark anything). These tests
cover the lookup paths and edge cases without hitting the API.

Also covers ``bulk_progress_ws_url`` (pure URL translation) and
``stream_bulk_job_progress`` (terminal-status detection over a
mocked WebSocket) so the WebSocket-driven progress channel has
matching coverage.
'''

import asyncio
import tempfile
import unittest
from datetime import datetime, timedelta, UTC
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import orjson
import websockets.exceptions
import websockets.frames

from prometheus_client import REGISTRY

from scrape_exchange.asset_files import FileIdentity
from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange import bulk_upload
from scrape_exchange.bulk_upload import (
    BULK_STATE_DIR_NAME,
    _poll_status_until_terminal,
    BulkResults,
    BulkUploadState,
    apply_bulk_results,
    bulk_progress_ws_url,
    delete_bulk_state,
    list_bulk_states,
    resume_pending_bulk_uploads,
    stream_bulk_job_progress,
    write_bulk_state,
)

_MAX_AGE: timedelta = timedelta(hours=3)


class TestApplyBulkResults(unittest.IsolatedAsyncioTestCase):

    async def test_success_by_content_id_marks_uploaded(self) -> None:
        '''A success result keyed by platform_content_id moves the
        matching source file to uploaded_dir.'''
        fm = AsyncMock()
        batch_records: list[tuple[str, str]] = [
            ('UCabc', 'channel-UCabc.json.br'),
            ('UCxyz', 'channel-UCxyz.json.br'),
        ]
        # Failures-only contract: empty failures + total==submitted
        # means both records succeeded.
        results: BulkResults = BulkResults(
            total=2, succeeded=2, failed=0, duplicate=0, failures=[],
        )
        success, failed, missing, success_ids = await apply_bulk_results(
            batch_records, results, fm, 'batch1', 'job123',
        )
        marked: list[str] = [
            call.args[0] for call in fm.mark_uploaded.call_args_list
        ]
        self.assertEqual(
            sorted(marked),
            ['channel-UCabc.json.br', 'channel-UCxyz.json.br'],
        )
        self.assertEqual((success, failed, missing), (2, 0, 0))
        self.assertEqual(success_ids, {'UCabc', 'UCxyz'})

    async def test_failed_records_left_for_retry(self) -> None:
        '''A failed record must not call mark_uploaded.'''
        fm = AsyncMock()
        batch_records: list[tuple[str, str]] = [
            ('UCabc', 'channel-UCabc.json.br'),
        ]
        results: BulkResults = BulkResults(
            total=1, succeeded=0, failed=1, duplicate=0,
            failures=[{
                'platform_content_id': 'UCabc',
                'status': 'failed',
                'reason': 'VALIDATION_ERROR: foo',
            }],
        )
        await apply_bulk_results(
            batch_records, results, fm, 'batch1', 'job123',
        )
        fm.mark_uploaded.assert_not_called()

    async def test_record_index_fallback(self) -> None:
        '''A failure keyed only by record_index leaves that slot's
        source file for retry and marks the other uploaded.'''
        fm = AsyncMock()
        batch_records: list[tuple[str, str]] = [
            ('UCabc', 'channel-UCabc.json.br'),
            ('UCxyz', 'channel-UCxyz.json.br'),
        ]
        results: BulkResults = BulkResults(
            total=2, succeeded=1, failed=1, duplicate=0,
            failures=[{'record_index': 1, 'status': 'failed'}],
        )
        await apply_bulk_results(
            batch_records, results, fm, 'batch1', 'job123',
        )
        # index 1 (UCxyz) failed -> left; index 0 (UCabc) uploaded.
        fm.mark_uploaded.assert_awaited_once_with(
            'channel-UCabc.json.br', expected=None,
        )

    async def test_incomplete_total_left_for_retry(self) -> None:
        '''When the server's total is less than the records we sent,
        the whole batch is left in base_dir — successes cannot be
        identified under the failures-only contract.'''
        fm = AsyncMock()
        batch_records: list[tuple[str, str]] = [
            ('UCabc', 'channel-UCabc.json.br'),
            ('UCxyz', 'channel-UCxyz.json.br'),
            ('UCmissing', 'channel-UCmissing.json.br'),
        ]
        # Server only accounted for 2 of the 3 submitted records.
        results: BulkResults = BulkResults(
            total=2, succeeded=2, failed=0, duplicate=0, failures=[],
        )
        success, failed, missing, _ = await apply_bulk_results(
            batch_records, results, fm, 'batch1', 'job123',
        )
        fm.mark_uploaded.assert_not_called()
        self.assertEqual((success, failed, missing), (0, 0, 3))

    async def test_unmatchable_failure_left_for_retry(self) -> None:
        '''A failure with no matching content_id and no record_index
        blocks salvage — the whole batch is left for retry.'''
        fm = AsyncMock()
        batch_records: list[tuple[str, str]] = [
            ('UCabc', 'channel-UCabc.json.br'),
        ]
        results: BulkResults = BulkResults(
            total=1, succeeded=0, failed=1, duplicate=0,
            failures=[{
                'platform_content_id': 'UCunknown',
                'status': 'failed',
            }],
        )
        await apply_bulk_results(
            batch_records, results, fm, 'batch1', 'job123',
        )
        fm.mark_uploaded.assert_not_called()

    async def test_mark_uploaded_oserror_does_not_propagate(
        self,
    ) -> None:
        '''If mark_uploaded raises OSError (e.g. disk full,
        cross-device move), the loop continues with the next
        record rather than aborting the whole batch.'''
        fm = AsyncMock()
        fm.mark_uploaded.side_effect = [
            OSError('disk full'), None,
        ]
        batch_records: list[tuple[str, str]] = [
            ('UCabc', 'channel-UCabc.json.br'),
            ('UCxyz', 'channel-UCxyz.json.br'),
        ]
        results: BulkResults = BulkResults(
            total=2, succeeded=2, failed=0, duplicate=0, failures=[],
        )
        await apply_bulk_results(
            batch_records, results, fm, 'batch1', 'job123',
        )
        # Both attempts were made even though the first raised.
        self.assertEqual(fm.mark_uploaded.await_count, 2)


class TestBulkProgressWsUrl(unittest.TestCase):

    def test_https_becomes_wss(self) -> None:
        url: str = bulk_progress_ws_url(
            'https://scrape.exchange', 'abcdef',
        )
        self.assertEqual(
            url,
            'wss://scrape.exchange/api/v1/bulk/progress/abcdef',
        )

    def test_http_becomes_ws(self) -> None:
        url: str = bulk_progress_ws_url(
            'http://localhost:8000', 'xyz123',
        )
        self.assertEqual(
            url, 'ws://localhost:8000/api/v1/bulk/progress/xyz123',
        )

    def test_unknown_scheme_passthrough(self) -> None:
        '''Custom or schemeless test fixtures are left alone.'''
        url: str = bulk_progress_ws_url(
            'ws://test.local', 'abcdef',
        )
        self.assertEqual(
            url, 'ws://test.local/api/v1/bulk/progress/abcdef',
        )


def _fake_client(
    auth: str | None = 'Bearer test-token',
) -> MagicMock:
    client = MagicMock()
    client.headers = {} if auth is None else {'Authorization': auth}
    return client


class _FakeWebSocket:
    '''Minimal async-context-manager + recv() mock.'''

    def __init__(self, messages: list[str | Exception]) -> None:
        self._messages: list[str | Exception] = list(messages)

    async def __aenter__(self) -> '_FakeWebSocket':
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def recv(self) -> str:
        if not self._messages:
            raise websockets.exceptions.ConnectionClosedOK(None, None)
        item: str | Exception = self._messages.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _status_resp(code: int, status: str = '') -> MagicMock:
    resp: MagicMock = MagicMock()
    resp.status_code = code
    resp.text = ''
    resp.json = MagicMock(return_value={'status': status})
    return resp


class TestStreamBulkJobProgress(unittest.IsolatedAsyncioTestCase):

    async def test_returns_true_on_completed_status(self) -> None:
        '''A message with status=completed is the terminal signal;
        the helper returns True so the caller proceeds to results.'''
        messages: list[str] = [
            orjson.dumps({
                'job_id': 'abcdef', 'status': 'pending',
            }).decode(),
            orjson.dumps({
                'job_id': 'abcdef', 'status': 'in_progress',
            }).decode(),
            orjson.dumps({
                'job_id': 'abcdef', 'status': 'completed',
            }).decode(),
        ]
        ws = _FakeWebSocket(messages)

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', _fake_client(), 30.0,
            )
        self.assertTrue(ok)

    async def test_returns_true_on_failed_status(self) -> None:
        '''status=failed is also terminal — the helper returns True
        so the caller still fetches per-record results.'''
        messages: list[str] = [
            orjson.dumps({
                'job_id': 'abcdef', 'status': 'failed',
            }).decode(),
        ]
        ws = _FakeWebSocket(messages)

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', _fake_client(), 30.0,
            )
        self.assertTrue(ok)

    async def test_returns_true_on_clean_close(self) -> None:
        '''ConnectionClosedOK (server code 1000) means "job already
        complete" — the caller should still proceed to fetch
        results, so the helper returns True.'''
        ws = _FakeWebSocket([])  # empty → recv raises ConnectionClosedOK

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', _fake_client(), 30.0,
            )
        self.assertTrue(ok)

    async def test_returns_false_on_error_close(self) -> None:
        '''An auth/ownership/not-found close (code 4xxx) is a real
        failure; the helper returns False and the caller leaves
        source files in base_dir for retry. No status poll.'''
        close: websockets.frames.Close = websockets.frames.Close(
            code=4404, reason='job not found',
        )
        err: websockets.exceptions.ConnectionClosedError = (
            websockets.exceptions.ConnectionClosedError(close, None)
        )
        ws = _FakeWebSocket([err])
        client: MagicMock = _fake_client()
        client.get = AsyncMock()

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', client, 30.0,
            )
        self.assertFalse(ok)
        client.get.assert_not_called()

    async def test_drop_without_close_frame_polls_status(self) -> None:
        '''A connection that drops without a close frame (API or proxy
        restart) leaves the job running server side: poll its status
        instead of orphaning the batch.'''
        err: websockets.exceptions.ConnectionClosedError = (
            websockets.exceptions.ConnectionClosedError(None, None)
        )
        ws = _FakeWebSocket([err])
        client: MagicMock = _fake_client()
        client.get = AsyncMock(return_value=_status_resp(200, 'completed'))

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', client, 30.0,
            )
        self.assertTrue(ok)
        client.get.assert_awaited_once()

    async def test_connect_failure_polls_status(self) -> None:
        '''A failed connect or handshake also falls back to polling.'''
        client: MagicMock = _fake_client()
        client.get = AsyncMock(return_value=_status_resp(200, 'completed'))

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            side_effect=OSError('connection refused'),
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', client, 30.0,
            )
        self.assertTrue(ok)
        client.get.assert_awaited_once()

    async def test_service_restart_close_polls_status_until_terminal(
        self,
    ) -> None:
        '''
        A 1012 (service_restart) close means a uvicorn worker on
        the API was recycled mid-stream, but the bulk job itself
        keeps running. The helper falls back to polling
        ``GET /api/v1/bulk?job_id=...`` and returns True once a
        terminal status is observed, so the caller can still apply
        per-record results instead of re-uploading the batch.
        '''
        close: websockets.frames.Close = websockets.frames.Close(
            code=1012, reason='service restart',
        )
        err: websockets.exceptions.ConnectionClosedError = (
            websockets.exceptions.ConnectionClosedError(close, None)
        )
        ws = _FakeWebSocket([err])

        status_resp = MagicMock()
        status_resp.status_code = 200
        status_resp.json = MagicMock(
            return_value={'status': 'completed'},
        )

        client: MagicMock = _fake_client()
        client.get = AsyncMock(return_value=status_resp)

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', client, 30.0,
            )
        self.assertTrue(ok)
        client.get.assert_awaited_once()

    async def test_returns_false_when_no_auth_header(self) -> None:
        '''If the ExchangeClient has no Authorization header, the
        WebSocket connection cannot be authenticated — bail without
        connecting.'''
        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
        ) as mock_connect:
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test',
                _fake_client(auth=None), 30.0,
            )
        self.assertFalse(ok)
        mock_connect.assert_not_called()

    async def test_non_json_messages_are_ignored(self) -> None:
        '''A garbled message must not abort the loop — the helper
        keeps reading until a terminal status arrives.'''
        messages: list[str] = [
            'not json at all',
            orjson.dumps({
                'job_id': 'abcdef', 'status': 'completed',
            }).decode(),
        ]
        ws = _FakeWebSocket(messages)

        with patch(
            'scrape_exchange.bulk_upload.websockets.connect',
            return_value=ws,
        ):
            ok: bool = await stream_bulk_job_progress(
                'abcdef', 'http://test', _fake_client(), 30.0,
            )
        self.assertTrue(ok)


class TestPollStatusUntilTerminal(unittest.IsolatedAsyncioTestCase):

    def _deadline(self, seconds: float) -> float:
        return asyncio.get_running_loop().time() + seconds

    async def test_retries_transient_failures_until_terminal(
        self,
    ) -> None:
        '''502, a transport error and 429 are retried; running status
        keeps polling; completed ends the poll.'''
        client: MagicMock = _fake_client()
        client.get = AsyncMock(side_effect=[
            _status_resp(502),
            OSError('connection reset'),
            _status_resp(429),
            _status_resp(200, 'in_progress'),
            _status_resp(200, 'completed'),
        ])
        with patch(
            'scrape_exchange.bulk_upload.asyncio.sleep',
            new_callable=AsyncMock,
        ) as sleep:
            ok: bool = await _poll_status_until_terminal(
                'abcdef', 'http://test', client, self._deadline(300),
            )
        self.assertTrue(ok)
        self.assertEqual(client.get.await_count, 5)
        delays: list[float] = [
            call.args[0] for call in sleep.await_args_list
        ]
        # Backoff doubles per consecutive failure, resets on success.
        self.assertEqual(delays, [4.0, 8.0, 16.0, 2.0])

    async def test_backoff_is_capped(self) -> None:
        client: MagicMock = _fake_client()
        client.get = AsyncMock(
            side_effect=[_status_resp(503)] * 6
            + [_status_resp(200, 'failed')],
        )
        with patch(
            'scrape_exchange.bulk_upload.asyncio.sleep',
            new_callable=AsyncMock,
        ) as sleep:
            ok: bool = await _poll_status_until_terminal(
                'abcdef', 'http://test', client, self._deadline(300),
            )
        self.assertTrue(ok)
        self.assertEqual(
            max(call.args[0] for call in sleep.await_args_list), 30.0,
        )

    async def test_non_retryable_status_gives_up(self) -> None:
        '''404 means the job is unknown: stop at once.'''
        client: MagicMock = _fake_client()
        client.get = AsyncMock(return_value=_status_resp(404))
        ok: bool = await _poll_status_until_terminal(
            'abcdef', 'http://test', client, self._deadline(300),
        )
        self.assertFalse(ok)
        client.get.assert_awaited_once()

    async def test_past_deadline_returns_false(self) -> None:
        client: MagicMock = _fake_client()
        client.get = AsyncMock()
        ok: bool = await _poll_status_until_terminal(
            'abcdef', 'http://test', client, self._deadline(-1),
        )
        self.assertFalse(ok)
        client.get.assert_not_called()


def _fake_state(job_id: str = 'abc123') -> BulkUploadState:
    return BulkUploadState(
        job_id=job_id,
        batch_id='deadbeef',
        schema_owner='boinko',
        schema_version='0.0.2',
        platform='youtube',
        entity='channel',
        upload_filename=f'channels-{job_id}.jsonl',
        batch_records=[
            ('UCabc', 'channel-UCabc.json.br'),
            ('UCxyz', 'channel-UCxyz.json.br'),
        ],
        created_at=datetime.now(UTC).isoformat(),
        identities={
            'channel-UCabc.json.br': FileIdentity(1, 2, 3, 4),
            'channel-UCxyz.json.br': FileIdentity(1, 5, 6, 2**63),
        },
    )


def _fake_fm(base_dir: Path) -> MagicMock:
    fm = MagicMock()
    fm.base_dir = base_dir
    fm.mark_uploaded = AsyncMock()
    return fm


class TestBulkUploadStatePersistence(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_state_round_trip_keeps_identities(self) -> None:
        '''A written state file can be loaded back identically.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            state: BulkUploadState = _fake_state('jobaaa')
            await write_bulk_state(fm, state)

            state_dir: Path = Path(base) / BULK_STATE_DIR_NAME
            self.assertTrue(state_dir.is_dir())
            self.assertTrue(
                (state_dir / 'jobaaa.json').is_file(),
            )

            loaded: list[BulkUploadState] = list_bulk_states(fm)
            self.assertEqual(len(loaded), 1)
            self.assertEqual(loaded[0], state)

    async def test_delete_removes_file(self) -> None:
        '''delete_bulk_state removes the matching state file.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            state: BulkUploadState = _fake_state('jobzzz')
            await write_bulk_state(fm, state)
            self.assertEqual(len(list_bulk_states(fm)), 1)

            await delete_bulk_state(fm, 'jobzzz')

            self.assertEqual(list_bulk_states(fm), [])

    async def test_delete_missing_is_no_op(self) -> None:
        '''Deleting a non-existent state file does not raise.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            await delete_bulk_state(fm, 'nope')  # must not raise

    def test_corrupt_file_dropped_silently(self) -> None:
        '''A malformed state file is removed and skipped on load.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            state_dir: Path = Path(base) / BULK_STATE_DIR_NAME
            state_dir.mkdir()
            bad: Path = state_dir / 'bad.json'
            bad.write_bytes(b'{not valid json')

            loaded: list[BulkUploadState] = list_bulk_states(fm)

            self.assertEqual(loaded, [])
            self.assertFalse(bad.exists())

    def test_list_no_directory_returns_empty(self) -> None:
        '''Missing .bulk directory yields an empty list.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            self.assertEqual(list_bulk_states(fm), [])


def _resp(status_code: int, body: dict | None = None) -> MagicMock:
    r = MagicMock()
    r.status_code = status_code
    r.json = MagicMock(return_value=body or {})
    r.text = ''
    return r


class TestResumePendingBulkUploads(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_no_state_files_is_no_op(self) -> None:
        '''Empty .bulk dir → resume returns without API calls.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            client = MagicMock()
            client.get = AsyncMock()
            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=_MAX_AGE,
            )
            client.get.assert_not_called()

    async def test_state_older_than_max_age_is_deleted(
        self,
    ) -> None:
        '''Accepted jobs older than max_age are abandoned, not re-polled.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            stale: BulkUploadState = _fake_state('stale')
            stale.created_at = (
                datetime.now(UTC) - timedelta(hours=4)
            ).isoformat()
            await write_bulk_state(fm, stale)
            client = MagicMock()
            client.get = AsyncMock()

            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=_MAX_AGE,
            )

            client.get.assert_not_called()
            self.assertEqual(list_bulk_states(fm), [])

    async def test_404_deletes_state(self) -> None:
        '''API 404 on the job → state file is deleted.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            await write_bulk_state(fm, _fake_state('orphan'))
            client = MagicMock()
            client.get = AsyncMock(return_value=_resp(404))

            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=_MAX_AGE,
            )

            client.get.assert_awaited_once()
            self.assertEqual(list_bulk_states(fm), [])

    async def test_terminal_status_reconciles_and_deletes(
        self,
    ) -> None:
        '''
        API returns ``completed`` → fetch results, apply them,
        delete state file.
        '''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            await write_bulk_state(fm, _fake_state('done'))
            # _fake_state submits 2 records; both succeed (empty
            # failures list, total == submitted) under ADR-0008.
            client = MagicMock()
            client.get = AsyncMock(side_effect=[
                _resp(200, {'status': 'completed'}),
                _resp(200, {
                    'total': 2, 'succeeded': 2, 'failed': 0,
                    'duplicate': 0, 'results': [],
                }),
            ])

            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=_MAX_AGE,
            )

            self.assertEqual(client.get.await_count, 2)
            fm.mark_uploaded.assert_any_await(
                'channel-UCabc.json.br',
                expected=FileIdentity(1, 2, 3, 4),
            )
            fm.mark_uploaded.assert_any_await(
                'channel-UCxyz.json.br',
                expected=FileIdentity(1, 5, 6, 2**63),
            )
            self.assertEqual(list_bulk_states(fm), [])

    async def test_resume_of_old_state_releases_files(self) -> None:
        with tempfile.TemporaryDirectory() as base:
            fm: AssetFileManagement = AssetFileManagement(base)
            names: list[str] = [
                'channel-UCabc.json.br', 'channel-UCxyz.json.br',
            ]
            for name in names:
                await fm.write_file(name, {'v': 1})
            data: dict = _fake_state('old').to_dict()
            del data['identities']
            path: Path = Path(base) / BULK_STATE_DIR_NAME / 'old.json'
            path.parent.mkdir()
            path.write_bytes(orjson.dumps(data))
            client = MagicMock()
            client.get = AsyncMock()

            await resume_pending_bulk_uploads(
                fm, client, 'http://test', max_age=_MAX_AGE,
            )

            client.get.assert_not_called()
            self.assertFalse(path.exists())
            self.assertCountEqual(fm.list_base(suffix='.json.br'), names)

    async def test_resume_uses_stored_ids(self) -> None:
        with tempfile.TemporaryDirectory() as base:
            fm: AssetFileManagement = AssetFileManagement(base)
            names: list[str] = [
                'tiktok-creator-alex.json.br',
                'tiktok-creator-bo.json.br',
            ]
            state: BulkUploadState = _fake_state('tt')
            state.platform, state.entity = 'tiktok', 'creator'
            state.batch_records = [
                ('MS4alex', names[0]), ('MS4bo', names[1]),
            ]
            state.identities = {
                name: await fm.write_file(name, {'v': 1})
                for name in names
            }
            await write_bulk_state(fm, state)
            client = MagicMock()
            client.get = AsyncMock(side_effect=[
                _resp(200, {'status': 'completed'}),
                _resp(200, {
                    'total': 2, 'succeeded': 1, 'failed': 1,
                    'duplicate': 0,
                    'results': [{
                        'platform_content_id': 'MS4bo',
                        'status': 'failed', 'retryable': False,
                        'error_class': 'MALFORMED_RECORD',
                    }],
                }),
            ])

            await resume_pending_bulk_uploads(
                fm, client, 'http://test', max_age=_MAX_AGE,
            )

            self.assertEqual(fm.list_uploaded(), [names[0]])
            self.assertTrue((fm.rejected_dir / names[1]).exists())
            self.assertEqual(list_bulk_states(fm), [])

    async def test_replaced_file_stays_pending_after_restart(
        self,
    ) -> None:
        primary: str = 'channel-rss-UC1.json.br'
        companion: str = 'channel-UC1.json.br'
        replaced: str
        for replaced in (primary, companion):
            with (
                self.subTest(replaced=replaced),
                tempfile.TemporaryDirectory() as base,
            ):
                fm: AssetFileManagement = AssetFileManagement(base)
                identities: dict[str, FileIdentity] = {
                    name: await fm.write_file(name, {'v': 'old'})
                    for name in (companion, primary)
                }
                response: MagicMock = _resp(201, {'job_id': 'job'})
                client = MagicMock()
                client.post = AsyncMock(return_value=response)
                await bulk_upload.post_bulk_batch(
                    b'{}', [('UC1', primary)], schema_owner='boinko',
                    schema_version='0.0.2', platform='youtube',
                    entity='channel', exchange_url='http://test',
                    client=client, fm=fm, filename_prefix='channels',
                    companions={primary: [companion]},
                    identities=identities,
                )
                await fm.write_file(replaced, {'v': 'newer'})
                client.get = AsyncMock(side_effect=[
                    _resp(200, {'status': 'completed'}),
                    _resp(200, {
                        'total': 1, 'succeeded': 1, 'failed': 0,
                        'duplicate': 0, 'results': [],
                    }),
                ])
                restarted: AssetFileManagement = AssetFileManagement(base)

                await resume_pending_bulk_uploads(
                    restarted, client, 'http://test', max_age=_MAX_AGE,
                )

                self.assertEqual(
                    restarted.list_base(suffix='.json.br'), [replaced],
                )
                self.assertEqual(
                    await restarted.read_file(replaced), {'v': 'newer'},
                )
                self.assertEqual(restarted.list_uploaded(), [
                    companion if replaced == primary else primary,
                ])

    async def test_non_200_non_404_leaves_state(self) -> None:
        '''Server-side hiccups → state file kept for next start.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            await write_bulk_state(fm, _fake_state('hiccup'))
            client = MagicMock()
            client.get = AsyncMock(return_value=_resp(503))

            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=_MAX_AGE,
            )

            self.assertEqual(len(list_bulk_states(fm)), 1)

    async def test_transport_failure_leaves_state(self) -> None:
        '''Transport-level error during status fetch → keep state.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            await write_bulk_state(fm, _fake_state('netfail'))
            client = MagicMock()
            client.get = AsyncMock(side_effect=RuntimeError('boom'))

            await resume_pending_bulk_uploads(
                fm, client, 'http://test',
                max_age=_MAX_AGE,
            )

            self.assertEqual(len(list_bulk_states(fm)), 1)

    async def test_pending_poll_touches_watchdog_work(
        self,
    ) -> None:
        '''Intentional resume polling must not look like a hang.'''
        with tempfile.TemporaryDirectory() as base:
            fm = _fake_fm(Path(base))
            fresh: BulkUploadState = _fake_state('pending')
            fresh.created_at = datetime.now(UTC).isoformat()
            await write_bulk_state(fm, fresh)
            client = MagicMock()
            client.get = AsyncMock(return_value=_resp(
                200, {'status': 'running'},
            ))
            touch = MagicMock()

            with patch(
                'scrape_exchange.bulk_upload._touch_watchdog_work',
                touch,
            ):
                await resume_pending_bulk_uploads(
                    fm, client, 'http://test',
                    max_age=_MAX_AGE,
                    poll_timeout_seconds=0.0,
                )

            touch.assert_called()
            self.assertEqual(len(list_bulk_states(fm)), 1)


class ReplacedFileTest(unittest.IsolatedAsyncioTestCase):
    '''A file written after its batch was built was never uploaded.'''

    PRIMARY: str = 'channel-rss-UC1.json.br'
    COMPANION: str = 'channel-UC1.json.br'

    def setUp(self) -> None:
        tmp: tempfile.TemporaryDirectory = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.fm: AssetFileManagement = AssetFileManagement(tmp.name)

    async def _write(self) -> dict[str, FileIdentity]:
        return {
            name: await self.fm.write_file(name, {'v': 'old'})
            for name in (self.COMPANION, self.PRIMARY)
        }

    async def _apply(
        self, identities: dict[str, FileIdentity],
        failures: list[dict] | None = None,
    ) -> tuple[int, int, int, set[str]]:
        failed: int = len(failures or [])
        return await apply_bulk_results(
            [('UC1', self.PRIMARY)],
            BulkResults(
                total=1, succeeded=1 - failed, failed=failed,
                duplicate=0, failures=failures or [],
            ),
            self.fm, 'b', 'j', platform='youtube', entity='channel',
            companions={self.PRIMARY: [self.COMPANION]},
            identities=identities,
        )

    @staticmethod
    def _conflicts() -> float:
        return REGISTRY.get_sample_value('asset_file_conflicts_total', {
            'platform': 'youtube', 'entity': 'channel', 'stage': 'result',
        }) or 0.0

    async def test_replaced_file_stays_pending_after_success(
        self,
    ) -> None:
        replaced: str
        for replaced in (self.PRIMARY, self.COMPANION):
            with self.subTest(replaced=replaced):
                identities: dict[str, FileIdentity] = await self._write()
                await self.fm.write_file(replaced, {'v': 'newer'})
                before: float = self._conflicts()
                self.assertEqual(
                    await self._apply(identities), (1, 0, 0, {'UC1'}),
                )
                self.assertEqual(
                    self.fm.list_base(suffix='.json.br'), [replaced],
                )
                self.assertEqual(
                    await self.fm.read_file(replaced), {'v': 'newer'},
                )
                self.assertEqual(self._conflicts() - before, 1)

    async def test_vanished_file_counts_as_success(self) -> None:
        identities: dict[str, FileIdentity] = await self._write()
        await self.fm.delete(self.PRIMARY)
        self.assertEqual(
            await self._apply(identities), (1, 0, 0, {'UC1'}),
        )

    async def test_file_without_identity_is_left_in_place(self) -> None:
        identities: dict[str, FileIdentity] = await self._write()
        del identities[self.COMPANION]
        with self.assertLogs(level='WARNING'):
            await self._apply(identities)
        self.assertEqual(
            self.fm.list_base(suffix='.json.br'), [self.COMPANION],
        )

    async def test_replaced_file_stays_pending_after_rejection(
        self,
    ) -> None:
        identities: dict[str, FileIdentity] = await self._write()
        await self.fm.write_file(self.PRIMARY, {'v': 'newer'})
        await self._apply(identities, [{
            'platform_content_id': 'UC1', 'status': 'failed',
            'retryable': False, 'error_class': 'MALFORMED_RECORD',
        }])
        self.assertEqual(
            await self.fm.read_file(self.PRIMARY), {'v': 'newer'},
        )
        self.assertEqual(list(self.fm.rejected_dir.iterdir()), [])


class RejectedRecordsTest(unittest.IsolatedAsyncioTestCase):
    '''A record the server will never accept leaves the retry loop.'''

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.base: str = self._tmp.name
        self.fm: AssetFileManagement = AssetFileManagement(self.base)
        self.names: list[str] = [
            'channel-alpha.json.br', 'channel-bravo.json.br',
        ]
        name: str
        for name in self.names:
            (Path(self.base) / name).write_bytes(b'payload')

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _counter(self, error_class: str) -> float:
        value: float | None = REGISTRY.get_sample_value(
            'uploads_rejected_total',
            {'platform': 'youtube', 'entity': 'channel',
             'error_class': error_class},
        )
        return value if value is not None else 0.0

    def _results(self, failures: list[dict]) -> BulkResults:
        return BulkResults(
            total=2, succeeded=2 - len(failures),
            failed=len(failures), duplicate=0, failures=failures,
        )

    async def _apply(self, failures: list[dict]) -> tuple:
        return await apply_bulk_results(
            [('alpha', self.names[0]), ('bravo', self.names[1])],
            self._results(failures), self.fm, 'b', 'j',
            platform='youtube', entity='channel',
        )

    async def test_permanent_failure_is_rejected(self) -> None:
        before: float = self._counter('INVALID_PLATFORM_CREATOR_ID')
        await self._apply([{
            'platform_content_id': 'alpha',
            'status': 'failed',
            'reason': 'INVALID_PLATFORM_CREATOR_ID',
            'retryable': False,
            'error_class': 'INVALID_PLATFORM_CREATOR_ID',
        }])

        rejected: Path = self.fm.rejected_dir / self.names[0]
        self.assertTrue(rejected.exists())
        self.assertFalse((Path(self.base) / self.names[0]).exists())
        self.assertTrue(
            (self.fm.rejected_dir / f'{self.names[0]}.reason.json')
            .exists(),
        )
        self.assertEqual(
            self._counter('INVALID_PLATFORM_CREATOR_ID') - before, 1.0)
        # The clean record was still marked uploaded.
        self.assertTrue((self.fm.uploaded_dir / self.names[1]).exists())

    async def test_retryable_and_missing_stay_for_retry(self) -> None:
        await self._apply([
            {
                'platform_content_id': 'alpha',
                'status': 'failed',
                'reason': 'service unavailable',
                'retryable': True,
                'error_class': 'SERVICE_UNAVAILABLE',
            },
            {
                'platform_content_id': 'bravo',
                'status': 'failed',
                'reason': 'old server',
            },
        ])

        self.assertEqual(list(self.fm.rejected_dir.iterdir()), [])
        self.assertTrue((Path(self.base) / self.names[0]).exists())
        self.assertTrue((Path(self.base) / self.names[1]).exists())

    async def test_two_entries_for_one_file(self) -> None:
        mixed: list[dict] = [
            {'platform_content_id': 'alpha', 'status': 'failed',
             'retryable': True, 'error_class': 'SERVICE_UNAVAILABLE'},
            {'platform_content_id': 'alpha', 'status': 'failed',
             'retryable': False, 'error_class': 'MALFORMED_RECORD'},
        ]
        await self._apply(mixed)
        self.assertTrue((Path(self.base) / self.names[0]).exists())
        self.assertEqual(list(self.fm.rejected_dir.iterdir()), [])

    async def test_two_entries_for_one_file_never_reconcile(self) -> None:
        # The completeness guard compares the number of failure ENTRIES
        # with the number of failed records, so two entries naming one
        # file leave the batch unreconciled: nothing is rejected on an
        # ambiguous list, which is the safe side.
        both: list[dict] = [
            {'platform_content_id': 'alpha', 'status': 'failed',
             'reason': 'x', 'retryable': False,
             'error_class': 'MALFORMED_RECORD'},
            {'platform_content_id': 'alpha', 'status': 'failed',
             'reason': 'y', 'retryable': False,
             'error_class': 'MALFORMED_RECORD'},
        ]
        await self._apply(both)
        self.assertEqual(list(self.fm.rejected_dir.iterdir()), [])
        self.assertTrue((Path(self.base) / self.names[0]).exists())

    async def test_one_counter_series_per_error_class(self) -> None:
        before: float = self._counter('INVALID_REQUEST_MODEL')
        await self._apply([
            {'platform_content_id': 'alpha', 'status': 'failed',
             'reason': 'INVALID_REQUEST_MODEL: field x',
             'retryable': False,
             'error_class': 'INVALID_REQUEST_MODEL'},
            {'platform_content_id': 'bravo', 'status': 'failed',
             'reason': 'INVALID_REQUEST_MODEL: field y',
             'retryable': False,
             'error_class': 'INVALID_REQUEST_MODEL'},
        ])
        self.assertEqual(
            self._counter('INVALID_REQUEST_MODEL') - before, 2.0)

    async def test_unreconciled_batch_rejects_nothing(self) -> None:
        results: BulkResults = BulkResults(
            total=99, succeeded=0, failed=1, duplicate=0,
            failures=[{
                'platform_content_id': 'alpha', 'status': 'failed',
                'retryable': False,
                'error_class': 'INVALID_PLATFORM_CREATOR_ID',
            }],
        )
        await apply_bulk_results(
            [('alpha', self.names[0]), ('bravo', self.names[1])],
            results, self.fm, 'b', 'j',
        )
        self.assertEqual(list(self.fm.rejected_dir.iterdir()), [])
        self.assertTrue((Path(self.base) / self.names[0]).exists())


class TestFinalizeDuplicate(unittest.IsolatedAsyncioTestCase):
    '''The completed outcome carries the batch's duplicate count, so
    the uploader can publish it (design 5.2).'''

    async def test_completed_outcome_carries_duplicate(self) -> None:
        results: BulkResults = BulkResults(
            total=2, succeeded=1, failed=0, duplicate=1, failures=[],
        )
        with (
            patch.object(
                bulk_upload, 'stream_bulk_job_progress',
                AsyncMock(return_value=True),
            ),
            patch.object(
                bulk_upload, 'fetch_settled_bulk_results',
                AsyncMock(return_value=results),
            ),
            patch.object(
                bulk_upload, 'apply_bulk_results',
                AsyncMock(return_value=(2, 0, 0, {'a', 'b'})),
            ),
            patch.object(bulk_upload, 'delete_bulk_state', AsyncMock()),
        ):
            outcome: bulk_upload.BulkBatchOutcome = (
                await bulk_upload.finalize_bulk_batch(
                    'job',
                    'batch',
                    [('a', 'a.json.br'), ('b', 'b.json.br')],
                    exchange_url='http://localhost:6390',
                    client=MagicMock(),
                    fm=MagicMock(),
                    progress_timeout_seconds=0.0,
                )
            )
        self.assertEqual(outcome.status, 'completed')
        self.assertEqual(outcome.duplicate, 1)

    async def test_progress_failure_has_no_duplicate(self) -> None:
        outcome: bulk_upload.BulkBatchOutcome = (
            bulk_upload.BulkBatchOutcome(
                status='progress_failed', job_id='j',
                success=0, failed=0, missing=0,
            )
        )
        self.assertEqual(outcome.duplicate, 0)


if __name__ == '__main__':
    unittest.main()
