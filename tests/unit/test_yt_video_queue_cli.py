'''Unit tests for tools.yt_video_queue.'''

import argparse
import os
import shutil
import signal
import tempfile
import unittest
from collections.abc import Callable
from datetime import date
from io import StringIO
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx2

from scrape_exchange.backlog_server_queue import (
    BacklogServerVideoScrapeQueue,
    TooOldScanPage,
)
from scrape_exchange.video_scrape_queue import (
    VideoScrapeQueueSettings,
    VideoState,
)
from tools.yt_video_queue import main_async


class TestDispatcherStub(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_unknown_command_exits_nonzero(
        self,
    ) -> None:
        with self.assertRaises(SystemExit) as ctx:
            await main_async(['no-such-command'])
        self.assertNotEqual(ctx.exception.code, 0)

    async def test_empty_argv_exits_nonzero(
        self,
    ) -> None:
        with self.assertRaises(SystemExit) as ctx:
            await main_async([])
        self.assertNotEqual(ctx.exception.code, 0)


class TestCount(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_total(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {
            VideoState.QUEUED: 10,
            VideoState.FAILED: 2,
            VideoState.UNAVAILABLE: 1,
            VideoState.REMOVED: 0,
        }
        from tools.yt_video_queue import cmd_count
        ns = argparse.Namespace(state=None)
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_count(ns, queue)
        self.assertEqual(rc, 0)
        self.assertIn('13', out.getvalue())

    async def test_by_state(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {
            VideoState.FAILED: 7,
        }
        from tools.yt_video_queue import cmd_count
        ns = argparse.Namespace(state='failed')
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_count(ns, queue)
        self.assertEqual(rc, 0)
        self.assertIn('7', out.getvalue())


class TestStats(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_lists_all_states(self) -> None:
        queue = AsyncMock()
        queue.count_by_state.return_value = {
            s: i for i, s in enumerate(VideoState)
        }
        from tools.yt_video_queue import cmd_stats
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_stats(
                argparse.Namespace(), queue,
            )
        self.assertEqual(rc, 0)
        for s in VideoState:
            self.assertIn(s.value, out.getvalue())


class TestShow(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_prints_meta(self) -> None:
        queue = AsyncMock()
        queue.get_meta.return_value = {
            'source': 'rss', 'state': 'queued',
        }
        from tools.yt_video_queue import cmd_show
        ns = argparse.Namespace(video_id='aaa')
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_show(ns, queue)
        self.assertEqual(rc, 0)
        self.assertIn('rss', out.getvalue())

    async def test_missing_returns_1(self) -> None:
        queue = AsyncMock()
        queue.get_meta.return_value = {}
        from tools.yt_video_queue import cmd_show
        ns = argparse.Namespace(video_id='nope')
        rc: int = await cmd_show(ns, queue)
        self.assertEqual(rc, 1)


def _stub_sources() -> object:
    '''A _ScrapedBeforeSources with no API source (so the filter
    passes every id the queue does not know through).'''
    from tools.yt_video_queue import _ScrapedBeforeSources
    return _ScrapedBeforeSources(
        exchange_client=None,
        warnings=[],
    )


class TestAdd(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_enqueues_each_id(self) -> None:
        queue = AsyncMock()
        queue.enqueue.side_effect = [True, False]
        queue.get_state.return_value = None
        from tools.yt_video_queue import cmd_add
        ns = argparse.Namespace(
            video_ids=['aaaaaaaaaaa', 'bbbbbbbbbbb'],
            source='cli',
            file=None,
            force=False,
            no_remote_check=True,
        )
        out = StringIO()
        stdin = StringIO('')
        stdin.isatty = lambda: True
        with patch('sys.stdout', out), patch(
            'sys.stdin', stdin,
        ), patch(
            'tools.yt_video_queue._build_sources',
            new=AsyncMock(return_value=_stub_sources()),
        ):
            rc: int = await cmd_add(ns, queue)
        self.assertEqual(rc, 0)
        self.assertEqual(
            queue.enqueue.await_count, 2,
        )
        self.assertIn(
            'add: processed=2 already_scraped=0 '
            '(uploaded=0 scraped=0 terminal=0 api=0) '
            'duplicates=1 added=1',
            out.getvalue(),
        )

    async def test_force_uses_force_enqueue(self) -> None:
        queue = AsyncMock()
        queue.force_enqueue.side_effect = [
            'added', 'revived', 'forced_pending',
        ]
        from tools.yt_video_queue import cmd_add
        ns = argparse.Namespace(
            video_ids=[
                'aaaaaaaaaaa', 'bbbbbbbbbbb', 'ccccccccccc',
            ],
            source='cli',
            file=None,
            force=True,
            no_remote_check=False,
        )
        out = StringIO()
        stdin = StringIO('')
        stdin.isatty = lambda: True
        with patch('sys.stdout', out), patch(
            'sys.stdin', stdin,
        ):
            rc: int = await cmd_add(ns, queue)
        self.assertEqual(rc, 0)
        self.assertEqual(queue.force_enqueue.await_count, 3)
        queue.enqueue.assert_not_called()
        value = out.getvalue()
        self.assertIn('processed=3', value)
        self.assertIn('added=1', value)
        self.assertIn('revived=1', value)
        self.assertIn('forced_pending=1', value)
        self.assertIn('(force)', value)


class TestRemove(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_marks_removed(self) -> None:
        queue = AsyncMock()
        from tools.yt_video_queue import cmd_remove
        ns = argparse.Namespace(
            video_ids=['aaa'], note='op',
        )
        rc: int = await cmd_remove(ns, queue)
        self.assertEqual(rc, 0)
        queue.mark.assert_awaited_once()
        kwargs = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'], VideoState.REMOVED,
        )


class TestRescrape(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_terminal_unmarks(self) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = (
            VideoState.FAILED
        )
        from tools.yt_video_queue import cmd_rescrape
        ns = argparse.Namespace(video_ids=['aaa'])
        rc: int = await cmd_rescrape(ns, queue)
        self.assertEqual(rc, 0)
        queue.unmark.assert_awaited_once_with('aaa')

    async def test_queued_returns_ok(self) -> None:
        queue = AsyncMock()
        queue.get_state.return_value = (
            VideoState.QUEUED
        )
        from tools.yt_video_queue import cmd_rescrape
        ns = argparse.Namespace(video_ids=['aaa'])
        rc: int = await cmd_rescrape(ns, queue)
        self.assertEqual(rc, 0)
        queue.unmark.assert_not_called()


class TestMarkUnmark(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_mark_failed(self) -> None:
        queue = AsyncMock()
        from tools.yt_video_queue import cmd_mark
        ns = argparse.Namespace(
            video_id='aaa', state='failed',
            note='op',
        )
        rc: int = await cmd_mark(ns, queue)
        self.assertEqual(rc, 0)
        queue.mark.assert_awaited_once()
        kwargs = queue.mark.await_args.kwargs
        self.assertEqual(
            kwargs['state'], VideoState.FAILED,
        )

    async def test_unknown_state_returns_2(
        self,
    ) -> None:
        queue = AsyncMock()
        from tools.yt_video_queue import cmd_mark
        ns = argparse.Namespace(
            video_id='aaa', state='bogus',
            note=None,
        )
        rc: int = await cmd_mark(ns, queue)
        self.assertEqual(rc, 2)
        queue.mark.assert_not_called()

    async def test_unmark(self) -> None:
        queue = AsyncMock()
        from tools.yt_video_queue import cmd_unmark
        ns = argparse.Namespace(video_id='aaa')
        rc: int = await cmd_unmark(ns, queue)
        self.assertEqual(rc, 0)
        queue.unmark.assert_awaited_once_with('aaa')


class TestImport(
    unittest.IsolatedAsyncioTestCase,
):

    async def _import(
        self,
        path: Path,
    ) -> tuple[int, AsyncMock, str]:
        from tools.yt_video_queue import cmd_import

        queue = AsyncMock()
        queue.enqueue.return_value = True
        queue.get_state.return_value = None
        ns = argparse.Namespace(
            file=str(path),
            source='migration',
            force=False,
            no_remote_check=True,
        )
        out = StringIO()
        with patch('sys.stdout', out), patch(
            'tools.yt_video_queue._build_sources',
            new=AsyncMock(return_value=_stub_sources()),
        ):
            rc: int = await cmd_import(ns, queue)
        return rc, queue, out.getvalue()

    async def test_imports_plain_text_file(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'videos.txt'
            path.write_text(
                'dQw4w9WgXcQ\ninvalid\naBcDeFgHiJk\n',
            )
            rc, queue, out = await self._import(path)
            self.assertEqual(rc, 0)
            self.assertEqual(queue.enqueue.await_count, 2)
            queue.enqueue.assert_any_await(
                'dQw4w9WgXcQ', source='migration',
            )
            queue.enqueue.assert_any_await(
                'aBcDeFgHiJk', source='migration',
            )
            self.assertIn('import: processed=2 ', out)
            self.assertTrue(path.exists())

    async def test_imports_first_csv_field(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'videos.csv'
            path.write_text(
                'dQw4w9WgXcQ,title one\n'
                '"aBcDeFgHiJk","title, two"\n',
            )
            rc, queue, _ = await self._import(path)
            self.assertEqual(rc, 0)
            self.assertEqual(queue.enqueue.await_count, 2)

    async def test_imports_video_id_from_jsonl(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / 'videos.jsonl'
            path.write_text(
                '{"video_id":"dQw4w9WgXcQ","title":"one"}\n'
                '{"video_id":"aBcDeFgHiJk"}\n'
                '{"other":"ignored"}\n',
            )
            rc, queue, out = await self._import(path)
            self.assertEqual(rc, 0)
            self.assertEqual(queue.enqueue.await_count, 2)
            self.assertIn('import: processed=2 ', out)

    async def test_import_requires_file_argument(
        self,
    ) -> None:
        with self.assertRaises(SystemExit) as ctx:
            await main_async(['import'])
        self.assertNotEqual(ctx.exception.code, 0)


class TestIngestSentinels(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_sweeps_invalid_and_not_found(
        self,
    ) -> None:
        queue = AsyncMock()
        td = tempfile.mkdtemp()
        try:
            for name in [
                'video-min-aaaaaaaaaaa.json.br.invalid',
                'video-min-bbbbbbbbbbb.json.br.not_found',
                'video-min-ccccccccccc.json.br.unresolved',
                # Normal output file is left alone:
                'video-min-ddddddddddd.json.br',
            ]:
                Path(os.path.join(td, name)).write_text('')
            from tools.yt_video_queue import (
                cmd_ingest_sentinels,
            )
            ns = argparse.Namespace(directory=td)
            rc: int = await cmd_ingest_sentinels(
                ns, queue,
            )
            self.assertEqual(rc, 0)
            self.assertEqual(
                queue.mark.await_count, 3,
            )
            for call in queue.mark.await_args_list:
                self.assertEqual(
                    call.kwargs['state'],
                    VideoState.FAILED,
                )
            remaining = set(os.listdir(td))
            self.assertIn(
                'video-min-ddddddddddd.json.br',
                remaining,
            )
            self.assertEqual(len(remaining), 1)
        finally:
            shutil.rmtree(td)


class TestSearch(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_default_fields(self) -> None:
        queue = AsyncMock()
        queue.search_meta.return_value = [
            'aaa', 'bbb',
        ]
        from tools.yt_video_queue import cmd_search
        ns = argparse.Namespace(
            pattern='*timeout*', by=None,
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_search(ns, queue)
        self.assertEqual(rc, 0)
        # search_meta called with default fields tuple
        queue.search_meta.assert_awaited_once()
        kwargs = queue.search_meta.await_args.kwargs
        self.assertEqual(
            kwargs['fields'],
            ('last_error', 'source'),
        )
        self.assertIn('aaa', out.getvalue())
        self.assertIn('bbb', out.getvalue())

    async def test_by_filters_field(self) -> None:
        queue = AsyncMock()
        queue.search_meta.return_value = []
        from tools.yt_video_queue import cmd_search
        ns = argparse.Namespace(
            pattern='rss', by='source',
        )
        out = StringIO()
        with patch('sys.stdout', out):
            rc: int = await cmd_search(ns, queue)
        self.assertEqual(rc, 0)
        queue.search_meta.assert_awaited_once()
        kwargs = queue.search_meta.await_args.kwargs
        self.assertEqual(
            kwargs['fields'], ('source',),
        )


def _http_404() -> httpx2.HTTPStatusError:
    request = httpx2.Request('GET', 'http://x/data')
    response = httpx2.Response(404, request=request)
    return httpx2.HTTPStatusError(
        '404', request=request, response=response,
    )


def _api_client(username: str | None = 'me') -> MagicMock:
    client = MagicMock()
    client.authenticated_username = username
    return client


class TestFilterAlreadyScraped(
    unittest.IsolatedAsyncioTestCase,
):

    def _queue(
        self, state: object = None,
        done: dict | None = None, uploaded: dict | None = None,
    ) -> AsyncMock:
        queue = AsyncMock()
        queue.get_state.return_value = state
        queue.done_many.return_value = done or {}
        queue.uploaded_many.return_value = uploaded or {}
        return queue

    async def test_uploaded_hit_short_circuits(
        self,
    ) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        queue = self._queue(
            done={'aaa': True}, uploaded={'aaa': True},
        )
        res = await _filter_already_scraped(
            ['aaa'],
            queue=queue,
            exchange_client=None,
            schema_version='0.0.2',
            remote_check=True,
        )
        self.assertEqual(res.survivors, [])
        self.assertEqual(res.already_scraped['uploaded'], 1)
        self.assertEqual(res.already_scraped['scraped'], 0)
        # Short-circuit: later sources not consulted.
        queue.get_state.assert_not_called()

    async def test_source_done_separates_uploaded_and_scraped(
        self,
    ) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        queue = self._queue(
            done={'aaa': True, 'bbb': True, 'ccc': False},
            uploaded={'aaa': True, 'bbb': False, 'ccc': False},
        )
        res = await _filter_already_scraped(
            ['aaa', 'bbb', 'ccc'],
            queue=queue,
            exchange_client=None,
            schema_version='0.0.2',
            remote_check=False,
        )
        self.assertEqual(res.survivors, ['ccc'])
        self.assertEqual(res.already_scraped['uploaded'], 1)
        self.assertEqual(res.already_scraped['scraped'], 1)

    async def test_done_lookup_skips_api_fallback(self) -> None:
        # The tool runs its own API source; the queue's fallback would
        # check every id a second time.
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        queue = self._queue()
        await _filter_already_scraped(
            ['aaa'],
            queue=queue,
            exchange_client=None,
            schema_version='0.0.2',
            remote_check=False,
        )
        self.assertEqual(
            queue.done_many.await_args.kwargs, {'api_fallback': False},
        )
        self.assertEqual(
            queue.uploaded_many.await_args.kwargs,
            {'api_fallback': False},
        )

    async def test_api_confirmed_ids_are_marked_uploaded(
        self,
    ) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        queue = self._queue(None)
        with patch(
            'tools.yt_video_queue.get_data_by_param', new=AsyncMock(),
        ):
            await _filter_already_scraped(
                ['aaa'],
                queue=queue,
                exchange_client=_api_client('me'),
                schema_version='0.0.2',
                remote_check=True,
            )
        queue.mark_uploaded.assert_awaited_once_with(['aaa'])

    async def test_api_404_marks_nothing(self) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        queue = self._queue(None)
        with patch(
            'tools.yt_video_queue.get_data_by_param',
            new=AsyncMock(side_effect=_http_404()),
        ):
            await _filter_already_scraped(
                ['aaa'],
                queue=queue,
                exchange_client=_api_client('me'),
                schema_version='0.0.2',
                remote_check=True,
            )
        queue.mark_uploaded.assert_not_awaited()

    async def test_terminal_state_counts_as_scraped(
        self,
    ) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        res = await _filter_already_scraped(
            ['aaa'],
            queue=self._queue(VideoState.FAILED),
            exchange_client=None,
            schema_version='0.0.2',
            remote_check=True,
        )
        self.assertEqual(res.survivors, [])
        self.assertEqual(res.already_scraped['terminal'], 1)

    async def test_queued_is_duplicate_not_scraped(
        self,
    ) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        res = await _filter_already_scraped(
            ['aaa'],
            queue=self._queue(VideoState.QUEUED),
            exchange_client=None,
            schema_version='0.0.2',
            remote_check=True,
        )
        self.assertEqual(res.survivors, [])
        self.assertEqual(res.duplicates, 1)
        self.assertEqual(res.already_scraped['terminal'], 0)

    async def test_api_200_scoped_to_uploader(self) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        g = AsyncMock()
        with patch(
            'tools.yt_video_queue.get_data_by_param', new=g,
        ):
            res = await _filter_already_scraped(
                ['aaa'],
                    queue=self._queue(None),
                exchange_client=_api_client('me'),
                schema_version='0.0.2',
                remote_check=True,
            )
        self.assertEqual(res.survivors, [])
        self.assertEqual(res.already_scraped['api'], 1)
        # Scoped to our uploader, not schema_owner.
        kwargs = g.await_args.kwargs
        self.assertEqual(kwargs['username'], 'me')
        self.assertEqual(kwargs['platform'], 'youtube')
        self.assertEqual(kwargs['entity'], 'video')

    async def test_api_404_is_survivor(self) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        g = AsyncMock(side_effect=_http_404())
        with patch(
            'tools.yt_video_queue.get_data_by_param', new=g,
        ):
            res = await _filter_already_scraped(
                ['aaa'],
                    queue=self._queue(None),
                exchange_client=_api_client('me'),
                schema_version='0.0.2',
                remote_check=True,
            )
        self.assertEqual(res.survivors, ['aaa'])
        self.assertEqual(res.already_scraped['api'], 0)

    async def test_api_error_fails_open(self) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        g = AsyncMock(side_effect=RuntimeError('boom'))
        with patch(
            'tools.yt_video_queue.get_data_by_param', new=g,
        ):
            res = await _filter_already_scraped(
                ['aaa'],
                    queue=self._queue(None),
                exchange_client=_api_client('me'),
                schema_version='0.0.2',
                remote_check=True,
            )
        self.assertEqual(res.survivors, ['aaa'])

    async def test_no_remote_check_skips_api(self) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        g = AsyncMock()
        with patch(
            'tools.yt_video_queue.get_data_by_param', new=g,
        ):
            res = await _filter_already_scraped(
                ['aaa'],
                    queue=self._queue(None),
                exchange_client=_api_client('me'),
                schema_version='0.0.2',
                remote_check=False,
            )
        self.assertEqual(res.survivors, ['aaa'])
        g.assert_not_awaited()

    async def test_uploaded_unavailable_fails_open(
        self,
    ) -> None:
        from tools.yt_video_queue import (
            _filter_already_scraped,
        )
        queue = self._queue(None)
        queue.done_many.side_effect = RuntimeError('server down')
        res = await _filter_already_scraped(
            ['aaa'],
            queue=queue,
            exchange_client=None,
            schema_version='0.0.2',
            remote_check=True,
        )
        self.assertEqual(res.survivors, ['aaa'])


class TestBacklogServerUnsupported(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_unsupported_command_exits_2(self) -> None:
        from scrape_exchange.backlog_server_queue import (
            BacklogServerUnsupported,
        )
        queue = AsyncMock()
        queue.search_meta.side_effect = BacklogServerUnsupported('x')
        err = StringIO()
        with patch(
            'tools.yt_video_queue.make_video_scrape_queue',
            return_value=queue,
        ), patch(
            'tools.yt_video_queue.redis_from_url',
            return_value=AsyncMock(),
        ), patch('sys.stderr', err):
            rc: int = await main_async(['search', 'abc'])
        self.assertEqual(rc, 2)
        self.assertIn(
            'search is not supported when BACKLOG_SERVER_DSN is set',
            err.getvalue(),
        )


class _NoRedis:
    '''Placeholder redis client; the fake queue never uses it.'''

    async def execute_command(self, *args: object) -> object:
        return None


class _RequeueQueue(BacklogServerVideoScrapeQueue):
    '''A backlog queue that answers from canned pages.'''

    def __init__(
        self,
        pages: list[TooOldScanPage],
        deltas: list[int] | None = None,
    ) -> None:
        super().__init__(  # type: ignore[arg-type]
            _NoRedis(), VideoScrapeQueueSettings(),
        )
        self._pages: list[TooOldScanPage] = list(pages)
        self._deltas: list[int] = list(deltas or [0])
        self.calls: list[tuple[str, int, int, bool, bool]] = []
        self.on_page: Callable[[], None] | None = None

    async def delta_entries(self) -> int:
        if len(self._deltas) > 1:
            return self._deltas.pop(0)
        return self._deltas[0]

    async def requeue_too_old_page(
        self, cursor: str, count: int, from_year: int, *,
        include_unknown: bool, dry_run: bool,
    ) -> TooOldScanPage:
        self.calls.append(
            (cursor, count, from_year, include_unknown, dry_run),
        )
        if self.on_page is not None:
            self.on_page()
        return self._pages.pop(0)


def _requeue_ns(**overrides: object) -> argparse.Namespace:
    values: dict[str, object] = {
        'from_year': 2015,
        'include_unknown': False,
        'dry_run': False,
        'cursor': '0',
        'batch_size': 200_000,
        'max_rate': 2_000_000,
        'max_delta': 8_000_000,
        'video_publish_cutoff': date(2015, 1, 1),
    }
    values.update(overrides)
    return argparse.Namespace(**values)


class TestRequeueTooOld(
    unittest.IsolatedAsyncioTestCase,
):

    async def _run(
        self,
        queue: _RequeueQueue,
        ns: argparse.Namespace,
        *,
        sleep: AsyncMock | None = None,
        signal_patch: Any = None,
    ) -> tuple[int, str, str]:
        from tools.yt_video_queue import cmd_requeue_too_old

        out = StringIO()
        err = StringIO()
        sleep_mock: AsyncMock = sleep or AsyncMock()
        patches: list[Any] = [
            patch('sys.stdout', out),
            patch('sys.stderr', err),
            patch(
                'tools.yt_video_queue.asyncio.sleep', new=sleep_mock,
            ),
        ]
        if signal_patch is not None:
            patches.append(patch(
                'tools.yt_video_queue.signal.signal', new=signal_patch,
            ))
        with patches[0], patches[1], patches[2]:
            if len(patches) == 4:
                with patches[3]:
                    rc: int = await cmd_requeue_too_old(ns, queue)
            else:
                rc = await cmd_requeue_too_old(ns, queue)
        return rc, out.getvalue(), err.getvalue()

    async def test_histogram_dry_run_never_refused(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([TooOldScanPage(
            '0', True, 100, {2001: 60, None: 40},
        )])
        out = StringIO()
        err = StringIO()
        with patch.dict(os.environ, {}, clear=True), patch(
            'tools.yt_video_queue.make_video_scrape_queue',
            return_value=queue,
        ), patch(
            'tools.yt_video_queue.redis_from_url',
            return_value=AsyncMock(),
        ), patch('sys.stdout', out), patch('sys.stderr', err), patch(
            'tools.yt_video_queue.asyncio.sleep', new=AsyncMock(),
        ):
            rc: int = await main_async([
                'requeue-too-old', '--dry-run',
                '--include-unknown', '--from-year', '0',
            ])
        self.assertEqual(rc, 0)
        self.assertIn(
            'video publish cutoff: 1970-01-01', err.getvalue(),
        )
        self.assertIn('unknown', out.getvalue())
        self.assertIn('total', out.getvalue())
        self.assertEqual(queue.calls, [(
            '0', 200_000, 0, True, True,
        )])

    async def test_cli_loops_until_done(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([
            TooOldScanPage('10', False, 5, {2019: 2}),
            TooOldScanPage('20', True, 3, {2019: 1, None: 1}),
        ])
        rc, out, _ = await self._run(queue, _requeue_ns())
        self.assertEqual(rc, 0)
        self.assertEqual([c[0] for c in queue.calls], ['0', '10'])
        self.assertIn('2019', out)
        self.assertIn('unknown', out)
        self.assertIn('total', out)
        # 2019: 2 + 1; unknown: 1; total 4.
        self.assertIn('3', out)
        self.assertIn('4', out)

    async def test_guard_refuses_year_before_cutoff(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([])
        rc, _, err = await self._run(
            queue,
            _requeue_ns(
                from_year=2014,
                video_publish_cutoff=date(2015, 3, 1),
            ),
        )
        self.assertEqual(rc, 2)
        self.assertIn('2015-03-01', err)
        self.assertEqual(queue.calls, [])

    async def test_guard_allows_equal_year(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([
            TooOldScanPage('0', True, 1, {2015: 1}),
        ])
        rc, _, _ = await self._run(
            queue,
            _requeue_ns(
                from_year=2015,
                video_publish_cutoff=date(2015, 3, 1),
            ),
        )
        self.assertEqual(rc, 0)
        self.assertEqual(queue.calls[0][2], 2015)

    async def test_guard_refuses_unknown_with_default_cutoff(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([])
        rc, _, err = await self._run(
            queue,
            _requeue_ns(
                from_year=None, include_unknown=True,
                video_publish_cutoff=date(1970, 1, 1),
            ),
        )
        self.assertEqual(rc, 2)
        self.assertIn('1970-01-01', err)
        self.assertEqual(queue.calls, [])

    async def test_guard_reads_env(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([
            TooOldScanPage('0', True, 0, {}),
        ])
        with patch.dict(
            os.environ,
            {'YOUTUBE_VIDEO_PUBLISH_CUTOFF': '2016-06-01'},
        ):
            rc, _, err = await self._run(
                queue,
                _requeue_ns(
                    from_year=2015, video_publish_cutoff=None,
                ),
            )
        self.assertEqual(rc, 2)
        self.assertIn('2016-06-01', err)
        self.assertEqual(queue.calls, [])

    async def test_guard_flag_overrides_env(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([])
        with patch.dict(
            os.environ,
            {'YOUTUBE_VIDEO_PUBLISH_CUTOFF': '2010-01-01'},
        ):
            rc, _, err = await self._run(
                queue,
                _requeue_ns(
                    from_year=2014,
                    video_publish_cutoff=date(2015, 3, 1),
                ),
            )
        self.assertEqual(rc, 2)
        self.assertIn('2015-03-01', err)
        self.assertNotIn('2010-01-01', err)

    async def test_waits_while_delta_high(self) -> None:
        sleep_mock: AsyncMock = AsyncMock()
        queue: _RequeueQueue = _RequeueQueue(
            [TooOldScanPage('0', True, 0, {})],
            deltas=[9_000_000, 1_000_000],
        )
        rc, _, _ = await self._run(
            queue, _requeue_ns(), sleep=sleep_mock,
        )
        self.assertEqual(rc, 0)
        delays: list[float] = [
            call.args[0] for call in sleep_mock.await_args_list
        ]
        self.assertIn(30.0, delays)

    async def test_cursor_resume_passed_through(self) -> None:
        cursor: str = '18446744073709551000'
        queue: _RequeueQueue = _RequeueQueue([
            TooOldScanPage('18446744073709551001', True, 0, {}),
        ])
        rc, _, _ = await self._run(
            queue, _requeue_ns(cursor=cursor),
        )
        self.assertEqual(rc, 0)
        self.assertEqual(queue.calls[0][0], cursor)
        self.assertEqual(queue.calls[0][1], 200_000)

    async def test_include_unknown_only_sends_9999(self) -> None:
        queue: _RequeueQueue = _RequeueQueue([
            TooOldScanPage('0', True, 1, {None: 1}),
        ])
        rc, _, _ = await self._run(
            queue,
            _requeue_ns(
                from_year=None, include_unknown=True,
                video_publish_cutoff=date(2015, 1, 1),
            ),
        )
        self.assertEqual(rc, 0)
        self.assertEqual(queue.calls[0][2], 9999)
        self.assertTrue(queue.calls[0][3])

    async def test_sigint_prints_resume_cursor(self) -> None:
        handlers: list[Any] = []

        def fake_signal(signum: int, handler: Any) -> Any:
            handlers.append(handler)
            return signal.SIG_DFL

        queue: _RequeueQueue = _RequeueQueue([
            TooOldScanPage('7', False, 4, {2019: 4}),
            TooOldScanPage('8', True, 1, {2019: 1}),
        ])

        def interrupt_page() -> None:
            handlers[0](signal.SIGINT, None)

        queue.on_page = interrupt_page
        rc, out, err = await self._run(
            queue, _requeue_ns(), signal_patch=fake_signal,
        )
        self.assertEqual(rc, 0)
        self.assertIn('2019', out)
        self.assertIn('resume with --cursor 7', err)
        self.assertEqual(len(queue.calls), 1)

    async def test_redis_backend_refused(self) -> None:
        queue = AsyncMock()
        out = StringIO()
        err = StringIO()
        from tools.yt_video_queue import cmd_requeue_too_old
        with patch('sys.stdout', out), patch('sys.stderr', err):
            rc: int = await cmd_requeue_too_old(_requeue_ns(), queue)
        self.assertEqual(rc, 2)
        self.assertEqual(
            err.getvalue(),
            'requeue-too-old requires backlog-server '
            '(BACKLOG_SERVER_DSN)\n',
        )

    async def test_sigint_during_delta_wait_stops(self) -> None:
        '''Ctrl-C while waiting for compaction ends the run without
        waiting for the delta to drop.'''
        handlers: list[Any] = []

        def fake_signal(signum: int, handler: Any) -> Any:
            handlers.append(handler)
            return signal.SIG_DFL

        waits: list[float] = []

        async def sleep(delay: float) -> None:
            waits.append(delay)
            if len(waits) == 1:
                handlers[0](signal.SIGINT, None)
            elif len(waits) > 3:
                raise RuntimeError('still waiting after Ctrl-C')

        queue: _RequeueQueue = _RequeueQueue(
            [TooOldScanPage('5', True, 1, {2019: 1})],
            deltas=[9_000_000],
        )
        rc, _, err = await self._run(
            queue, _requeue_ns(), sleep=AsyncMock(side_effect=sleep),
            signal_patch=fake_signal,
        )
        self.assertEqual(rc, 0)
        self.assertEqual(queue.calls, [])
        self.assertEqual(len(waits), 1)
        self.assertIn('resume with --cursor 0', err)


class TestRequeueTooOldArgs(unittest.TestCase):
    '''Bad --batch-size and --cursor values are rejected by argparse
    with a clear message, not sent to the server.'''

    def _parse(self, *args: str) -> argparse.Namespace:
        from tools.yt_video_queue import _build_parser
        return _build_parser().parse_args(['requeue-too-old', *args])

    def _rejected(self, *args: str) -> str:
        err = StringIO()
        with patch('sys.stderr', err), self.assertRaises(SystemExit):
            self._parse(*args)
        return err.getvalue()

    def test_batch_size_bounds(self) -> None:
        self.assertEqual(self._parse('--batch-size', '1').batch_size, 1)
        self.assertEqual(
            self._parse('--batch-size', '1000000').batch_size, 1_000_000,
        )
        for bad in ('0', '-5', '1000001', 'many'):
            self.assertIn('--batch-size', self._rejected(
                '--batch-size', bad,
            ))

    def test_cursor_must_be_u64(self) -> None:
        top: str = '18446744073709551615'
        self.assertEqual(self._parse('--cursor', top).cursor, top)
        self.assertEqual(self._parse('--cursor', '0').cursor, '0')
        for bad in ('abc', '-1', '1.5', '18446744073709551616', ''):
            self.assertIn('--cursor', self._rejected('--cursor', bad))



class TestRequeueCutoffEnvFile(unittest.TestCase):
    '''The shared .env carries every scraper setting; reading the
    cutoff from it must ignore the others instead of failing.'''

    def test_extra_env_file_keys_ignored(self) -> None:
        from tools.yt_video_queue import _CutoffSettings
        tmp: str = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp)
        env_file: Path = Path(tmp, '.env')
        env_file.write_text(
            'YOUTUBE_VIDEO_PUBLISH_CUTOFF=2012-01-01\n'
            'CHANNEL_MIN_SUBSCRIBERS=100\n'
            'BACKLOG_SERVER_DSN=redis://localhost:6390/0\n',
        )
        with patch.dict(os.environ, {}, clear=True):
            settings: _CutoffSettings = _CutoffSettings(
                _env_file=str(env_file),
            )
        self.assertEqual(settings.video_publish_cutoff, date(2012, 1, 1))

    def test_default_env_file_is_the_layer_tuple(self) -> None:
        from scrape_exchange.env_files import ENV_FILES
        from tools.yt_video_queue import _CutoffSettings
        self.assertEqual(
            _CutoffSettings.model_config['env_file'], ENV_FILES,
        )
        self.assertEqual(ENV_FILES[-1], '.env.host')
