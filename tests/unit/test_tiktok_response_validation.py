'''
Unit tests for the per-endpoint TikTok response validators, the
typed exception they raise, and the classifier mapping. All fixtures
are synthetic.
'''

import asyncio
import unittest
from redis import exceptions as redis_exceptions
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.tiktok.tiktok_camoufox_api import CamoufoxTikTokApi
from scrape_exchange.tiktok.tiktok_error_classification import (
    TikTokLocalError,
    classify_tiktok_error,
)
from scrape_exchange.tiktok.tiktok_metrics import API_CALL_TOTAL
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    TikTokResponseValidationError,
    check_response,
    raise_for_outcome,
    validate_item_list,
    validate_user_detail,
    validate_video_detail,
)

from tools import tt_creator_scrape as creator_tool
from tools import tt_video_scrape as video_tool

OK: ResponseOutcome = ResponseOutcome.OK
EMPTY: ResponseOutcome = ResponseOutcome.VALID_EMPTY
HTTP: ResponseOutcome = ResponseOutcome.HTTP_ERROR
SOFT: ResponseOutcome = ResponseOutcome.SOFT_BLOCK
FINAL: ResponseOutcome = ResponseOutcome.FINAL
BAD: ResponseOutcome = ResponseOutcome.MALFORMED


def _user(status: int | None = None, user: dict | None = None) -> dict:
    detail: dict = {
        'userInfo': {
            'user': {'id': '1', 'uniqueId': 'someone'} if user is None
            else user,
            'stats': {},
        },
    }
    if status is not None:
        detail['statusCode'] = status
    return detail


class TestUserDetail(unittest.TestCase):

    def test_ok(self) -> None:
        self.assertEqual(validate_user_detail(200, _user(0)), OK)
        self.assertEqual(validate_user_detail(None, _user()), OK)

    def test_http_error(self) -> None:
        for status in (403, 429, 500, 302):
            with self.subTest(status=status):
                self.assertEqual(
                    validate_user_detail(status, _user()), HTTP,
                )

    def test_soft_block_empty_body(self) -> None:
        self.assertEqual(validate_user_detail(200, None), SOFT)
        self.assertEqual(validate_user_detail(200, {}), SOFT)

    def test_soft_block_empty_user(self) -> None:
        self.assertEqual(
            validate_user_detail(200, _user(0, user={})), SOFT,
        )

    def test_restricted_account_status(self) -> None:
        self.assertEqual(
            validate_user_detail(200, {'statusCode': 209002}),
            ResponseOutcome.RESTRICTED,
        )

    def test_final_account_statuses(self) -> None:
        for code in (10221, 10202):
            with self.subTest(code=code):
                self.assertEqual(
                    validate_user_detail(
                        200, {'statusCode': code, 'statusMsg': ''},
                    ),
                    FINAL,
                )
                self.assertEqual(
                    validate_user_detail(
                        200, {'status_code': code, 'userInfo': {}},
                    ),
                    FINAL,
                )

    def test_unknown_status_is_malformed(self) -> None:
        for code in (10201, 102210, 1):
            with self.subTest(code=code):
                self.assertEqual(
                    validate_user_detail(200, _user(code)), BAD,
                )

    def test_missing_user_info_is_malformed(self) -> None:
        self.assertEqual(
            validate_user_detail(200, {'statusCode': 0, 'x': 1}), BAD,
        )
        self.assertEqual(
            validate_user_detail(200, {'userInfo': 'nope'}), BAD,
        )


class TestItemList(unittest.TestCase):

    def test_ok(self) -> None:
        self.assertEqual(
            validate_item_list(200, {'itemList': [{'id': '1'}]}), OK,
        )

    def test_valid_empty(self) -> None:
        self.assertEqual(
            validate_item_list(
                200, {'itemList': [], 'hasMore': False, 'statusCode': 0},
            ),
            EMPTY,
        )

    def test_empty_list_with_more_is_malformed(self) -> None:
        self.assertEqual(
            validate_item_list(
                200, {'itemList': [], 'hasMore': True},
            ),
            BAD,
        )

    def test_http_error(self) -> None:
        self.assertEqual(validate_item_list(429, {'itemList': []}), HTTP)

    def test_soft_block(self) -> None:
        self.assertEqual(validate_item_list(200, None), SOFT)
        self.assertEqual(validate_item_list(200, {}), SOFT)

    def test_no_final_codes(self) -> None:
        for code in (10221, 10202, 209002, 5):
            with self.subTest(code=code):
                self.assertEqual(
                    validate_item_list(
                        200, {'itemList': [], 'statusCode': code},
                    ),
                    BAD,
                )

    def test_missing_item_list_is_malformed(self) -> None:
        self.assertEqual(validate_item_list(200, {'hasMore': False}), BAD)
        self.assertEqual(
            validate_item_list(200, {'itemList': 'x'}), BAD,
        )


class TestVideoDetail(unittest.TestCase):

    def _item(self) -> dict:
        return {'id': '7', 'author': {'uniqueId': 'someone'}}

    def test_ok_shapes(self) -> None:
        for body in (
            {'itemInfo': {'itemStruct': self._item()}},
            {'itemStruct': self._item()},
            self._item(),
        ):
            with self.subTest(body=sorted(body)):
                self.assertEqual(validate_video_detail(200, body), OK)

    def test_http_error(self) -> None:
        self.assertEqual(validate_video_detail(404, self._item()), HTTP)

    def test_soft_block(self) -> None:
        self.assertEqual(validate_video_detail(200, None), SOFT)
        self.assertEqual(validate_video_detail(200, {}), SOFT)

    def test_unknown_status_is_malformed(self) -> None:
        self.assertEqual(
            validate_video_detail(
                200, {'statusCode': 10204, 'itemInfo': {}},
            ),
            BAD,
        )

    def test_no_item_is_malformed(self) -> None:
        self.assertEqual(
            validate_video_detail(200, {'itemInfo': {}}), BAD,
        )
        self.assertEqual(
            validate_video_detail(200, {'foo': 'bar'}), BAD,
        )


class TestRaiseAndClassify(unittest.TestCase):

    def test_ok_and_valid_empty_do_not_raise(self) -> None:
        raise_for_outcome(OK, 'user_detail', 200)
        raise_for_outcome(EMPTY, 'item_list', 200)

    def test_other_outcomes_raise_typed_error(self) -> None:
        for outcome in (HTTP, SOFT, FINAL, BAD):
            with self.subTest(outcome=outcome):
                with self.assertRaises(
                    TikTokResponseValidationError,
                ) as ctx:
                    raise_for_outcome(outcome, 'item_list', 500)
                self.assertEqual(ctx.exception.outcome, outcome)
                self.assertEqual(ctx.exception.endpoint, 'item_list')

    def test_check_response_returns_outcome_or_raises(self) -> None:
        self.assertEqual(
            check_response('item_list', 200, {'itemList': []}), EMPTY,
        )
        with self.assertRaises(TikTokResponseValidationError):
            check_response('user_detail', 200, None)

    def test_message_has_no_body(self) -> None:
        exc: TikTokResponseValidationError
        with self.assertRaises(TikTokResponseValidationError) as ctx:
            check_response(
                'video_detail', 200, {'statusMsg': 'SECRET-BODY'},
            )
        exc = ctx.exception
        self.assertNotIn('SECRET-BODY', str(exc))

    def _reason(
        self, outcome: ResponseOutcome, status: int | None = None,
    ) -> str:
        try:
            raise_for_outcome(outcome, 'user_detail', status)
        except TikTokResponseValidationError as exc:
            return classify_tiktok_error(exc)
        raise AssertionError('did not raise')

    def test_mapping(self) -> None:
        self.assertEqual(self._reason(SOFT, 200), 'rate_limit')
        self.assertEqual(self._reason(HTTP, 429), 'rate_limit')
        self.assertEqual(self._reason(HTTP, 403), 'rate_limit')
        self.assertEqual(self._reason(HTTP, 500), 'transient')
        self.assertEqual(self._reason(HTTP, None), 'transient')
        self.assertEqual(self._reason(FINAL, 200), 'unavailable')
        self.assertEqual(self._reason(BAD, 200), 'transient')

    def test_isinstance_beats_substring_table(self) -> None:
        exc: TikTokResponseValidationError = (
            TikTokResponseValidationError(
                'captcha rate limit', outcome=BAD,
                endpoint='user_detail',
            )
        )
        self.assertEqual(classify_tiktok_error(exc), 'transient')

    def test_catch_all_patterns_are_gone(self) -> None:
        for text in (
            "'user'", "'id'", "status=0 missing='user'",
            "status=none missing='id'",
        ):
            with self.subTest(text=text):
                self.assertEqual(
                    classify_tiktok_error(KeyError(text)), 'other',
                )

    def test_local_error(self) -> None:
        exc: TikTokLocalError = TikTokLocalError('disk full')
        self.assertEqual(classify_tiktok_error(exc), 'local')


def _api_with_page(side_effect: list[Any]) -> CamoufoxTikTokApi:
    api: CamoufoxTikTokApi = CamoufoxTikTokApi()
    session: MagicMock = MagicMock()
    session.page = MagicMock()
    session.page.evaluate = AsyncMock(side_effect=side_effect)
    api.sessions = [session]
    return api


class TestRunFetchScriptStatus(unittest.IsolatedAsyncioTestCase):

    async def test_status_is_stored_and_body_returned(self) -> None:
        api: CamoufoxTikTokApi = _api_with_page(
            [True, None, '200\x01{"itemList": []}'],
        )
        body: Any = await api.run_fetch_script(
            'https://www.tiktok.com/api/post/item_list/',
            headers={}, session_index=0,
        )
        self.assertEqual(body, '{"itemList": []}')
        self.assertEqual(api.last_http_status, 200)

    async def test_status_none_when_unreadable(self) -> None:
        api: CamoufoxTikTokApi = _api_with_page(
            [True, None, '{"itemList": []}'],
        )
        await api.run_fetch_script(
            'https://www.tiktok.com/api/post/item_list/',
            headers={}, session_index=0,
        )
        self.assertIsNone(api.last_http_status)

    async def test_status_kept_when_body_is_blocked(self) -> None:
        api: CamoufoxTikTokApi = _api_with_page(
            [True, None, '200\x01'],
        )
        with self.assertRaises(RuntimeError):
            await api.run_fetch_script(
                'https://www.tiktok.com/api/post/item_list/',
                headers={}, session_index=0,
            )
        self.assertEqual(api.last_http_status, 200)


# ------------------------------------------------------------------
# Wiring in the scrapers
# ------------------------------------------------------------------

def _count(endpoint: str, outcome: str) -> float:
    return API_CALL_TOTAL.labels(
        platform='tiktok',
        scraper='tiktok_creator',
        endpoint=endpoint,
        outcome=outcome,
        worker_id='0',
    )._value.get()


class _Resp:
    def __init__(self, url: str, text: str, status: int | None) -> None:
        self.url: str = url
        self.text = AsyncMock(return_value=text)
        self.request: MagicMock = MagicMock()
        self.request.timing = None
        if status is not None:
            self.status: int = status


class TestPageCaptureValidation(unittest.IsolatedAsyncioTestCase):

    async def _emit(
        self, text: str, status: int | None,
    ) -> dict[str, list[dict]]:
        handlers: list[Any] = []
        page: MagicMock = MagicMock()
        page.on = lambda event, handler: handlers.append(handler)
        captured: dict[str, list[dict]]
        captured, _ = creator_tool._install_page_capture(
            page, 'tiktok_creator', '0',
        )
        handlers[0](_Resp(
            'https://www.tiktok.com/api/post/item_list/?x=1',
            text, status,
        ))
        await asyncio.sleep(0.01)
        return captured

    async def test_ok_is_success_and_captured(self) -> None:
        before: float = _count('user_videos', 'success')
        captured = await self._emit('{"itemList": [{"id": "1"}]}', 200)
        self.assertEqual(len(captured['videos']), 1)
        self.assertEqual(_count('user_videos', 'success') - before, 1)

    async def test_valid_empty_is_success(self) -> None:
        before: float = _count('user_videos', 'success')
        captured = await self._emit('{"itemList": []}', 200)
        self.assertEqual(len(captured['videos']), 1)
        self.assertEqual(_count('user_videos', 'success') - before, 1)

    async def test_empty_body_is_rate_limit_not_success(self) -> None:
        ok: float = _count('user_videos', 'success')
        rl: float = _count('user_videos', 'rate_limit')
        captured = await self._emit('', 200)
        self.assertEqual(captured['videos'], [])
        self.assertEqual(_count('user_videos', 'success'), ok)
        self.assertEqual(_count('user_videos', 'rate_limit') - rl, 1)

    async def test_http_error_statuses(self) -> None:
        for status, reason in ((429, 'rate_limit'), (500, 'transient')):
            with self.subTest(status=status):
                before: float = _count('user_videos', reason)
                captured = await self._emit('{"itemList": []}', status)
                self.assertEqual(captured['videos'], [])
                self.assertEqual(
                    _count('user_videos', reason) - before, 1,
                )

    async def test_malformed_is_transient(self) -> None:
        before: float = _count('user_videos', 'transient')
        captured = await self._emit('{"hasMore": false}', 200)
        self.assertEqual(captured['videos'], [])
        self.assertEqual(_count('user_videos', 'transient') - before, 1)


class TestScrapeOneStatus(unittest.IsolatedAsyncioTestCase):

    async def test_navigation_status_reaches_validator(self) -> None:
        api: MagicMock = MagicMock()
        api.last_http_status = 500
        detail: dict = {
            'userInfo': {'user': {'uniqueId': 'someone', 'id': '1'}},
        }
        with patch.object(
            creator_tool, '_load_profile_page',
            AsyncMock(return_value=(detail, {})),
        ), self.assertRaises(
            creator_tool.TikTokProfileResponseError,
        ) as ctx:
            await creator_tool._scrape_one(api, 'someone', MagicMock())
        self.assertEqual(ctx.exception.outcome, HTTP)
        self.assertEqual(classify_tiktok_error(ctx.exception), 'transient')


class TestVideoPayload(unittest.IsolatedAsyncioTestCase):

    async def _fetch(self, info: Any) -> dict:
        api: MagicMock = MagicMock()
        video_obj: MagicMock = MagicMock()
        video_obj.info = info
        api.video = MagicMock(return_value=video_obj)
        return await video_tool._fetch_video_payload(
            api, '7000000000000000001',
        )

    async def test_empty_info_is_rate_limit(self) -> None:
        with self.assertRaises(TikTokResponseValidationError) as ctx:
            await self._fetch(AsyncMock(return_value=None))
        self.assertEqual(classify_tiktok_error(ctx.exception), 'rate_limit')

    async def test_library_keyerror_is_malformed_transient(self) -> None:
        with self.assertRaises(TikTokResponseValidationError) as ctx:
            await self._fetch(AsyncMock(side_effect=KeyError('id')))
        self.assertEqual(ctx.exception.outcome, BAD)
        self.assertEqual(classify_tiktok_error(ctx.exception), 'transient')

    async def test_no_item_is_malformed(self) -> None:
        with self.assertRaises(TikTokResponseValidationError) as ctx:
            await self._fetch(AsyncMock(return_value={'foo': 'bar'}))
        self.assertEqual(ctx.exception.outcome, BAD)

    async def test_write_failure_is_local(self) -> None:
        fm: MagicMock = MagicMock()
        fm.write_file = AsyncMock(side_effect=OSError('disk full'))
        item: dict = {
            'id': '7000000000000000001', 'author': {'uniqueId': 'a'},
        }
        with patch.object(
            video_tool, '_fetch_video_payload',
            AsyncMock(return_value=item),
        ), patch.object(
            video_tool.TikTokVideo, 'from_api',
            return_value=MagicMock(
                video_id='7000000000000000001', to_dict=lambda: {},
            ),
        ), self.assertRaises(TikTokLocalError) as ctx:
            await video_tool._scrape_to_disk(
                '7000000000000000001', api=MagicMock(), fm=fm,
            )
        self.assertEqual(classify_tiktok_error(ctx.exception), 'local')
        self.assertNotIn('disk full', str(ctx.exception))


class TestHttpFetcherMetrics(unittest.IsolatedAsyncioTestCase):

    async def test_success_only_after_validation(self) -> None:
        limiter: MagicMock = MagicMock()
        limiter.acquire = AsyncMock()
        fetcher: Any = creator_tool.HttpCreatorFetcher(limiter, '0')
        html: str = (
            '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__" '
            'type="application/json">{"__DEFAULT_SCOPE__": '
            '{"webapp.user-detail": {"userInfo": {"user": {}}}}}'
            '</script>'
        )
        fetcher._profile_html = AsyncMock(return_value=html)
        ok: float = _count('user_info', 'success')
        rl: float = _count('user_info', 'rate_limit')
        with self.assertRaises(creator_tool.TikTokProfileResponseError):
            await fetcher.scrape('http://p:1', 'someone', MagicMock())
        self.assertEqual(_count('user_info', 'success'), ok)
        self.assertEqual(_count('user_info', 'rate_limit') - rl, 1)


class TestFixes(unittest.IsolatedAsyncioTestCase):

    async def _fetch_counts(
        self, result: str, endpoint: str = 'user_info',
    ) -> tuple[Any, dict[str, float]]:
        api: CamoufoxTikTokApi = _api_with_page([True, None, result])
        api.set_metrics_context('tiktok_fix', 'w')

        def val(outcome: str) -> float:
            return API_CALL_TOTAL.labels(
                platform='tiktok', scraper='tiktok_fix',
                endpoint=endpoint, outcome=outcome, worker_id='w',
            )._value.get()

        before: dict[str, float] = {
            o: val(o) for o in ('success', 'rate_limit', 'transient')
        }
        try:
            await api.run_fetch_script(
                'https://www.tiktok.com/api/user/detail/',
                headers={}, session_index=0,
            )
        except Exception:
            pass
        delta: dict[str, float] = {
            o: val(o) - before[o] for o in before
        }
        return api, delta

    async def test_2xx_body_is_success(self) -> None:
        _, d = await self._fetch_counts('200\x01{"userInfo": {}}')
        self.assertEqual(d, {'success': 1, 'rate_limit': 0, 'transient': 0})

    async def test_2xx_empty_body_is_rate_limit(self) -> None:
        _, d = await self._fetch_counts('200\x01')
        self.assertEqual(d['rate_limit'], 1)
        self.assertEqual(d['success'], 0)

    async def test_403_is_rate_limit_500_is_transient(self) -> None:
        _, d = await self._fetch_counts('403\x01{"a": 1}')
        self.assertEqual(d['rate_limit'], 1)
        _, d = await self._fetch_counts('500\x01{"a": 1}')
        self.assertEqual(d['transient'], 1)
        self.assertEqual(d['success'], 0)

    async def test_missing_prefix_returned_unchanged(self) -> None:
        api: CamoufoxTikTokApi = _api_with_page(
            [True, None, '{"a": "200\x01x"}'],
        )
        body: Any = await api.run_fetch_script(
            'https://www.tiktok.com/api/user/detail/',
            headers={}, session_index=0,
        )
        self.assertEqual(body, '{"a": "200\x01x"}')
        self.assertIsNone(api.last_http_status)

    def test_split_status_never_raises(self) -> None:
        self.assertEqual(
            CamoufoxTikTokApi._split_status(None), (None, None),
        )
        self.assertEqual(
            CamoufoxTikTokApi._split_status(['x']), (None, ['x']),
        )
        self.assertEqual(
            CamoufoxTikTokApi._split_status('null\x01body'),
            (None, 'body'),
        )

    async def test_http_fetcher_statuses(self) -> None:
        import httpx
        for status, reason in ((403, 'rate_limit'), (500, 'transient')):
            with self.subTest(status=status):
                limiter: MagicMock = MagicMock()
                limiter.acquire = AsyncMock()
                fetcher: Any = creator_tool.HttpCreatorFetcher(
                    limiter, '0',
                )
                client: MagicMock = MagicMock()
                client.get = AsyncMock(
                    return_value=httpx.Response(status, text='x'),
                )
                fetcher._clients['http://p:1'] = client
                with self.assertRaises(
                    creator_tool.TikTokProfileHttpError,
                ) as ctx:
                    await fetcher.scrape(
                        'http://p:1', 'someone', MagicMock(),
                    )
                self.assertEqual(
                    classify_tiktok_error(ctx.exception), reason,
                )

    async def test_browser_403_is_rate_limit(self) -> None:
        api: MagicMock = MagicMock()
        api.last_http_status = 403
        with patch.object(
            creator_tool, '_load_profile_page',
            AsyncMock(return_value=({}, {})),
        ), self.assertRaises(
            creator_tool.TikTokProfileResponseError,
        ) as ctx:
            await creator_tool._scrape_one(api, 'someone', MagicMock())
        self.assertEqual(classify_tiktok_error(ctx.exception), 'rate_limit')

    async def test_local_error_retries_video_in_place(self) -> None:
        queue: MagicMock = MagicMock()
        queue.complete = AsyncMock()
        queue.mark = AsyncMock()
        queue.return_to_queue = AsyncMock()
        queue.bump_attempts = AsyncMock(return_value=1)
        pool: MagicMock = MagicMock()
        ctx: MagicMock = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=MagicMock())
        ctx.__aexit__ = AsyncMock(return_value=False)
        pool.session_for = MagicMock(return_value=ctx)
        settings: MagicMock = MagicMock()
        settings.video_transient_max_attempts = 2
        settings.video_transient_backoff_seconds = 0
        with patch.object(
            video_tool, '_scrape_to_disk',
            AsyncMock(side_effect=TikTokLocalError('x')),
        ):
            await video_tool._scrape_one_queued(
                '7000000000000000001', queue=queue, settings=settings,
                pool=pool, proxy='http://p:1', fm=MagicMock(),
            )
        self.assertEqual(queue.bump_attempts.await_count, 2)
        queue.mark.assert_not_awaited()
        queue.return_to_queue.assert_awaited_once_with(
            '7000000000000000001',
        )

    async def test_redis_error_from_queue_is_local(self) -> None:
        creator: Any = MagicMock()
        creator.follower_count = 1
        creator.username = 'someone'
        queue: MagicMock = MagicMock()
        queue.release = AsyncMock(
            side_effect=redis_exceptions.ConnectionError('redis down'),
        )
        queue.update_tier = AsyncMock()
        queue.forget_unavailable = AsyncMock()
        fetcher: MagicMock = MagicMock()
        fetcher.scrape = AsyncMock(return_value=creator)
        fm: MagicMock = MagicMock()
        fm.write_file = AsyncMock()
        creator.to_dict = lambda: {}
        creator.videos = []
        settings: MagicMock = MagicMock()
        settings.min_subs = 0
        with patch.object(
            creator_tool, '_persist_creator_identity', AsyncMock(),
        ), patch.object(
            creator_tool, '_handle_failure', AsyncMock(),
        ) as handle:
            await creator_tool._process_creator(
                'someone', 'http://p:1', fetcher, queue, None, fm,
                settings, '0', 'ip', MagicMock(),
            )
        exc: BaseException = handle.await_args.args[0]
        self.assertIsInstance(exc, TikTokLocalError)
        self.assertEqual(classify_tiktok_error(exc), 'local')
        self.assertNotIn('redis down', str(exc))


if __name__ == '__main__':
    unittest.main()
