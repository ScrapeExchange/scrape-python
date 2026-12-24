'''
Unit tests: TikTokApi's own exceptions from ``Video.info()`` reach the
real classifier as typed validation errors, so HTTP blocks are
rate limits and bad page states are transient.
'''

import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from TikTokApi.exceptions import InvalidResponseException

from scrape_exchange.tiktok import classify_tiktok_error
from scrape_exchange.tiktok.tiktok_response_validation import (
    ResponseOutcome,
    TikTokResponseValidationError,
)
from scrape_exchange.video_scrape_queue import VideoState
from tests.unit.test_tt_video_rate_limit_defer import (
    VIDEO_ID,
    _queue,
    _settings,
)
from tools import tt_video_scrape as tool

_RAW_BODY: str = 'SECRET-PAGE-BODY'


def _invalid(code: int, structure: bool = False) -> InvalidResponseException:
    message: str = (
        'TikTok returned an invalid response structure.' if structure
        else 'TikTok returned an invalid response.'
    )
    return InvalidResponseException(_RAW_BODY, message, error_code=code)


def _api(exc: BaseException) -> MagicMock:
    video_obj: MagicMock = MagicMock()
    video_obj.info = AsyncMock(side_effect=exc)
    api: MagicMock = MagicMock()
    api.video = MagicMock(return_value=video_obj)
    return api


class _SessionCtx:
    def __init__(self, api: MagicMock) -> None:
        self._api: MagicMock = api

    async def __aenter__(self) -> MagicMock:
        return self._api

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _pool(exc: BaseException) -> MagicMock:
    pool: MagicMock = MagicMock()
    pool.session_for = MagicMock(
        side_effect=lambda proxy: _SessionCtx(_api(exc)),
    )
    return pool


class TestFetchMapsTikTokApiErrors(unittest.IsolatedAsyncioTestCase):

    async def _raised(
        self, exc: BaseException,
    ) -> TikTokResponseValidationError:
        with self.assertRaises(TikTokResponseValidationError) as ctx:
            await tool._fetch_video_payload(_api(exc), VIDEO_ID)
        return ctx.exception

    async def test_http_block_codes_are_rate_limit(self) -> None:
        code: int
        for code in (403, 429):
            err: TikTokResponseValidationError = await self._raised(
                _invalid(code),
            )
            self.assertEqual(err.outcome, ResponseOutcome.HTTP_ERROR)
            self.assertEqual(err.http_status, code)
            self.assertEqual(classify_tiktok_error(err), 'rate_limit')

    async def test_other_http_codes_are_transient(self) -> None:
        code: int
        for code in (500, 503, 404):
            err: TikTokResponseValidationError = await self._raised(
                _invalid(code),
            )
            self.assertEqual(err.outcome, ResponseOutcome.HTTP_ERROR)
            self.assertEqual(classify_tiktok_error(err), 'transient')

    async def test_bad_page_state_is_malformed(self) -> None:
        err: TikTokResponseValidationError = await self._raised(
            _invalid(200, structure=True),
        )
        self.assertEqual(err.outcome, ResponseOutcome.MALFORMED)
        self.assertIsNone(err.http_status)
        self.assertEqual(classify_tiktok_error(err), 'transient')

    async def test_message_holds_no_body(self) -> None:
        err: TikTokResponseValidationError = await self._raised(
            _invalid(429),
        )
        self.assertNotIn(_RAW_BODY, str(err))


class TestQueueActionForTikTokApiErrors(
    unittest.IsolatedAsyncioTestCase,
):

    async def _run(
        self,
        exc: BaseException,
        queue: MagicMock,
        enabled: bool,
        deferrer: tool.RateLimitDeferrer | None = None,
    ) -> None:
        with patch.object(tool.asyncio, 'sleep', new=AsyncMock()):
            await tool._scrape_one_queued(
                VIDEO_ID,
                queue=queue,
                settings=_settings(enabled=enabled),
                pool=_pool(exc),
                proxy='http://p:8080',
                fm=MagicMock(),
                deferrer=deferrer,
            )

    async def test_429_deferred_on_backlog(self) -> None:
        queue: MagicMock = _queue(True)
        await self._run(_invalid(429), queue, enabled=True)
        queue.mark.assert_not_awaited()
        queue.bump_attempts.assert_not_awaited()

    async def test_403_deferred_on_redis(self) -> None:
        queue: MagicMock = _queue(False)
        deferrer: tool.RateLimitDeferrer = tool.RateLimitDeferrer(
            queue, 1800,
        )
        await self._run(_invalid(403), queue, True, deferrer)
        queue.mark.assert_not_awaited()
        self.assertEqual(deferrer.held(), 1)

    async def test_429_retried_in_place_when_defer_off(self) -> None:
        queue: MagicMock = _queue(True)
        await self._run(_invalid(429), queue, enabled=False)
        self.assertEqual(queue.bump_attempts.await_count, 3)
        queue.mark.assert_awaited_once()
        self.assertEqual(
            queue.mark.await_args.kwargs['state'], VideoState.FAILED,
        )
        self.assertIn(
            'rate_limit', queue.mark.await_args.kwargs['last_error'],
        )

    async def test_500_retried_then_failed(self) -> None:
        queue: MagicMock = _queue(True)
        await self._run(_invalid(500), queue, enabled=True)
        self.assertEqual(queue.bump_attempts.await_count, 3)
        self.assertEqual(
            queue.mark.await_args.kwargs['state'], VideoState.FAILED,
        )
        self.assertIn(
            'transient', queue.mark.await_args.kwargs['last_error'],
        )

    async def test_bad_page_state_retried_then_failed(self) -> None:
        queue: MagicMock = _queue(True)
        await self._run(
            _invalid(200, structure=True), queue, enabled=True,
        )
        self.assertEqual(queue.bump_attempts.await_count, 3)
        self.assertEqual(
            queue.mark.await_args.kwargs['state'], VideoState.FAILED,
        )


if __name__ == '__main__':
    unittest.main()
