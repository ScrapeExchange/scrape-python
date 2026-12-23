'''
Unit tests for scrape_exchange.tiktok.tiktok_session_probe: the probe
outcome mapping, the target walk and the per-scraper probe factories.
Probe targets are synthetic.
'''

import os
import unittest
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.tiktok.tiktok_response_validation import (
    ENDPOINT_VIDEO_DETAIL,
    ResponseOutcome,
    TikTokResponseValidationError,
)
from scrape_exchange.tiktok.tiktok_session_probe import (
    ProbeOutcome,
    make_creator_session_probe,
    make_video_session_probe,
    probe_outcome_from_exception,
    probe_outcome_from_response,
)
from scrape_exchange.tiktok.settings import TikTokScraperSettings

_LOGGER_PATH: str = 'scrape_exchange.tiktok.tiktok_session_probe._LOGGER'

_USER_OK: dict[str, Any] = {
    'statusCode': 0,
    'userInfo': {'user': {'uniqueId': 'probe_user_a'}},
}
_USER_GONE: dict[str, Any] = {'statusCode': 10202}
_USER_EMPTY: dict[str, Any] = {
    'statusCode': 0, 'userInfo': {'user': {}},
}


def _profile_loader(
    details: dict[str, dict[str, Any]], status: int | None = 200,
) -> AsyncMock:
    '''A fake ``_load_profile_page`` that returns the detail for the
    username it is given and sets ``api.last_http_status``.'''

    async def _load(
        api: Any, username: str,
    ) -> tuple[dict, dict[str, list[dict]]]:
        api.last_http_status = status
        return details[username], {'videos': []}

    return AsyncMock(side_effect=_load)


class TestOutcomeMapping(unittest.TestCase):

    def test_response_outcomes(self) -> None:
        self.assertEqual(
            probe_outcome_from_response(ResponseOutcome.OK),
            ProbeOutcome.OK,
        )
        self.assertEqual(
            probe_outcome_from_response(ResponseOutcome.VALID_EMPTY),
            ProbeOutcome.OK,
        )
        self.assertEqual(
            probe_outcome_from_response(ResponseOutcome.FINAL),
            ProbeOutcome.TARGET_GONE,
        )
        for outcome in (
            ResponseOutcome.HTTP_ERROR,
            ResponseOutcome.SOFT_BLOCK,
            ResponseOutcome.MALFORMED,
        ):
            self.assertEqual(
                probe_outcome_from_response(outcome),
                ProbeOutcome.FAILED,
            )

    def test_exception_outcomes(self) -> None:
        gone: TikTokResponseValidationError = (
            TikTokResponseValidationError(
                'gone', outcome=ResponseOutcome.FINAL,
                endpoint=ENDPOINT_VIDEO_DETAIL,
            )
        )
        blocked: TikTokResponseValidationError = (
            TikTokResponseValidationError(
                'blocked', outcome=ResponseOutcome.SOFT_BLOCK,
                endpoint=ENDPOINT_VIDEO_DETAIL,
            )
        )
        self.assertEqual(
            probe_outcome_from_exception(gone), ProbeOutcome.TARGET_GONE,
        )
        self.assertEqual(
            probe_outcome_from_exception(blocked), ProbeOutcome.FAILED,
        )
        self.assertEqual(
            probe_outcome_from_exception(RuntimeError('boom')),
            ProbeOutcome.FAILED,
        )


class TestCreatorProbe(unittest.IsolatedAsyncioTestCase):

    async def test_ok_profile_is_ok(self) -> None:
        loader: AsyncMock = _profile_loader({'probe_user_a': _USER_OK})
        probe = make_creator_session_probe(
            True, ['probe_user_a'], loader,
        )
        self.assertIsNotNone(probe)
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.OK)

    async def test_soft_blocked_profile_fails(self) -> None:
        loader: AsyncMock = _profile_loader(
            {'probe_user_a': _USER_EMPTY},
        )
        probe = make_creator_session_probe(
            True, ['probe_user_a'], loader,
        )
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.FAILED)

    async def test_target_gone_tries_next(self) -> None:
        loader: AsyncMock = _profile_loader({
            'probe_user_a': _USER_GONE, 'probe_user_b': _USER_OK,
        })
        probe = make_creator_session_probe(
            True, ['probe_user_a', 'probe_user_b'], loader,
        )
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.OK)
        usernames: list[str] = [
            call.args[1] for call in loader.await_args_list
        ]
        self.assertEqual(usernames, ['probe_user_a', 'probe_user_b'])

    async def test_failure_stops_the_walk(self) -> None:
        loader: AsyncMock = _profile_loader({
            'probe_user_a': _USER_EMPTY, 'probe_user_b': _USER_OK,
        })
        probe = make_creator_session_probe(
            True, ['probe_user_a', 'probe_user_b'], loader,
        )
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.FAILED)
        self.assertEqual(loader.await_count, 1)

    async def test_every_target_gone_returns_target_gone(self) -> None:
        loader: AsyncMock = _profile_loader({
            'probe_user_a': _USER_GONE, 'probe_user_b': _USER_GONE,
        })
        probe = make_creator_session_probe(
            True, ['probe_user_a', 'probe_user_b'], loader,
        )
        self.assertEqual(
            await probe(MagicMock()), ProbeOutcome.TARGET_GONE,
        )

    async def test_navigation_error_fails(self) -> None:
        loader: AsyncMock = AsyncMock(
            side_effect=RuntimeError('net::ERR_PROXY'),
        )
        probe = make_creator_session_probe(
            True, ['probe_user_a'], loader,
        )
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.FAILED)


class TestVideoProbe(unittest.IsolatedAsyncioTestCase):

    async def test_ok_payload_is_ok(self) -> None:
        fetch: AsyncMock = AsyncMock(return_value={'id': '1'})
        probe = make_video_session_probe(True, ['7000000000000000001'], fetch)
        api: MagicMock = MagicMock()
        self.assertEqual(await probe(api), ProbeOutcome.OK)
        fetch.assert_awaited_once_with(api, '7000000000000000001')

    async def test_gone_video_tries_next(self) -> None:
        fetch: AsyncMock = AsyncMock(side_effect=[
            TikTokResponseValidationError(
                'gone', outcome=ResponseOutcome.FINAL,
                endpoint=ENDPOINT_VIDEO_DETAIL,
            ),
            {'id': '2'},
        ])
        probe = make_video_session_probe(
            True, ['7000000000000000001', '7000000000000000002'], fetch,
        )
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.OK)
        self.assertEqual(fetch.await_count, 2)

    async def test_soft_block_fails(self) -> None:
        fetch: AsyncMock = AsyncMock(
            side_effect=TikTokResponseValidationError(
                'blocked', outcome=ResponseOutcome.SOFT_BLOCK,
                endpoint=ENDPOINT_VIDEO_DETAIL,
            ),
        )
        probe = make_video_session_probe(
            True, ['7000000000000000001'], fetch,
        )
        self.assertEqual(await probe(MagicMock()), ProbeOutcome.FAILED)


class TestProbeEnablement(unittest.TestCase):

    def test_disabled_skips_probe(self) -> None:
        loader: AsyncMock = AsyncMock()
        with patch(_LOGGER_PATH) as logger:
            self.assertIsNone(
                make_creator_session_probe(
                    False, ['probe_user_a'], loader,
                ),
            )
            self.assertIsNone(
                make_video_session_probe(
                    False, ['7000000000000000001'], AsyncMock(),
                ),
            )
        logger.warning.assert_not_called()
        loader.assert_not_called()

    def test_enabled_without_targets_warns_once(self) -> None:
        with patch(_LOGGER_PATH) as logger:
            self.assertIsNone(
                make_creator_session_probe(True, [], AsyncMock()),
            )
        logger.warning.assert_called_once()
        with patch(_LOGGER_PATH) as logger:
            self.assertIsNone(
                make_video_session_probe(True, [], AsyncMock()),
            )
        logger.warning.assert_called_once()


class TestProbeSettings(unittest.TestCase):

    def test_defaults_are_off(self) -> None:
        s: TikTokScraperSettings = TikTokScraperSettings(
            _env_file=None, _cli_parse_args=[],
        )
        self.assertFalse(s.session_probe_enabled)
        self.assertEqual(s.session_probe_timeout_seconds, 60.0)

    def test_env_names(self) -> None:
        env: dict[str, str] = {
            'TIKTOK_SESSION_PROBE_ENABLED': 'true',
            'TIKTOK_SESSION_PROBE_TIMEOUT_SECONDS': '15',
        }
        with patch.dict(os.environ, env, clear=False):
            s: TikTokScraperSettings = TikTokScraperSettings(
                _env_file=None, _cli_parse_args=[],
            )
        self.assertTrue(s.session_probe_enabled)
        self.assertEqual(s.session_probe_timeout_seconds, 15.0)

    def test_creator_usernames_comma_separated(self) -> None:
        from tools.tt_creator_scrape import CreatorSettings
        s: CreatorSettings = CreatorSettings(
            _env_file=None, _cli_parse_args=[],
        )
        self.assertEqual(s.creator_session_probe_usernames, [])
        with patch.dict(
            os.environ,
            {
                'TIKTOK_CREATOR_SESSION_PROBE_USERNAMES':
                    'probe_user_a, probe_user_b',
            },
            clear=False,
        ):
            s = CreatorSettings(_env_file=None, _cli_parse_args=[])
        self.assertEqual(
            s.creator_session_probe_usernames,
            ['probe_user_a', 'probe_user_b'],
        )

    def test_video_ids_comma_separated(self) -> None:
        from tools.tt_video_scrape import VideoSettings
        s: VideoSettings = VideoSettings(
            _env_file=None, _cli_parse_args=[],
        )
        self.assertEqual(s.video_session_probe_ids, [])
        with patch.dict(
            os.environ,
            {
                'TIKTOK_VIDEO_SESSION_PROBE_IDS':
                    '7000000000000000001,7000000000000000002',
            },
            clear=False,
        ):
            s = VideoSettings(_env_file=None, _cli_parse_args=[])
        self.assertEqual(
            s.video_session_probe_ids,
            ['7000000000000000001', '7000000000000000002'],
        )


if __name__ == '__main__':
    unittest.main()
