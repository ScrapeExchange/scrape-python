'''
Unit tests for the yt-dlp error classifier in tools/yt_video_scrape.py.

The classifier maps a yt-dlp error message string to one of the
reason buckets used by the ``yt_video_proxy_scrape_failures_total``
Prometheus counter. Six branches in the original ``_scrape``
function were silently dead because their substrings contained
uppercase characters compared against ``str(exc).lower()`` — these
tests pin every reason against representative real-world yt-dlp
messages so that case bug never returns.
'''

import unittest

from redis.exceptions import (
    AuthenticationError as RedisAuthenticationError,
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError,
)

from scrape_exchange.youtube.youtube_video_innertube import (
    YouTubeBotDetectionError,
    YouTubeVideoUnavailableError,
)
from tools import yt_video_scrape
from tools.yt_video_scrape import (
    _classify_scrape_error,
    _classify_yt_dlp_error as classify,
)


class TestRateLimitClassification(unittest.TestCase):

    def test_rate_limited_by_youtube(self) -> None:
        self.assertEqual(
            classify('ERROR: rate-limited by YouTube'),
            'rate_limit',
        )

    def test_vpn_proxy_detected_uppercase(self) -> None:
        '''Regression: this exact substring was dead before the fix.'''
        self.assertEqual(
            classify('ERROR: VPN/Proxy Detected, please try again'),
            'rate_limit',
        )

    def test_youtube_blocked_uppercase(self) -> None:
        '''Regression: was dead before the fix.'''
        self.assertEqual(
            classify('ERROR: YouTube blocked this request'),
            'rate_limit',
        )

    def test_captcha(self) -> None:
        self.assertEqual(
            classify('ERROR: Captcha challenge required'),
            'rate_limit',
        )

    def test_try_again_later(self) -> None:
        self.assertEqual(
            classify('ERROR: try again later'),
            'rate_limit',
        )

    def test_page_needs_to_be_reloaded(self) -> None:
        self.assertEqual(
            classify('ERROR: The page needs to be reloaded'),
            'rate_limit',
        )

    def test_429_response(self) -> None:
        self.assertEqual(
            classify('HTTP Error 429: Too Many Requests'),
            'rate_limit',
        )

    def test_429_with_leading_space(self) -> None:
        self.assertEqual(
            classify('failed with status 429 retrying'),
            'rate_limit',
        )

    def test_expected_string_or_bytes_like_object(self) -> None:
        '''Bot-detection signature documented in commit 9aeef12.'''
        self.assertEqual(
            classify(
                "TypeError: expected string or bytes-like object",
            ),
            'rate_limit',
        )


class TestBotDetectionClassification(unittest.TestCase):
    def test_confirm_youre_not_a_bot(self) -> None:
        self.assertEqual(
            classify("Sign in to confirm you're not a bot"),
            'bot_detection',
        )

    def test_confirm_youre_not_a_bot_curly_apostrophe(self) -> None:
        self.assertEqual(
            classify('Sign in to confirm you’re not a bot'),
            'bot_detection',
        )

    def test_confirm_you_are_not_a_bot(self) -> None:
        self.assertEqual(
            classify('Sign in to confirm you are not a bot'),
            'bot_detection',
        )


class TestMissingDataClassification(unittest.TestCase):

    def test_missing_microformat_data_uppercase(self) -> None:
        '''Regression: was dead before the fix.'''
        self.assertEqual(
            classify('ERROR: Missing microformat data for VIDEO_ID'),
            'missing_data',
        )

    def test_missing_microformat_data_lowercase(self) -> None:
        self.assertEqual(
            classify('error: missing microformat data'),
            'missing_data',
        )


class TestUnavailableClassification(unittest.TestCase):

    def test_video_is_private(self) -> None:
        self.assertEqual(
            classify('ERROR: This video is private'),
            'unavailable',
        )

    def test_video_has_been_removed(self) -> None:
        self.assertEqual(
            classify('ERROR: This video has been removed'),
            'unavailable',
        )

    def test_video_is_age_restricted(self) -> None:
        self.assertEqual(
            classify('ERROR: video is age restricted'),
            'unavailable',
        )

    def test_modern_age_gate(self) -> None:
        self.assertEqual(
            classify('ERROR: Sign in to confirm your age'),
            'unavailable',
        )

    def test_members_only_level(self) -> None:
        self.assertEqual(
            classify(
                "ERROR: This video is available to this channel's "
                'members on level 1 and above',
            ),
            'unavailable',
        )

    def test_members_only_content(self) -> None:
        self.assertEqual(
            classify('ERROR: members-only content'),
            'unavailable',
        )

    def test_live_event_will_begin(self) -> None:
        self.assertEqual(
            classify('ERROR: This live event will begin in 2 hours'),
            'upcoming',
        )

    def test_live_event_has_ended(self) -> None:
        self.assertEqual(
            classify('ERROR: This live event has ended'),
            'unavailable',
        )

    def test_live_stream_recording_not_available(self) -> None:
        self.assertEqual(
            classify(
                'ERROR: live stream recording is not available',
            ),
            'unavailable',
        )

    def test_music_premium_uppercase(self) -> None:
        '''Regression: was dead before the fix.'''
        self.assertEqual(
            classify('ERROR: This video requires Music Premium'),
            'unavailable',
        )

    def test_video_unavailable(self) -> None:
        self.assertEqual(
            classify('ERROR: Video unavailable'),
            'unavailable',
        )

    def test_video_is_not_available(self) -> None:
        self.assertEqual(
            classify('ERROR: This video is not available'),
            'unavailable',
        )

    def test_geo_block_uploader_variant(self) -> None:
        '''Original substring matched this variant only.'''
        self.assertEqual(
            classify(
                'ERROR: The uploader has not made this video '
                'available in your country',
            ),
            'unavailable',
        )

    def test_geo_block_is_not_available_variant(self) -> None:
        '''Second geo-block variant the original substring missed.'''
        self.assertEqual(
            classify(
                'ERROR: This video is not available in your country',
            ),
            'unavailable',
        )

    def test_copyright(self) -> None:
        self.assertEqual(
            classify('ERROR: Removed for copyright infringement'),
            'unavailable',
        )

    def test_offline_with_period_uppercase(self) -> None:
        '''Regression: ``Offline.`` was dead before the fix.'''
        self.assertEqual(
            classify('ERROR: Video unavailable. Offline.'),
            'unavailable',
        )


class TestUpcomingClassification(unittest.TestCase):

    def test_premieres_uppercase(self) -> None:
        '''Regression: was dead before the fix.'''
        self.assertEqual(
            classify('ERROR: Premieres in 30 minutes'),
            'upcoming',
        )

    def test_premiere_singular(self) -> None:
        self.assertEqual(
            classify('ERROR: Premiere will begin in 20 minutes'),
            'upcoming',
        )


class TestTransientClassification(unittest.TestCase):

    def test_typed_bot_detection_error(self) -> None:
        self.assertEqual(
            _classify_scrape_error(
                YouTubeBotDetectionError('bot challenge'),
            ),
            'bot_detection',
        )

    def test_typed_video_unavailable_error(self) -> None:
        '''The typed error is unavailable even when its message
        (e.g. "Please sign in") matches no substring rule.'''
        self.assertEqual(
            _classify_scrape_error(
                YouTubeVideoUnavailableError(
                    'status=login_required, reason=Please sign in',
                ),
            ),
            'unavailable',
        )

    def test_offline_no_period(self) -> None:
        '''
        Bare ``offline`` (no trailing period) is treated as a
        transport-level transient error rather than the
        ``Video unavailable. Offline.`` content state.
        '''
        self.assertEqual(
            classify('ConnectionError: connection went offline'),
            'transient',
        )

    def test_timed_out(self) -> None:
        self.assertEqual(
            classify('ReadTimeoutError: timed out'),
            'transient',
        )

    def test_ssl_error(self) -> None:
        self.assertEqual(
            classify('SSLError: certificate verify failed'),
            'transient',
        )

    def test_ssl_colon(self) -> None:
        self.assertEqual(
            classify('ssl: handshake failed'),
            'transient',
        )

    def test_unable_to_connect_to_proxy(self) -> None:
        self.assertEqual(
            classify(
                'urllib.error.URLError: unable to connect to proxy',
            ),
            'transient',
        )


class TestRedisErrorClassification(unittest.TestCase):
    '''A slow or unreachable Redis (e.g. a Dragonfly snapshot) must
    retry the video, not mark it failed.'''

    def test_pool_exhausted(self) -> None:
        self.assertEqual(
            _classify_scrape_error(
                RedisConnectionError('No connection available.'),
            ),
            'transient',
        )

    def test_read_timeout(self) -> None:
        self.assertEqual(
            _classify_scrape_error(
                RedisTimeoutError(
                    'Timeout reading from localhost:6379',
                ),
            ),
            'transient',
        )

    def test_wrapped_redis_error(self) -> None:
        try:
            try:
                raise RedisTimeoutError(
                    'Timeout reading from localhost:6379',
                )
            except RedisTimeoutError as inner:
                raise RuntimeError('lookup failed') from inner
        except RuntimeError as outer:
            self.assertEqual(_classify_scrape_error(outer), 'transient')

    def test_authentication_error_is_not_transient(self) -> None:
        self.assertEqual(
            _classify_scrape_error(
                RedisAuthenticationError('invalid password'),
            ),
            'other',
        )

    def test_plain_os_error_is_not_transient(self) -> None:
        self.assertEqual(
            _classify_scrape_error(
                PermissionError(13, 'Permission denied'),
            ),
            'other',
        )


class TestOtherFallback(unittest.TestCase):

    def test_unrecognised_error_falls_through(self) -> None:
        self.assertEqual(
            classify('ERROR: completely unexpected gibberish'),
            'other',
        )

    def test_empty_string(self) -> None:
        self.assertEqual(classify(''), 'other')


class TestDeadPatternGuard(unittest.TestCase):

    def test_all_patterns_are_lowercase(self) -> None:
        '''
        Every substring in :data:`_ERROR_PATTERNS` must already be
        lowercase. The classifier compares against ``str(exc).lower()``
        so any uppercase character would silently kill the branch —
        which is exactly the bug this test exists to prevent
        regressing.
        '''
        for reason, patterns in yt_video_scrape._ERROR_PATTERNS:
            for pattern in patterns:
                self.assertEqual(
                    pattern, pattern.lower(),
                    f'{pattern!r} under reason {reason!r} contains '
                    f'uppercase characters and would never match',
                )

    def test_known_reasons_only(self) -> None:
        '''Pin the set of reason names so dashboard panels and the
        Prometheus label values stay in sync with the code.'''
        expected: set[str] = {
            'rate_limit', 'bot_detection', 'missing_data',
            'unavailable', 'upcoming', 'transient',
        }
        actual: set[str] = {
            reason for reason, _ in yt_video_scrape._ERROR_PATTERNS
        }
        self.assertEqual(actual, expected)


if __name__ == '__main__':
    unittest.main()
