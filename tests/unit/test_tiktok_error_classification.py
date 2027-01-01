'''
Unit tests for classify_tiktok_error and the lowercase-substring
invariant.
'''

import unittest

from scrape_exchange.tiktok.tiktok_error_classification import (
    _ERROR_PATTERNS,
    classify_tiktok_error,
)
from tools.tt_creator_scrape import TikTokProfileResponseError


def _user_detail_error(status: int | None) -> TikTokProfileResponseError:
    detail: dict = {'userInfo': {'user': {}}}
    if status is not None:
        detail['statusCode'] = status
    return TikTokProfileResponseError(detail, 'empty userInfo payload')


class TestClassifier(unittest.TestCase):

    def test_account_statuses_are_unavailable(self) -> None:
        for status in (10221, 10202):
            with self.subTest(status=status):
                self.assertEqual(
                    classify_tiktok_error(_user_detail_error(status)),
                    'unavailable',
                )

    def test_restricted_account_is_not_unavailable(self) -> None:
        self.assertEqual(
            classify_tiktok_error(_user_detail_error(209002)), 'restricted',
        )

    def test_unknown_user_detail_status_is_transient(self) -> None:
        for status in (10201, 102210):
            with self.subTest(status=status):
                self.assertEqual(
                    classify_tiktok_error(_user_detail_error(status)),
                    'transient',
                )

    def test_empty_user_detail_is_rate_limit(self) -> None:
        for status in (None, 0):
            with self.subTest(status=status):
                self.assertEqual(
                    classify_tiktok_error(_user_detail_error(status)),
                    'rate_limit',
                )

    def test_rate_limit_via_empty_response(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('EmptyResponseException received'),
            ),
            'rate_limit',
        )

    def test_rate_limit_via_bot_detection_message(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception(
                    "TikTok returned an empty response. They are "
                    "detecting you're a bot",
                ),
            ),
            'rate_limit',
        )

    def test_rate_limit_via_429(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('Got HTTP 429 too many requests'),
            ),
            'rate_limit',
        )

    def test_rate_limit_via_captcha(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('captcha challenge presented'),
            ),
            'rate_limit',
        )

    def test_unavailable_via_user_not_found(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('User not found in response'),
            ),
            'unavailable',
        )

    def test_transient_via_timeout(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('Navigation timeout exceeded'),
            ),
            'transient',
        )

    def test_transient_via_profile_http_error(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                RuntimeError(
                    'tiktok profile http error: ConnectError: refused',
                ),
            ),
            'transient',
        )

    def test_auth_via_ms_token_rejected(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('ms_token rejected by server'),
            ),
            'auth',
        )

    def test_signing_via_signer_failure(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('signer.js failure to sign request'),
            ),
            'signing',
        )

    def test_other_fallback(self) -> None:
        self.assertEqual(
            classify_tiktok_error(
                Exception('something completely different'),
            ),
            'other',
        )

    def test_all_substrings_lowercase(self) -> None:
        for reason, substrings in _ERROR_PATTERNS:
            for s in substrings:
                self.assertEqual(
                    s, s.lower(),
                    msg=f'{reason!r} pattern {s!r} not lowercase',
                )


if __name__ == '__main__':
    unittest.main()
