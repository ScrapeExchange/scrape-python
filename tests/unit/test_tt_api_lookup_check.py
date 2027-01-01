'''Unit tests for tools/tt_api_lookup_check.py.'''

import contextlib
import io
import tempfile
import unittest
from typing import Any

from tools.tt_api_lookup_check import judge, read_usernames, run_check


def _profile(username: str, followers: int | None = 5) -> dict:
    return {
        'statusCode': 0,
        'userInfo': {
            'user': {'uniqueId': username, 'privateAccount': False},
            'stats': (
                {} if followers is None else {'followerCount': followers}
            ),
        },
    }


class TestJudge(unittest.TestCase):

    def test_outcomes(self) -> None:
        cases: list[tuple[int | None, dict, str]] = [
            (200, _profile('Foo'), 'found'),
            (200, _profile('foo', 0), 'found'),
            (200, _profile('foo', None), 'unusable'),
            (200, _profile('other'), 'unusable'),
            (200, {'statusCode': 10221}, 'missing'),
            (200, {'statusCode': 10202}, 'missing'),
            (200, {'statusCode': 209002}, 'restricted'),
            (200, {}, 'soft_block'),
            (403, {}, 'http_error'),
        ]
        for status, body, expected in cases:
            with self.subTest(expected=expected, body=body):
                self.assertEqual(judge('foo', status, body)[0], expected)


class TestReadUsernames(unittest.TestCase):

    def test_distinct_and_limited(self) -> None:
        with tempfile.NamedTemporaryFile('w', suffix='.txt') as handle:
            handle.write('@a\n\nb\na\nc\n')
            handle.flush()
            self.assertEqual(read_usernames(handle.name, 2), ['a', 'b'])


class TestRunCheck(unittest.IsolatedAsyncioTestCase):

    async def _run(
        self, answers: list[Any], names: list[str], **kwargs: Any,
    ) -> tuple[dict[str, Any], list[float]]:
        waits: list[float] = []

        async def fetch(username: str) -> tuple[int | None, dict]:
            answer: Any = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return 200, answer

        async def sleep(seconds: float) -> None:
            waits.append(seconds)

        options: dict[str, Any] = {
            'interval_seconds': 60.0, 'max_tries': 2, 'max_failures': 10,
        }
        with contextlib.redirect_stdout(io.StringIO()):
            summary: dict[str, Any] = await run_check(
                names, fetch, sleep=sleep, **{**options, **kwargs},
            )
        return summary, waits

    async def test_retries_once_and_keeps_the_pace(self) -> None:
        summary, waits = await self._run(
            [TimeoutError('slow'), _profile('a'), {'statusCode': 10221}],
            ['a', 'b'],
        )
        self.assertEqual(summary['outcomes'], {'found': 1, 'missing': 1})
        self.assertEqual(summary['answered'], 2)
        self.assertEqual(sum(summary['requests'].values()), 3)
        self.assertEqual(len(waits), 2)
        self.assertTrue(all(59 < wait <= 60 for wait in waits))

    async def test_stops_after_failures_in_a_row(self) -> None:
        summary, _ = await self._run(
            [TimeoutError('slow')] * 3, ['a', 'b', 'c'], max_failures=3,
        )
        self.assertTrue(summary['stopped_early'])
        self.assertEqual(summary['creators'], 2)
        self.assertEqual(summary['answered'], 0)


if __name__ == '__main__':
    unittest.main()
