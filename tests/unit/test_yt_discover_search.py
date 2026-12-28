import asyncio
import io
import json
import logging
import os
import signal
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx2  # word-source fetches migrated to httpx2
from innertube.errors import RequestError as InnerTubeRequestError
from innertube.errors import ResponseError as InnerTubeResponseError

from scrape_exchange.backlog_channel_queue import ChannelServerUnavailable
from scrape_exchange.channel_scrape_queue import RedisChannelScrapeQueue
from tools import yt_discover_search
from tools.yt_discover_search import (
    DiscoverSearchSettings,
    DiscoveredChannel,
    POPULARITY_CHANNEL_PARAMS,
    POPULARITY_VIDEO_PARAMS,
    _ChannelEmitter,
    _PidFile,
    _SearchProxyLease,
    _SearchProxyPool,
    _channel_output_stream,
    _dedupe_channels,
    _encode_search_params,
    _get_continuation_token,
    _extract_words_from_random_payload,
    _normalise_handle,
    _parse_markets,
    _parse_subscriber_text,
    _terms_language,
    _run_popular_discovery,
    _run_search_workers,
    _search_page_localized_with_retry,
    choose_random_search_terms,
    discover_popular_for_market,
    enqueue_discovered_channels,
    extract_channels,
    main_async,
    markets_for_language,
    pick_random_word_language,
)


class TestDiscoverSearchSettings(unittest.TestCase):
    def test_cli_positional_search_terms(self) -> None:
        settings = DiscoverSearchSettings(
            _cli_parse_args=['special', 'topic'],
        )

        self.assertEqual(
            settings.search_terms,
            ['special', 'topic'],
        )

    def test_cli_settings_flags(self) -> None:
        settings = DiscoverSearchSettings(
            _cli_parse_args=[
                '--random-word-language', 'de',
                '--keyword-count', '4',
            ],
        )

        self.assertEqual(settings.random_word_language, 'de')
        self.assertEqual(settings.keyword_count, 4)

    def test_keyword_count_defaults_to_unlimited(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            settings = DiscoverSearchSettings(
                _cli_parse_args=[], _env_file=None,
            )

        self.assertIsNone(settings.keyword_count)

    def test_youtube_search_concurrency_cli_setting(self) -> None:
        settings: DiscoverSearchSettings = DiscoverSearchSettings(
            _cli_parse_args=[
                '--youtube-search-concurrency', '4',
            ],
        )

        self.assertEqual(settings.youtube_search_concurrency, 4)

    def test_output_file_defaults_to_none(self) -> None:
        with mock.patch.dict(os.environ, {}, clear=True):
            settings = DiscoverSearchSettings(
                _cli_parse_args=[], _env_file=None,
            )

        self.assertIsNone(settings.output_file)

    def test_pid_file_defaults_to_var_tmp(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])

        self.assertEqual(
            settings.pid_file,
            '/var/tmp/yt_discover_search.pid',
        )

    def test_defaults_include_69_additional_languages(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])
        original_languages: set[str] = {
            'en', 'es', 'it', 'de', 'fr', 'zh', 'pt-br', 'ro',
        }
        additional_languages: set[str] = {
            'af', 'ar', 'az', 'be', 'bg', 'bn', 'bs', 'ca', 'cs',
            'cy', 'da', 'el', 'eo', 'et', 'eu', 'fa', 'fi', 'ga',
            'gl', 'he', 'hi', 'hr', 'hu', 'hy', 'id', 'is', 'ja',
            'ka', 'kk', 'ko', 'lt', 'lv', 'mk', 'ms', 'nl', 'no',
            'pl', 'ru', 'sk', 'sl', 'sq', 'sr', 'sv', 'sw', 'ta',
            'th', 'tr', 'uk', 'ur', 'vi',
            # Languages of subscriber_counts.py added later.
            'am', 'as', 'fil', 'gu', 'km', 'kn', 'ky', 'lo', 'ml',
            'mn', 'mr', 'my', 'ne', 'or', 'pa', 'si', 'te', 'uz',
            'zu',
        }
        configured_languages: list[str] = (
            settings.random_word_languages.split(',')
        )

        self.assertEqual(len(configured_languages), 77)
        self.assertEqual(
            set(configured_languages) - original_languages,
            additional_languages,
        )


class TestRandomWordPayload(unittest.TestCase):
    def test_extracts_list_of_string_words(self) -> None:
        self.assertEqual(
            _extract_words_from_random_payload(['alpha', 'bravo']),
            ['alpha', 'bravo'],
        )

    def test_extracts_dict_word_values(self) -> None:
        self.assertEqual(
            _extract_words_from_random_payload([
                {'word': 'alpha'},
                {'word': 'bravo'},
            ]),
            ['alpha', 'bravo'],
        )


class TestRandomSearchTerms(unittest.IsolatedAsyncioTestCase):
    async def test_gets_japanese_words_from_wikimedia(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])
        response = mock.Mock()
        response.json.return_value = {
            'query': {
                'random': [
                    {'title': '日本の音楽'},
                    {'title': '世界文化遺産'},
                ],
            },
        }
        client = mock.AsyncMock()
        client.get.return_value = response

        with mock.patch(
            'tools.yt_discover_search.httpx2.AsyncClient',
        ) as client_type:
            client_type.return_value.__aenter__.return_value = client
            terms = await choose_random_search_terms(
                settings,
                count=2,
                random_word_language='ja',
            )

        self.assertEqual(terms, ['日本の音楽', '世界文化遺産'])
        request = client.get.await_args
        self.assertEqual(
            request.args[0],
            'https://ja.wikipedia.org/w/api.php',
        )
        self.assertEqual(request.kwargs['params']['list'], 'random')
        self.assertIn('User-Agent', request.kwargs['headers'])

    async def test_extracts_words_from_wikimedia_titles(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])
        response = mock.Mock()
        response.json.return_value = {
            'query': {
                'random': [
                    {'title': 'Geschiedenis van Amsterdam'},
                ],
            },
        }
        client = mock.AsyncMock()
        client.get.return_value = response

        with mock.patch(
            'tools.yt_discover_search.httpx2.AsyncClient',
        ) as client_type:
            client_type.return_value.__aenter__.return_value = client
            terms = await choose_random_search_terms(
                settings,
                count=2,
                random_word_language='nl',
            )

        self.assertEqual(terms, ['Geschiedenis', 'Amsterdam'])

    async def test_random_word_connectivity_failure_logs_at_debug(
        self,
    ) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])
        client = mock.AsyncMock()
        client.get.side_effect = httpx2.ConnectError('refused')
        with mock.patch(
            'tools.yt_discover_search.httpx2.AsyncClient',
        ) as client_type, self.assertLogs(
            'tools.yt_discover_search', 'DEBUG',
        ) as logs:
            client_type.return_value.__aenter__.return_value = client
            await choose_random_search_terms(
                settings, count=2, random_word_language='nl',
            )
        levels: list[int] = [
            record.levelno for record in logs.records
            if record.getMessage().startswith('Random-word lookup failed')
        ]
        self.assertEqual(levels, [logging.DEBUG])

    async def test_filipino_words_come_from_tl_wikipedia(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])
        response = mock.Mock()
        response.json.return_value = {
            'query': {'random': [{'title': 'Kasaysayan ng Maynila'}]},
        }
        client = mock.AsyncMock()
        client.get.return_value = response

        with mock.patch(
            'tools.yt_discover_search.httpx2.AsyncClient',
        ) as client_type:
            client_type.return_value.__aenter__.return_value = client
            terms = await choose_random_search_terms(
                settings,
                count=2,
                random_word_language='fil',
            )

        self.assertEqual(terms, ['Kasaysayan', 'Maynila'])
        self.assertEqual(
            client.get.await_args.args[0],
            'https://tl.wikipedia.org/w/api.php',
        )

    async def test_wikimedia_failure_uses_offline_fallback(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])
        client = mock.AsyncMock()
        client.get.side_effect = httpx2.ReadTimeout('slow')

        with mock.patch(
            'tools.yt_discover_search.httpx2.AsyncClient',
        ) as client_type, mock.patch(
            'tools.yt_discover_search.random.choice',
            return_value='water',
        ):
            client_type.return_value.__aenter__.return_value = client
            terms = await choose_random_search_terms(
                settings,
                count=2,
                random_word_language='ar',
            )

        self.assertEqual(terms, ['water', 'water'])


class TestNormaliseHandle(unittest.TestCase):
    def test_keeps_at_handle(self) -> None:
        self.assertEqual(_normalise_handle('@HistoryMatters'), '@HistoryMatters')

    def test_extracts_handle_from_path(self) -> None:
        self.assertEqual(
            _normalise_handle('/@HistoryMatters/videos'),
            '@HistoryMatters',
        )

    def test_rejects_channel_path(self) -> None:
        self.assertIsNone(
            _normalise_handle('/channel/UC22BdTgxefuvUivrjesETjg'),
        )


class TestExtractChannels(unittest.TestCase):
    def test_extracts_channel_renderer_id_and_handle(self) -> None:
        payload = {
            'contents': {
                'twoColumnSearchResultsRenderer': {
                    'primaryContents': {
                        'sectionListRenderer': {
                            'contents': [
                                {
                                    'itemSectionRenderer': {
                                        'contents': [
                                            {
                                                'channelRenderer': {
                                                    'channelId': (
                                                        'UC22BdTgxefuvUivrjesETjg'
                                                    ),
                                                    'navigationEndpoint': {
                                                        'browseEndpoint': {
                                                            'browseId': (
                                                                'UC22BdTgxefuvUivrjesETjg'
                                                            ),
                                                            'canonicalBaseUrl': (
                                                                '/@HistoryMatters'
                                                            ),
                                                        }
                                                    },
                                                }
                                            }
                                        ]
                                    }
                                }
                            ]
                        }
                    }
                }
            }
        }

        self.assertEqual(
            extract_channels(payload),
            [
                DiscoveredChannel(
                    'UC22BdTgxefuvUivrjesETjg',
                    '@HistoryMatters',
                )
            ],
        )

    @staticmethod
    def _channel_result(sub_text: str, count: dict) -> dict:
        '''A channel search result as YouTube returns it today: the
        handle in subscriberCountText, the count in videoCountText.'''
        return {
            'channelRenderer': {
                'channelId': 'UC22BdTgxefuvUivrjesETjg',
                'subscriberCountText': {'simpleText': sub_text},
                'videoCountText': count,
                'navigationEndpoint': {
                    'browseEndpoint': {
                        'browseId': 'UC22BdTgxefuvUivrjesETjg',
                        'canonicalBaseUrl': '/@HistoryMatters',
                    },
                },
            },
        }

    def test_count_read_from_video_count_text_in_market_language(
        self,
    ) -> None:
        payload: dict = self._channel_result(
            '@HistoryMatters',
            {'simpleText': '41,8\xa0tys.\xa0subskrybentów'},
        )
        channels: list = extract_channels(payload, hl='pl')
        self.assertEqual(channels[0].subscriber_count, 41_800)

    def test_count_from_runs_text(self) -> None:
        payload: dict = self._channel_result(
            '@HistoryMatters',
            {'runs': [{'text': '4.18'}, {'text': '万位订阅者'}]},
        )
        channels: list = extract_channels(payload, hl='zh-CN')
        self.assertEqual(channels[0].subscriber_count, 41_800)

    def test_no_count_shown_is_unknown(self) -> None:
        payload: dict = self._channel_result('@HistoryMatters', {})
        channels: list = extract_channels(payload, hl='th')
        self.assertIsNone(channels[0].subscriber_count)

    def test_extracts_owner_browse_endpoint_from_video_result(self) -> None:
        payload = {
            'videoRenderer': {
                'ownerText': {
                    'runs': [
                        {
                            'navigationEndpoint': {
                                'browseEndpoint': {
                                    'browseId': (
                                        'UCuAXFkgsw1L7xaCfnd5JJOw'
                                    ),
                                    'canonicalBaseUrl': (
                                        '/@RickAstleyYT'
                                    ),
                                }
                            }
                        }
                    ]
                }
            }
        }

        self.assertEqual(
            extract_channels(payload),
            [
                DiscoveredChannel(
                    'UCuAXFkgsw1L7xaCfnd5JJOw',
                    '@RickAstleyYT',
                )
            ],
        )

    def test_extracts_continuation_token(self) -> None:
        payload = {
            'continuationItemRenderer': {
                'continuationEndpoint': {
                    'continuationCommand': {'token': 'tok123'}
                }
            }
        }

        self.assertEqual(_get_continuation_token(payload), 'tok123')


class TestDedupeChannels(unittest.TestCase):
    def test_id_record_replaces_handle_only_record(self) -> None:
        channels = _dedupe_channels([
            DiscoveredChannel(None, '@HistoryMatters'),
            DiscoveredChannel(
                'UC22BdTgxefuvUivrjesETjg',
                '@HistoryMatters',
            ),
        ])

        self.assertEqual(
            channels,
            [
                DiscoveredChannel(
                    'UC22BdTgxefuvUivrjesETjg',
                    '@HistoryMatters',
                )
            ],
        )


class _RecordingStream(io.StringIO):
    '''StringIO that counts flush() calls.'''

    def __init__(self) -> None:
        super().__init__()
        self.flush_count: int = 0

    def flush(self) -> None:
        self.flush_count += 1
        super().flush()


class TestChannelEmitter(unittest.TestCase):
    def _lines(self, stream: _RecordingStream) -> list[dict]:
        return [
            json.loads(line)
            for line in stream.getvalue().splitlines()
        ]

    def test_emits_new_channel_once(self) -> None:
        stream = _RecordingStream()
        emitter = _ChannelEmitter(stream)

        self.assertTrue(
            emitter.emit(DiscoveredChannel('UCabc', '@abc')),
        )
        self.assertFalse(
            emitter.emit(DiscoveredChannel('UCabc', '@abc')),
        )
        self.assertEqual(
            self._lines(stream),
            [{'channel_id': 'UCabc', 'channel_handle': '@abc'}],
        )

    def test_skips_duplicate_id_with_new_handle(self) -> None:
        stream = _RecordingStream()
        emitter = _ChannelEmitter(stream)

        self.assertTrue(
            emitter.emit(DiscoveredChannel('UCabc', '@abc')),
        )
        self.assertFalse(
            emitter.emit(DiscoveredChannel('UCabc', '@other')),
        )
        self.assertEqual(len(self._lines(stream)), 1)

    def test_handle_only_then_id_reemits_upgrade(self) -> None:
        stream = _RecordingStream()
        emitter = _ChannelEmitter(stream)

        self.assertTrue(
            emitter.emit(DiscoveredChannel(None, '@abc')),
        )
        # The richer id+handle record re-emits so the id is kept.
        self.assertTrue(
            emitter.emit(DiscoveredChannel('UCabc', '@abc')),
        )
        self.assertEqual(
            self._lines(stream),
            [
                {'channel_id': None, 'channel_handle': '@abc'},
                {'channel_id': 'UCabc', 'channel_handle': '@abc'},
            ],
        )

    def test_id_then_handle_only_skips(self) -> None:
        stream = _RecordingStream()
        emitter = _ChannelEmitter(stream)

        self.assertTrue(
            emitter.emit(DiscoveredChannel('UCabc', '@abc')),
        )
        self.assertFalse(
            emitter.emit(DiscoveredChannel(None, '@abc')),
        )
        self.assertEqual(len(self._lines(stream)), 1)

    def test_skips_channel_with_no_identity(self) -> None:
        stream = _RecordingStream()
        emitter = _ChannelEmitter(stream)

        self.assertFalse(
            emitter.emit(DiscoveredChannel(None, None)),
        )
        self.assertEqual(stream.getvalue(), '')

    def test_flushes_each_emitted_line(self) -> None:
        stream = _RecordingStream()
        emitter = _ChannelEmitter(stream)

        emitter.emit(DiscoveredChannel('UCabc', '@abc'))
        emitter.emit(DiscoveredChannel('UCdef', '@def'))
        # One flush per written line; the skipped duplicate adds
        # none.
        emitter.emit(DiscoveredChannel('UCabc', '@abc'))
        self.assertEqual(stream.flush_count, 2)


class TestChannelOutputStream(unittest.TestCase):
    def test_creates_parent_directory_for_output_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path: Path = Path(tmp) / 'nested' / 'channels.jsonl'

            with _channel_output_stream(str(path)) as stream:
                stream.write('{"channel_id":"UCabc"}\n')

            self.assertTrue(path.exists())
            self.assertEqual(
                path.read_text(encoding='utf-8'),
                '{"channel_id":"UCabc"}\n',
            )

    def test_reopens_rotated_output_file_in_append_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path: Path = Path(tmp) / 'channels.jsonl'
            rotated: Path = Path(tmp) / 'channels.jsonl.1'

            with _channel_output_stream(str(path)) as stream:
                stream.write('before rotation\n')
                stream.flush()
                path.rename(rotated)
                path.write_text(
                    'existing replacement\n',
                    encoding='utf-8',
                )

                stream.reopen()
                stream.write('after rotation\n')

            self.assertEqual(
                rotated.read_text(encoding='utf-8'),
                'before rotation\n',
            )
            self.assertEqual(
                path.read_text(encoding='utf-8'),
                'existing replacement\nafter rotation\n',
            )


class TestPidFile(unittest.TestCase):
    def test_replaces_owned_stale_pid_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path: Path = Path(tmp) / 'discover.pid'
            path.write_text('99999999\n', encoding='utf-8')
            pid_file = _PidFile(str(path))

            pid_file.acquire()

            self.assertEqual(
                path.read_text(encoding='utf-8'),
                f'{os.getpid()}\n',
            )
            pid_file.release()
            self.assertFalse(path.exists())


class _FakeLimiter:
    '''Minimal stand-in for YouTubeRateLimiter in tests.'''

    def select_proxy(self, _call_type: object) -> str | None:
        return None


async def _drain(agen) -> list:
    return [item async for item in agen]


async def _localized_page(**kwargs: object) -> dict | None:
    return await _search_page_localized_with_retry(
        'term',
        params=POPULARITY_CHANNEL_PARAMS,
        continuation=None,
        proxy=None,
        gl='US',
        hl='en',
        limiter=_FakeLimiter(),
        **kwargs,
    )


class TestSearchPageLocalizedWithRetry(
    unittest.IsolatedAsyncioTestCase,
):
    async def test_returns_payload_on_first_attempt(self) -> None:
        payload = {'ok': True}
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=mock.AsyncMock(return_value=payload),
        ) as search:
            result = await _localized_page()
        self.assertEqual(result, payload)
        self.assertEqual(search.await_count, 1)

    async def test_retries_once_then_succeeds(self) -> None:
        payload = {'ok': True}
        search = mock.AsyncMock(
            side_effect=[httpx2.ReadTimeout('slow'), payload],
        )
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ) as sleep:
            result = await _localized_page()
        self.assertEqual(result, payload)
        self.assertEqual(search.await_count, 2)
        sleep.assert_awaited_once()

    async def test_returns_none_after_two_transient_failures(
        self,
    ) -> None:
        search = mock.AsyncMock(
            side_effect=[
                httpx2.ConnectError('boom'),
                InnerTubeRequestError('500'),
            ],
        )
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ):
            result = await _localized_page()
        self.assertIsNone(result)
        self.assertEqual(search.await_count, 2)

    async def test_proxy_error_is_transient(self) -> None:
        '''A proxy 503 (httpx2.ProxyError) must be treated as
        transient and retried/skipped, not crash the tool.'''

        search = mock.AsyncMock(
            side_effect=[
                httpx2.ProxyError('503 Service Unavailable'),
                httpx2.ProxyError('503 Service Unavailable'),
            ],
        )
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ):
            result = await _localized_page()
        self.assertIsNone(result)
        self.assertEqual(search.await_count, 2)

    async def test_non_json_response_error_is_transient(self) -> None:
        '''YouTube can return an HTML interstitial where InnerTube
        expects JSON; skip the current term instead of crashing.'''

        error: str = (
            "Expected JSON response, got 'text/html; charset=UTF-8'"
        )
        search = mock.AsyncMock(
            side_effect=[
                InnerTubeResponseError(error),
                InnerTubeResponseError(error),
            ],
        )
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ):
            result = await _localized_page()
        self.assertIsNone(result)
        self.assertEqual(search.await_count, 2)

    async def test_non_transient_error_propagates(self) -> None:
        search = mock.AsyncMock(side_effect=ValueError('bug'))
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ):
            with self.assertRaises(ValueError):
                await _localized_page()
        self.assertEqual(search.await_count, 1)


class TestDiscoverPopularForMarketFailure(
    unittest.IsolatedAsyncioTestCase,
):
    async def test_stops_term_when_page_gives_up(self) -> None:
        '''A None page (retry exhausted) ends the term but keeps
        channels yielded from the earlier successful page.'''

        page_one = {
            'channelRenderer': {
                'channelId': 'UC22BdTgxefuvUivrjesETjg',
            },
            'continuationItemRenderer': {
                'continuationEndpoint': {
                    'continuationCommand': {'token': 'NEXT'},
                },
            },
        }
        # First page returns a payload with a continuation token;
        # the second page exhausts its retry and returns None.
        retry = mock.AsyncMock(side_effect=[page_one, None])
        with mock.patch(
            'tools.yt_discover_search.'
            '_search_page_localized_with_retry',
            new=retry,
        ):
            channels = await _drain(
                discover_popular_for_market(
                    'term',
                    params=POPULARITY_CHANNEL_PARAMS,
                    gl='US',
                    hl='en',
                    continuations=5,
                    limiter=_FakeLimiter(),
                )
            )
        self.assertEqual(
            channels,
            [DiscoveredChannel('UC22BdTgxefuvUivrjesETjg', None)],
        )
        # Two pages attempted: the good one and the one that gave up.
        self.assertEqual(retry.await_count, 2)


def _search_terms_with_workers(
    terms: list[str],
    *,
    concurrency: int,
    proxies: list[str],
):
    '''Run one market search per term through the worker pool.'''

    def run_job(term: str, proxy_lease):
        return discover_popular_for_market(
            term,
            params=POPULARITY_CHANNEL_PARAMS,
            gl='US',
            hl='en',
            continuations=0,
            limiter=_FakeLimiter(),
            proxy_lease=proxy_lease,
        )

    return _run_search_workers(
        terms,
        concurrency=concurrency,
        proxies=proxies,
        run_job=run_job,
        worker_name='test-worker',
    )


class TestRunSearchWorkers(unittest.IsolatedAsyncioTestCase):
    async def test_searches_queue_concurrently_with_unique_proxies(
        self,
    ) -> None:
        active: int = 0
        max_active: int = 0
        calls: list[tuple[str, str | None]] = []
        overlap: asyncio.Event = asyncio.Event()

        async def search(term: str, **kwargs: object) -> dict:
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            calls.append((term, kwargs['proxy']))
            try:
                if len(calls) == 1:
                    await overlap.wait()
                else:
                    overlap.set()
                await asyncio.sleep(0)
                return {
                    'channelRenderer': {
                        'channelId': 'UC22BdTgxefuvUivrjesETjg',
                    },
                }
            finally:
                active -= 1

        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ):
            channels: list[DiscoveredChannel] = await _drain(
                _search_terms_with_workers(
                    ['one', 'two', 'three'],
                    concurrency=2,
                    proxies=['proxy-1', 'proxy-2', 'proxy-3'],
                )
            )

        self.assertEqual(len(channels), 3)
        self.assertEqual(max_active, 2)
        self.assertEqual(
            {proxy for _, proxy in calls[:2]},
            {'proxy-1', 'proxy-2'},
        )
        self.assertNotIn('proxy-3', {proxy for _, proxy in calls})

    async def test_concurrency_is_capped_by_proxy_count(self) -> None:
        active: int = 0
        max_active: int = 0
        proxies_seen: set[str | None] = set()

        async def search(term: str, **kwargs: object) -> dict:
            del term
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            proxies_seen.add(kwargs['proxy'])
            try:
                await asyncio.sleep(0)
                return {}
            finally:
                active -= 1

        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ):
            await _drain(
                _search_terms_with_workers(
                    ['one', 'two', 'three', 'four'],
                    concurrency=5,
                    proxies=['proxy-1', 'proxy-2'],
                )
            )

        self.assertEqual(max_active, 2)
        self.assertEqual(proxies_seen, {'proxy-1', 'proxy-2'})

    async def test_no_proxies_uses_one_direct_worker(self) -> None:
        active: int = 0
        max_active: int = 0
        proxies_seen: set[str | None] = set()

        async def search(term: str, **kwargs: object) -> dict:
            del term
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            proxies_seen.add(kwargs['proxy'])
            try:
                await asyncio.sleep(0)
                return {}
            finally:
                active -= 1

        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ):
            await _drain(
                _search_terms_with_workers(
                    ['one', 'two'],
                    concurrency=5,
                    proxies=[],
                )
            )

        self.assertEqual(max_active, 1)
        self.assertEqual(proxies_seen, {None})

    async def test_rejects_concurrency_below_one(self) -> None:
        with self.assertRaises(ValueError):
            await _drain(
                _search_terms_with_workers(
                    ['one'], concurrency=0, proxies=[],
                )
            )

    async def test_connection_failures_rotate_through_spare_proxies(
        self,
    ) -> None:
        proxies_seen: list[str | None] = []

        async def search(term: str, **kwargs: object) -> dict:
            del term
            proxy: object = kwargs['proxy']
            proxies_seen.append(proxy)
            if proxy != 'proxy-3':
                raise httpx2.ProxyError('connection failed')
            return {
                'channelRenderer': {
                    'channelId': 'UC22BdTgxefuvUivrjesETjg',
                },
            }

        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ):
            channels: list[DiscoveredChannel] = await _drain(
                _search_terms_with_workers(
                    ['term'],
                    concurrency=1,
                    proxies=['proxy-1', 'proxy-2', 'proxy-3'],
                )
            )

        self.assertEqual(
            proxies_seen,
            ['proxy-1', 'proxy-2', 'proxy-3'],
        )
        self.assertEqual(len(channels), 1)

    async def test_failover_does_not_take_an_active_proxy(self) -> None:
        calls: list[tuple[str, object]] = []

        async def search(term: str, **kwargs: object) -> dict:
            proxy: object = kwargs['proxy']
            calls.append((term, proxy))
            if proxy == 'proxy-1':
                raise httpx2.ProxyError('connection failed')
            await asyncio.sleep(0)
            return {}

        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ):
            await _drain(
                _search_terms_with_workers(
                    ['one', 'two'],
                    concurrency=2,
                    proxies=['proxy-1', 'proxy-2', 'proxy-3'],
                )
            )

        failed_term: str = next(
            term for term, proxy in calls
            if proxy == 'proxy-1'
        )
        self.assertEqual(
            [proxy for term, proxy in calls if term == failed_term],
            ['proxy-1', 'proxy-3'],
        )


class TestMainConcurrency(unittest.IsolatedAsyncioTestCase):
    async def test_foreign_owned_pid_file_exits_with_error(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pid_path: Path = Path(tmp) / 'discover.pid'
            pid_path.write_text('99999999\n', encoding='utf-8')
            different_uid: int = os.geteuid() + 1
            stderr = io.StringIO()

            with mock.patch(
                'tools.yt_discover_search.os.geteuid',
                return_value=different_uid,
            ), mock.patch('sys.stderr', stderr):
                result: int = await main_async([
                    '--pid-file', str(pid_path),
                    'one',
                ])

            self.assertEqual(result, 1)
            self.assertIn(
                'not owned by the current user',
                stderr.getvalue(),
            )
            self.assertEqual(
                pid_path.read_text(encoding='utf-8'),
                '99999999\n',
            )

    async def test_existing_running_pid_exits_with_error(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pid_path: Path = Path(tmp) / 'discover.pid'
            pid_path.write_text(
                f'{os.getpid()}\n',
                encoding='utf-8',
            )
            stderr = io.StringIO()

            with mock.patch('sys.stderr', stderr):
                result: int = await main_async([
                    '--pid-file', str(pid_path),
                    'one',
                ])

            self.assertEqual(result, 1)
            self.assertIn('still running', stderr.getvalue())
            self.assertEqual(
                pid_path.read_text(encoding='utf-8'),
                f'{os.getpid()}\n',
            )

    async def test_pid_file_exists_while_running_and_is_removed(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_path: Path = Path(tmp) / 'channels.jsonl'
            pid_path: Path = Path(tmp) / 'discover.pid'

            async def discover(*args, **kwargs) -> int:
                del args, kwargs
                self.assertEqual(
                    pid_path.read_text(encoding='utf-8'),
                    f'{os.getpid()}\n',
                )
                return 0

            limiter: mock.Mock = mock.Mock()
            with mock.patch(
                'tools.yt_discover_search.configure_logging',
            ), mock.patch(
                'tools.yt_discover_search.configure_innertube_executor',
            ), mock.patch(
                'tools.yt_discover_search.YouTubeRateLimiter.get',
                return_value=limiter,
            ), mock.patch(
                'tools.yt_discover_search._run_popular_discovery',
                new=discover,
            ), mock.patch(
                'tools.yt_discover_search.aclose_pooled_innertube',
                new=mock.AsyncMock(),
            ), mock.patch(
                'tools.yt_discover_search.shutdown_innertube_executor',
            ):
                result: int = await main_async([
                    '--output-file', str(output_path),
                    '--pid-file', str(pid_path),
                    'one',
                ])

            self.assertEqual(result, 0)
            self.assertFalse(pid_path.exists())

    async def test_cli_concurrency_runs_searches_in_parallel(self) -> None:
        active: int = 0
        max_active: int = 0

        async def search(*args: object, **kwargs: object) -> dict:
            del args, kwargs
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            try:
                await asyncio.sleep(0)
                return {}
            finally:
                active -= 1

        limiter: mock.Mock = mock.Mock()
        limiter.report_proxy_result = mock.AsyncMock()
        with tempfile.TemporaryDirectory() as tmp, mock.patch(
            'tools.yt_discover_search.configure_logging',
        ), mock.patch(
            'tools.yt_discover_search.configure_innertube_executor',
        ), mock.patch(
            'tools.yt_discover_search.YouTubeRateLimiter.get',
            return_value=limiter,
        ), mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search._build_queue_backends',
            new=mock.AsyncMock(return_value=(None, None, None)),
        ), mock.patch(
            'tools.yt_discover_search.aclose_pooled_innertube',
            new=mock.AsyncMock(),
        ), mock.patch(
            'tools.yt_discover_search.shutdown_innertube_executor',
        ):
            result: int = await main_async([
                '--output-file', str(Path(tmp) / 'channels.jsonl'),
                '--pid-file', str(Path(tmp) / 'discover.pid'),
                '--discover-markets', 'US:en',
                '--youtube-search-concurrency', '2',
                '--proxies', (
                    'http://localhost:8001,'
                    'http://localhost:8002'
                ),
                'one', 'two',
            ])

        self.assertEqual(result, 0)
        self.assertEqual(max_active, 2)


class TestSearchParamsEncoding(unittest.TestCase):
    '''_encode_search_params must reproduce YouTube's live params.'''

    def test_reproduces_live_values(self) -> None:
        self.assertEqual(
            _encode_search_params(media_type=1), 'EgIQAQ==',
        )
        self.assertEqual(
            _encode_search_params(media_type=2), 'EgIQAg==',
        )
        self.assertEqual(
            _encode_search_params(upload_date=2), 'EgIIAg==',
        )
        self.assertEqual(
            _encode_search_params(duration=4), 'EgIYBA==',
        )
        self.assertEqual(_encode_search_params(sort=3), 'CAM=')

    def test_popularity_constants(self) -> None:
        self.assertEqual(POPULARITY_VIDEO_PARAMS, 'CAM=')
        self.assertEqual(POPULARITY_CHANNEL_PARAMS, 'CAMSAhAC')

    def test_empty_returns_empty_string(self) -> None:
        self.assertEqual(_encode_search_params(), '')


class TestParseMarkets(unittest.TestCase):
    def test_preserves_order_and_dedupes(self) -> None:
        markets = _parse_markets('IN:hi, US:en, IN:hi, BR:pt')

        self.assertEqual(
            markets, [('IN', 'hi'), ('US', 'en'), ('BR', 'pt')],
        )

    def test_uppercases_and_defaults_language(self) -> None:
        self.assertEqual(
            _parse_markets('in, de:'), [('IN', 'en'), ('DE', 'en')],
        )

    def test_allows_several_languages_per_country(self) -> None:
        self.assertEqual(
            _parse_markets('IN:hi, IN:ta, US:en, IN:TA'),
            [('IN', 'hi'), ('IN', 'ta'), ('US', 'en')],
        )

    def test_drops_invalid_entries(self) -> None:
        self.assertEqual(
            _parse_markets(' , usa:en, X:en, JP:ja, '),
            [('JP', 'ja')],
        )


_MARKETS: list[tuple[str, str]] = [
    ('IN', 'hi'), ('US', 'en'), ('BR', 'pt'), ('MX', 'es'),
    ('ES', 'es'), ('ES', 'ca'), ('IN', 'ta'), ('LK', 'si'),
    ('PT', 'pt-PT'), ('IL', 'iw'), ('TW', 'zh-TW'),
]


class TestMarketsForLanguage(unittest.TestCase):
    def _markets(self, language: str | None) -> list[tuple[str, str]]:
        return markets_for_language(_MARKETS, language)

    def test_english_and_unknown_search_every_market(self) -> None:
        self.assertEqual(self._markets('en'), _MARKETS)
        self.assertEqual(self._markets('en-IN'), _MARKETS)
        self.assertEqual(self._markets(None), _MARKETS)

    def test_language_searches_its_countries_and_us(self) -> None:
        # Priority order is kept; one market per country.
        self.assertEqual(
            self._markets('es'),
            [('US', 'en'), ('MX', 'es'), ('ES', 'es')],
        )

    def test_prefers_market_in_word_language(self) -> None:
        # IN:ta over IN:hi; LK speaks Tamil but has no Tamil market,
        # so its first market is used.
        self.assertEqual(
            self._markets('ta'),
            [('US', 'en'), ('IN', 'ta'), ('LK', 'si')],
        )
        self.assertEqual(
            self._markets('ca'), [('US', 'en'), ('ES', 'ca')],
        )

    def test_regional_codes_and_aliases_match_base_language(
        self,
    ) -> None:
        self.assertEqual(
            self._markets('pt-br'),
            [('US', 'en'), ('BR', 'pt'), ('PT', 'pt-PT')],
        )
        self.assertEqual(
            self._markets('he'), [('US', 'en'), ('IL', 'iw')],
        )
        self.assertEqual(
            self._markets('zh'), [('US', 'en'), ('TW', 'zh-TW')],
        )

    def test_language_without_market_searches_us_only(self) -> None:
        self.assertEqual(self._markets('fa'), [('US', 'en')])

    def test_market_language_counts_without_country_table(
        self,
    ) -> None:
        markets: list[tuple[str, str]] = [
            ('US', 'en'), ('CH', 'de'), ('CH', 'fr'),
        ]
        self.assertEqual(
            markets_for_language(markets, 'fr'),
            [('US', 'en'), ('CH', 'fr')],
        )

    def test_without_us_market_us_is_not_added(self) -> None:
        self.assertEqual(
            markets_for_language([('MX', 'es'), ('JP', 'ja')], 'es'),
            [('MX', 'es')],
        )


class TestTermLanguage(unittest.TestCase):
    def test_fetched_words_keep_language(self) -> None:
        self.assertEqual(_terms_language(['Kasaysayan'], 'fil'), 'fil')

    def test_padded_fallback_keeps_language(self) -> None:
        self.assertEqual(
            _terms_language(['Kasaysayan', 'water'], 'fil'), 'fil',
        )

    def test_all_fallback_words_have_no_language(self) -> None:
        self.assertIsNone(_terms_language(['water', 'cocina'], 'fil'))

    def test_pick_uses_configured_language(self) -> None:
        settings = DiscoverSearchSettings(
            _cli_parse_args=['--random-word-language', 'ta'],
            _env_file=None,
        )
        self.assertEqual(pick_random_word_language(settings), 'ta')

    def test_pick_chooses_from_configured_languages(self) -> None:
        settings = DiscoverSearchSettings(
            _cli_parse_args=['--random-word-languages', 'nl,sv'],
            _env_file=None,
        )
        for _ in range(20):
            self.assertIn(pick_random_word_language(settings), {'nl', 'sv'})


class TestParseSubscriberText(unittest.TestCase):
    def test_suffixed_and_plain_values(self) -> None:
        self.assertEqual(
            _parse_subscriber_text('12.3M subscribers'), 12_300_000,
        )
        self.assertEqual(
            _parse_subscriber_text('1,234 subscribers'), 1234,
        )
        self.assertEqual(_parse_subscriber_text('1.5K'), 1500)

    def test_non_numeric_and_empty(self) -> None:
        self.assertIsNone(_parse_subscriber_text(None))
        self.assertIsNone(_parse_subscriber_text(''))
        self.assertIsNone(_parse_subscriber_text('No subscribers'))


class TestPopularSearchSettings(unittest.TestCase):
    def test_defaults(self) -> None:
        settings = DiscoverSearchSettings(_cli_parse_args=[])

        self.assertEqual(settings.discover_source, 'discovered_popular')
        self.assertEqual(settings.discover_popular_continuations, 5)
        self.assertEqual(settings.discover_min_subscribers, 4000)
        self.assertEqual(len(_parse_markets(settings.discover_markets)), 82)

    def test_cli_flags(self) -> None:
        settings = DiscoverSearchSettings(
            _cli_parse_args=[
                '--discover-markets', 'IN:hi,US:en',
                '--discover-min-subscribers', '10000000',
                '--discover-source', 'discovered_trending',
            ],
        )

        self.assertEqual(
            _parse_markets(settings.discover_markets),
            [('IN', 'hi'), ('US', 'en')],
        )
        self.assertEqual(settings.discover_min_subscribers, 10_000_000)
        self.assertEqual(settings.discover_source, 'discovered_trending')


def _channel_payload(channel_id: str, handle: str,
                     subs: str | None = None,
                     token: str | None = None) -> dict:
    renderer: dict = {
        'channelId': channel_id,
        'navigationEndpoint': {
            'browseEndpoint': {'canonicalBaseUrl': f'/@{handle}'},
        },
    }
    if subs is not None:
        renderer['subscriberCountText'] = {'simpleText': subs}
    payload: dict = {'contents': {'x': {'channelRenderer': renderer}}}
    if token is not None:
        payload['continuationItemRenderer'] = {
            'continuationEndpoint': {
                'continuationCommand': {'token': token},
            },
        }
    return payload


class _LimiterStub:
    async def acquire(self, *args: object, **kwargs: object) -> None:
        return None

    def select_proxy(self, *args: object, **kwargs: object) -> None:
        return None


class TestDiscoverPopularForMarket(unittest.IsolatedAsyncioTestCase):
    async def test_yields_channels_across_pages(self) -> None:
        cid_a = 'UC' + 'a1' * 11
        cid_b = 'UC' + 'b2' * 11
        pages = [
            _channel_payload(cid_a, 'alpha', '12M subscribers',
                             token='TOK'),
            _channel_payload(cid_b, 'beta', '8M subscribers'),
        ]
        with mock.patch(
            'tools.yt_discover_search.'
            '_search_page_localized_with_retry',
            new=mock.AsyncMock(side_effect=pages),
        ):
            found: list[DiscoveredChannel] = []
            async for channel in discover_popular_for_market(
                'music',
                params=POPULARITY_CHANNEL_PARAMS,
                gl='IN',
                hl='hi',
                continuations=5,
                limiter=_LimiterStub(),
            ):
                found.append(channel)

        self.assertEqual(
            [(c.channel_id, c.channel_handle) for c in found],
            [(cid_a, '@alpha'), (cid_b, '@beta')],
        )
        self.assertEqual(found[0].subscriber_count, 12_000_000)

    async def test_stops_when_page_fails(self) -> None:
        with mock.patch(
            'tools.yt_discover_search.'
            '_search_page_localized_with_retry',
            new=mock.AsyncMock(return_value=None),
        ):
            found: list[DiscoveredChannel] = []
            async for channel in discover_popular_for_market(
                'music',
                params=POPULARITY_VIDEO_PARAMS,
                gl='US',
                hl='en',
                continuations=5,
                limiter=_LimiterStub(),
            ):
                found.append(channel)

        self.assertEqual(found, [])


class TestPopularForMarketFailover(unittest.IsolatedAsyncioTestCase):
    async def test_connection_failure_rotates_proxy(self) -> None:
        cid: str = 'UC' + 'a1' * 11
        proxies_seen: list[str | None] = []

        async def search(
            term: str, *, params: str | None,
            continuation: str | None, proxy: str | None,
            gl: str, hl: str, limiter: object,
        ) -> dict:
            del term, params, continuation, gl, hl, limiter
            proxies_seen.append(proxy)
            if proxy == 'proxy-1':
                raise httpx2.ProxyError('connection failed')
            return _channel_payload(cid, 'alpha')

        pool: _SearchProxyPool = _SearchProxyPool(['proxy-2'])
        lease: _SearchProxyLease = _SearchProxyLease('proxy-1', pool)
        with mock.patch(
            'tools.yt_discover_search._innertube_search_localized',
            new=search,
        ), mock.patch(
            'tools.yt_discover_search.asyncio.sleep',
            new=mock.AsyncMock(),
        ):
            found: list[DiscoveredChannel] = await _drain(
                discover_popular_for_market(
                    'music',
                    params=POPULARITY_CHANNEL_PARAMS,
                    gl='IN',
                    hl='hi',
                    continuations=0,
                    limiter=_LimiterStub(),
                    proxy_lease=lease,
                )
            )

        self.assertEqual(proxies_seen, ['proxy-1', 'proxy-2'])
        self.assertEqual([c.channel_id for c in found], [cid])


class TestRunPopularDiscovery(unittest.IsolatedAsyncioTestCase):
    def _settings(self, output_file: str | None, concurrency: int,
                  proxies: tuple[str, ...]) -> mock.Mock:
        settings: mock.Mock = mock.Mock()
        settings.discover_markets = 'IN:hi,US:en'
        settings.discover_popular_continuations = 0
        settings.youtube_search_concurrency = concurrency
        settings.proxies = proxies
        settings.output_file = output_file
        settings.exchange_url = 'https://scrape.exchange'
        settings.discover_source = 'discovered_popular'
        settings.discover_min_subscribers = 0
        return settings

    async def test_runs_jobs_concurrently_and_enqueues(self) -> None:
        active: int = 0
        max_active: int = 0
        calls: list[tuple[str, str, str | None]] = []
        overlap: asyncio.Event = asyncio.Event()

        async def search(
            term: str, *, params: str | None,
            continuation: str | None, proxy: str | None,
            gl: str, hl: str, limiter: object,
        ) -> dict:
            del continuation, limiter, hl
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            calls.append((gl, term, proxy))
            try:
                if len(calls) == 1:
                    await overlap.wait()
                else:
                    overlap.set()
                await asyncio.sleep(0)
                facet: str = (
                    'c' if params == POPULARITY_CHANNEL_PARAMS else 'v'
                )
                cid: str = 'UC' + f'{gl}{term}{facet}'.ljust(22, 'x')
                return _channel_payload(cid, f'{gl}{term}{facet}')
            finally:
                active -= 1

        creator_map: mock.Mock = mock.Mock()
        queue: mock.Mock = mock.Mock()
        enqueue: mock.AsyncMock = mock.AsyncMock(
            return_value={'enqueued': 1},
        )
        with tempfile.TemporaryDirectory() as tmp:
            output: Path = Path(tmp) / 'channels.jsonl'
            settings: mock.Mock = self._settings(
                str(output), 2, ('proxy-1', 'proxy-2', 'proxy-3'),
            )
            with mock.patch(
                'tools.yt_discover_search._innertube_search_localized',
                new=search,
            ), mock.patch(
                'tools.yt_discover_search._build_queue_backends',
                new=mock.AsyncMock(
                    return_value=(creator_map, queue, None),
                ),
            ), mock.patch(
                'tools.yt_discover_search.enqueue_discovered_channels',
                new=enqueue,
            ):
                result: int = await _run_popular_discovery(
                    settings, _LimiterStub(), ['a', 'b'],
                )
            lines: list[str] = output.read_text(
                encoding='utf-8',
            ).splitlines()

        self.assertEqual(result, 0)
        # 2 markets x 2 terms x 2 facets
        self.assertEqual(len(calls), 8)
        self.assertEqual(len(lines), 8)
        self.assertEqual(max_active, 2)
        self.assertEqual(
            {proxy for _, _, proxy in calls},
            {'proxy-1', 'proxy-2'},
        )
        # Market priority order is kept: IN jobs are taken first.
        self.assertEqual(
            [gl for gl, _, _ in calls[:4]], ['IN'] * 4,
        )
        self.assertEqual(enqueue.await_count, 8)
        for call in enqueue.await_args_list:
            self.assertEqual(len(call.args[0]), 1)

    async def test_without_output_file_writes_nothing(self) -> None:
        async def search(
            term: str, *, params: str | None,
            continuation: str | None, proxy: str | None,
            gl: str, hl: str, limiter: object,
        ) -> dict:
            cid: str = 'UC' + f'{gl}{term}'.ljust(22, 'x')
            return _channel_payload(cid, f'{gl}{term}')

        enqueue: mock.AsyncMock = mock.AsyncMock(
            return_value={'enqueued': 1},
        )
        with tempfile.TemporaryDirectory() as tmp:
            cwd: str = os.getcwd()
            os.chdir(tmp)
            try:
                settings: mock.Mock = self._settings(None, 1, ('proxy-1',))
                with mock.patch(
                    'tools.yt_discover_search._innertube_search_localized',
                    new=search,
                ), mock.patch(
                    'tools.yt_discover_search._build_queue_backends',
                    new=mock.AsyncMock(
                        return_value=(mock.Mock(), mock.Mock(), None),
                    ),
                ), mock.patch(
                    'tools.yt_discover_search.enqueue_discovered_channels',
                    new=enqueue,
                ):
                    result: int = await _run_popular_discovery(
                        settings, _LimiterStub(), ['a'],
                    )
                written: list[str] = [
                    str(path) for path in Path(tmp).rglob('*')
                ]
            finally:
                os.chdir(cwd)

        self.assertEqual(result, 0)
        self.assertEqual(written, [])
        self.assertEqual(enqueue.await_count, 4)

    async def test_without_redis_skips_enqueue(self) -> None:
        async def search(*args: object, **kwargs: object) -> dict:
            del args, kwargs
            return _channel_payload('UC' + 'a1' * 11, 'alpha')

        enqueue: mock.AsyncMock = mock.AsyncMock()
        with tempfile.TemporaryDirectory() as tmp:
            output: Path = Path(tmp) / 'channels.jsonl'
            with mock.patch(
                'tools.yt_discover_search._innertube_search_localized',
                new=search,
            ), mock.patch(
                'tools.yt_discover_search._build_queue_backends',
                new=mock.AsyncMock(return_value=(None, None, None)),
            ), mock.patch(
                'tools.yt_discover_search.enqueue_discovered_channels',
                new=enqueue,
            ):
                await _run_popular_discovery(
                    self._settings(str(output), 4, ()),
                    _LimiterStub(),
                    ['a'],
                )
            lines: list[str] = output.read_text(
                encoding='utf-8',
            ).splitlines()

        self.assertEqual(len(lines), 1)
        enqueue.assert_not_awaited()


class TestRunPopularDiscoverySighup(unittest.IsolatedAsyncioTestCase):
    async def test_sighup_reopens_output_file(self) -> None:
        callbacks: dict[int, object] = {}
        loop: mock.Mock = mock.Mock()
        loop.add_signal_handler.side_effect = (
            lambda sig, callback: callbacks.__setitem__(
                sig, callback,
            )
        )
        cids: list[str] = ['UC' + 'a1' * 11, 'UC' + 'b2' * 11]

        with tempfile.TemporaryDirectory() as tmp:
            path: Path = Path(tmp) / 'channels.jsonl'
            rotated: Path = Path(tmp) / 'channels.jsonl.1'

            calls: int = 0

            async def search(*args: object, **kwargs: object) -> dict:
                del args, kwargs
                nonlocal calls
                calls += 1
                if not callbacks:
                    raise AssertionError('SIGHUP handler not installed')
                # Second search: once the channel facet's line is
                # written, rotate the file before the video facet.
                if calls == 2:
                    while not path.read_text(encoding='utf-8'):
                        await asyncio.sleep(0)
                    path.rename(rotated)
                    callback: object = callbacks[signal.SIGHUP]
                    self.assertTrue(callable(callback))
                    callback()
                    return _channel_payload(cids[1], 'beta')
                return _channel_payload(cids[0], 'alpha')

            settings: mock.Mock = mock.Mock()
            settings.discover_markets = 'IN:hi'
            settings.discover_popular_continuations = 0
            settings.youtube_search_concurrency = 1
            settings.proxies = ()
            settings.output_file = str(path)

            with mock.patch(
                'tools.yt_discover_search._innertube_search_localized',
                new=search,
            ), mock.patch(
                'tools.yt_discover_search._build_queue_backends',
                new=mock.AsyncMock(return_value=(None, None, None)),
            ), mock.patch(
                'tools.yt_discover_search.asyncio.get_running_loop',
                return_value=loop,
            ):
                result: int = await _run_popular_discovery(
                    settings, _LimiterStub(), ['music'],
                )

            rotated_lines: list[str] = rotated.read_text(
                encoding='utf-8',
            ).splitlines()
            new_lines: list[str] = path.read_text(
                encoding='utf-8',
            ).splitlines()

        self.assertEqual(result, 0)
        self.assertEqual(len(rotated_lines), 1)
        self.assertIn(cids[0], rotated_lines[0])
        self.assertEqual(len(new_lines), 1)
        self.assertIn(cids[1], new_lines[0])
        loop.remove_signal_handler.assert_called_once_with(
            signal.SIGHUP,
        )


class TestEnqueueDiscoveredChannels(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.creator_map: mock.Mock = mock.Mock()
        self.creator_map.get = mock.AsyncMock(return_value=None)
        self.queue: mock.Mock = mock.Mock()
        self.queue.enqueue_new = mock.AsyncMock(return_value='enqueued')

    async def _enqueue(self, channels: list[DiscoveredChannel],
                       exists: bool | None = False,
                       min_subscribers: int = 0) -> dict[str, int]:
        with mock.patch(
            'tools.yt_discover_search._channel_exists_on_exchange',
            new=mock.AsyncMock(return_value=exists),
        ):
            return await enqueue_discovered_channels(
                channels,
                creator_map=self.creator_map,
                queue=self.queue,
                http_client=object(),
                exchange_url='https://scrape.exchange',
                source='discovered_popular',
                min_subscribers=min_subscribers,
            )

    def _channel(self, cid: str = 'UC' + 'a1' * 11,
                 subs: int | None = None) -> DiscoveredChannel:
        return DiscoveredChannel(cid, 'alpha', subs)

    async def test_enqueues_unknown_channel(self) -> None:
        counts = await self._enqueue([self._channel()])

        self.assertEqual(counts['enqueued'], 1)
        self.queue.enqueue_new.assert_awaited_once_with(
            'UC' + 'a1' * 11, source='discovered_popular',
        )

    async def test_skips_channel_already_in_channel_queue(self) -> None:
        self.queue.enqueue_new = mock.AsyncMock(return_value='known')

        counts = await self._enqueue([self._channel()])

        self.assertEqual(counts['already_queued'], 1)
        self.assertEqual(counts['enqueued'], 0)

    async def test_skips_already_scraped(self) -> None:
        self.creator_map.get = mock.AsyncMock(return_value='alpha')

        counts = await self._enqueue([self._channel()])

        self.assertEqual(counts['already_scraped'], 1)
        self.queue.enqueue_new.assert_not_awaited()

    async def test_skips_on_exchange(self) -> None:
        counts = await self._enqueue([self._channel()], exists=True)

        self.assertEqual(counts['on_exchange'], 1)
        self.queue.enqueue_new.assert_not_awaited()

    async def test_skips_when_check_fails(self) -> None:
        counts = await self._enqueue([self._channel()], exists=None)

        self.assertEqual(counts['check_failed'], 1)
        self.queue.enqueue_new.assert_not_awaited()

    async def test_skips_below_min_subscribers(self) -> None:
        counts = await self._enqueue(
            [self._channel(subs=5_000_000)],
            min_subscribers=10_000_000,
        )

        self.assertEqual(counts['below_min_subscribers'], 1)
        self.queue.enqueue_new.assert_not_awaited()

    async def test_reports_terminal_skip(self) -> None:
        self.queue.enqueue_new = mock.AsyncMock(return_value='terminal')

        counts = await self._enqueue([self._channel()])

        self.assertEqual(counts['terminal_skipped'], 1)
        self.assertEqual(counts['enqueued'], 0)

    async def test_ignores_non_channel_ids(self) -> None:
        counts = await self._enqueue([
            DiscoveredChannel(None, 'alpha'),
            DiscoveredChannel('not-a-channel', 'beta'),
        ])

        self.assertEqual(counts['no_channel_id'], 2)
        self.queue.enqueue_new.assert_not_awaited()


class TestQueueBackend(unittest.IsolatedAsyncioTestCase):
    '''Discovered channels go to the queue the channel scraper reads.'''

    async def _build(self, env: dict[str, str]) -> tuple:
        settings: mock.Mock = mock.Mock(redis_dsn='redis://localhost/0')
        with (
            mock.patch.dict(os.environ, env),
            mock.patch(
                'tools.yt_discover_search.redis_from_url',
                return_value=mock.AsyncMock(),
            ),
        ):
            return await yt_discover_search._build_queue_backends(settings)

    async def test_channel_server(self) -> None:
        server: mock.AsyncMock = mock.AsyncMock()
        server.execute_command.return_value = 'enqueued'
        with mock.patch(
            'scrape_exchange.channel_state_reader.redis_from_url',
            return_value=server,
        ):
            _, queue, redis = await self._build({
                'CHANNEL_QUEUE_BACKEND': 'server',
                'CHANNEL_SERVER_DSN': 'redis://localhost:6391/0',
            })
        channel_id: str = 'UC' + 'a' * 21 + 'A'
        result: str = await queue.enqueue_new(
            channel_id, source='discovered_popular',
        )
        self.assertEqual(result, 'enqueued')
        server.execute_command.assert_awaited_once_with(
            'CHANNEL.ENQUEUE', channel_id, 'new',
            'discovered_popular', '0', '0',
        )
        redis.hset.assert_not_called()

    async def test_server_failure_skips_the_channel(self) -> None:
        queue: mock.AsyncMock = mock.AsyncMock()
        queue.enqueue_new.side_effect = [
            ChannelServerUnavailable('down'), 'enqueued',
        ]
        creator_map: mock.AsyncMock = mock.AsyncMock()
        creator_map.get.return_value = None
        channels: list[mock.Mock] = [
            mock.Mock(
                channel_id='UC' + letter * 21 + 'A', subscriber_count=None,
            )
            for letter in 'ab'
        ]
        with (
            mock.patch(
                'tools.yt_discover_search._channel_exists_on_exchange',
                new=mock.AsyncMock(return_value=False),
            ),
            self.assertLogs(yt_discover_search._LOGGER, 'WARNING'),
        ):
            await enqueue_discovered_channels(
                channels, creator_map=creator_map, queue=queue,
                http_client=None, exchange_url='', source='test',
                min_subscribers=0,
            )
        self.assertEqual(queue.enqueue_new.await_count, 2)

    async def test_redis(self) -> None:
        queue: object
        _, queue, _ = await self._build({'CHANNEL_QUEUE_BACKEND': 'redis'})
        self.assertIsInstance(queue, RedisChannelScrapeQueue)


if __name__ == '__main__':
    unittest.main()


class TestSearchUsesSearchTokens(unittest.IsolatedAsyncioTestCase):
    '''Search pages acquire the dedicated SEARCH rate-limit token.'''

    async def test_acquires_search_token(self) -> None:
        from scrape_exchange.youtube.youtube_rate_limiter import (
            YouTubeCallType,
        )
        from tools import yt_discover_search

        limiter: mock.Mock = mock.Mock()
        limiter.acquire = mock.AsyncMock()
        client: mock.Mock = mock.Mock()
        client.search.return_value = {'ok': 1}

        async def run(fn: object) -> dict:
            return fn()

        with mock.patch.object(
            yt_discover_search, 'pooled_innertube_localized_for_entry',
            return_value=client,
        ), mock.patch.object(
            yt_discover_search, 'run_on_innertube_executor', side_effect=run,
        ):
            search = yt_discover_search._innertube_search_localized
            result: dict = await search(
                'term', params=None, continuation=None,
                proxy='http://p.test:3128', gl='US', hl='en',
                limiter=limiter,
            )
        self.assertEqual(result, {'ok': 1})
        limiter.acquire.assert_awaited_once_with(
            YouTubeCallType.SEARCH, proxy='http://p.test:3128',
        )


class TestRunPopularDiscoveryMarkets(unittest.IsolatedAsyncioTestCase):
    '''The pass searches only the markets of its terms' language.'''

    async def _jobs(self, term_language: str | None) -> list[tuple]:
        jobs_seen: list[tuple] = []

        async def workers(jobs: list, **kwargs: object):
            del kwargs
            jobs_seen.extend((job.gl, job.hl, job.term) for job in jobs)
            return
            yield

        settings: mock.Mock = mock.Mock()
        settings.discover_markets = 'IN:hi, US:en, MX:es, IN:ta, JP:ja'
        settings.discover_popular_continuations = 0
        settings.youtube_search_concurrency = 1
        settings.proxies = ()
        settings.output_file = None
        with mock.patch(
            'tools.yt_discover_search._build_queue_backends',
            new=mock.AsyncMock(return_value=(None, None, None)),
        ), mock.patch(
            'tools.yt_discover_search._run_search_workers', new=workers,
        ):
            await _run_popular_discovery(
                settings, _LimiterStub(), ['w'],
                term_language=term_language,
            )
        return jobs_seen

    async def test_language_limits_markets(self) -> None:
        jobs: list[tuple] = await self._jobs('ta')
        # 2 markets x 1 term x 2 facets, in priority order.
        self.assertEqual(
            [(gl, hl) for gl, hl, _ in jobs],
            [('US', 'en')] * 2 + [('IN', 'ta')] * 2,
        )

    async def test_unknown_language_searches_all_markets(self) -> None:
        jobs: list[tuple] = await self._jobs(None)
        self.assertEqual(len(jobs), 10)


class TestRunDiscoveryRounds(unittest.IsolatedAsyncioTestCase):
    '''Without --keyword-count or explicit terms, discovery runs
    rounds of random keywords indefinitely.'''

    async def _run(
        self, argv: list[str], *, stop_after: int = 0,
        stdin_terms: list[str] | None = None,
    ) -> tuple[mock.AsyncMock, mock.AsyncMock]:
        from tools import yt_discover_search

        settings: DiscoverSearchSettings = DiscoverSearchSettings(
            _cli_parse_args=argv, _env_file=None,
        )
        calls: list[int] = []

        async def run_pass(*args: object, **kwargs: object) -> int:
            calls.append(1)
            if stop_after and len(calls) >= stop_after:
                raise asyncio.CancelledError()
            return 0

        choose: mock.AsyncMock = mock.AsyncMock(
            side_effect=lambda *a, count, **k: [f'w{i}' for i in range(count)],
        )
        run: mock.AsyncMock = mock.AsyncMock(side_effect=run_pass)
        with mock.patch.object(
            yt_discover_search, 'configure_logging',
        ), mock.patch.object(
            yt_discover_search, '_start_metrics',
        ), mock.patch.object(
            yt_discover_search, 'configure_innertube_executor',
        ), mock.patch.object(
            yt_discover_search.YouTubeRateLimiter, 'get',
        ), mock.patch.object(
            yt_discover_search, 'aclose_pooled_innertube', mock.AsyncMock(),
        ), mock.patch.object(
            yt_discover_search, 'shutdown_innertube_executor',
        ), mock.patch.object(
            yt_discover_search, '_stdin_terms',
            return_value=stdin_terms or [],
        ), mock.patch.object(
            yt_discover_search, 'choose_random_search_terms', choose,
        ), mock.patch.object(
            yt_discover_search, '_run_popular_discovery', run,
        ):
            try:
                await yt_discover_search._run_discovery(settings)
            except asyncio.CancelledError:
                pass
        return choose, run

    async def test_unlimited_runs_rounds_until_stopped(self) -> None:
        from tools import yt_discover_search

        choose: mock.AsyncMock
        run: mock.AsyncMock
        choose, run = await self._run([], stop_after=3)
        self.assertEqual(run.await_count, 3)
        self.assertEqual(choose.await_count, 3)
        self.assertEqual(
            choose.await_args.kwargs['count'],
            yt_discover_search.UNLIMITED_KEYWORD_BATCH,
        )

    async def test_keyword_count_runs_one_pass(self) -> None:
        choose: mock.AsyncMock
        run: mock.AsyncMock
        choose, run = await self._run(['--keyword-count', '7'])
        self.assertEqual(run.await_count, 1)
        self.assertEqual(choose.await_args.kwargs['count'], 7)

    async def test_round_passes_word_language_to_pass(self) -> None:
        choose: mock.AsyncMock
        run: mock.AsyncMock
        choose, run = await self._run(
            ['--random-word-language', 'ta'], stop_after=2,
        )
        self.assertEqual(
            choose.await_args.kwargs['random_word_language'], 'ta',
        )
        self.assertEqual(run.await_args.kwargs['term_language'], 'ta')

    async def test_round_picks_language_once_for_both(self) -> None:
        choose: mock.AsyncMock
        run: mock.AsyncMock
        choose, run = await self._run(['--keyword-count', '2'])
        language: str = choose.await_args.kwargs['random_word_language']
        self.assertTrue(language)
        self.assertEqual(run.await_args.kwargs['term_language'], language)

    async def test_explicit_terms_run_one_pass(self) -> None:
        choose: mock.AsyncMock
        run: mock.AsyncMock
        choose, run = await self._run(['cats', 'dogs'])
        self.assertEqual(run.await_count, 1)
        choose.assert_not_awaited()
        self.assertEqual(run.await_args.args[2], ['cats', 'dogs'])
        self.assertIsNone(run.await_args.kwargs.get('term_language'))

    async def test_stdin_terms_run_one_pass(self) -> None:
        choose: mock.AsyncMock
        run: mock.AsyncMock
        choose, run = await self._run([], stdin_terms=['fish'])
        self.assertEqual(run.await_count, 1)
        choose.assert_not_awaited()
