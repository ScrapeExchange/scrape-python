'''What the YouTube channel and RSS scrapers record about a saved
scrape, and the shared way to save one.'''

import tempfile
import unittest

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.file_management import AssetFileManagement
from scrape_exchange.freshness import (
    FreshnessIndex,
    freshness_index,
    save_scrape,
)
from scrape_exchange.scrape_time import parse_scraped_at, to_version
from scrape_exchange.youtube.channel_record import (
    LocalChannelRecord,
    iter_local_channel_records,
)
from scrape_exchange.youtube.youtube_channel import YouTubeChannel
from tests.unit._fake_freshness import (
    fake_freshness,
    published,
    use_freshness,
    version_of,
)
from tests.unit.test_channel_min_subscribers import (
    yt_rss_scrape as _yt_rss_scrape,
)
from tools import yt_channel_scrape

yt_rss_scrape: ModuleType = _yt_rss_scrape

CHANNEL_ID: str = 'UCabc00000000000000000000'
FULL: str = f'channel-{CHANNEL_ID}.json.br'
PARTIAL: str = f'channel-partial-{CHANNEL_ID}.json.br'
RSS: str = f'channel-rss-{CHANNEL_ID}.json.br'
SCRAPED_AT: datetime = datetime.now(UTC) - timedelta(hours=3)
LATER: str = (SCRAPED_AT + timedelta(hours=1)).isoformat()


class FreshnessTestCase(unittest.IsolatedAsyncioTestCase):

    def setUp(self) -> None:
        directory: tempfile.TemporaryDirectory = (
            tempfile.TemporaryDirectory()
        )
        self.addCleanup(directory.cleanup)
        self.root: Path = Path(directory.name)
        self.fm: AssetFileManagement = AssetFileManagement(directory.name)
        self.redis: Any = fake_freshness(self)
        self.settings: MagicMock = use_freshness(MagicMock())
        self.settings.channel_data_directory = directory.name
        self.settings.channel_min_subscribers = 10
        self.settings.channel_privacy_subscribers = 4000
        self.settings.channel_views_per_subscriber = 100
        self.settings.extra_allowed_domains = frozenset()
        self.settings.freshness_rss_min_subscribers = 100_000

    def index(self) -> FreshnessIndex | None:
        return freshness_index(self.settings, 'test')


class TestSaveScrape(FreshnessTestCase):

    async def save(
        self, name: str, data: dict[str, Any], index: Any,
    ) -> bool:
        return await save_scrape(
            self.fm, name, data, platform='tiktok', entity='creator',
            index=index,
        )

    async def test_publishes_after_write(self) -> None:
        name: str = 'tiktok-creatorid-S1.json.br'
        existed: list[bool] = []
        index: MagicMock = MagicMock(publish=AsyncMock(
            side_effect=lambda *args: existed.append(
                (self.root / name).exists(),
            ),
        ))
        self.assertTrue(await self.save(
            name,
            {'sec_uid': 'S1', 'scraped_timestamp': SCRAPED_AT.isoformat()},
            index,
        ))
        self.assertEqual(existed, [True])
        self.assertEqual(index.publish.await_args.args[1], SCRAPED_AT)

    async def test_lost_scrape_is_not_published(self) -> None:
        name: str = 'tiktok-creatorid-S1.json.br'
        await self.fm.write_file(name, {'scraped_timestamp': LATER})
        self.assertFalse(await self.save(
            name,
            {'sec_uid': 'S1', 'scraped_timestamp': SCRAPED_AT.isoformat()},
            self.index(),
        ))
        self.assertEqual(
            (await self.fm.read_file(name))['scraped_timestamp'], LATER,
        )
        self.assertEqual(await published(self.redis), {})

    async def test_username_file_is_not_compared(self) -> None:
        name: str = 'tiktok-creatorname-alex.json.br'
        await self.fm.write_file(name, {'scraped_timestamp': LATER})
        data: dict[str, Any] = {
            'username': 'alex',
            'scraped_timestamp': SCRAPED_AT.isoformat(),
        }
        self.assertTrue(await self.save(name, data, self.index()))
        self.assertEqual(await self.fm.read_file(name), data)
        self.assertEqual(await published(self.redis), {})

    async def test_write_error_propagates(self) -> None:
        index: MagicMock = MagicMock(publish=AsyncMock())
        with patch(
            'scrape_exchange.file_management.install_scrape',
            side_effect=OSError('disk full'),
        ), self.assertRaisesRegex(OSError, 'disk full'):
            await self.save(
                'tiktok-creatorid-S1.json.br', {
                    'sec_uid': 'S1',
                    'scraped_timestamp': SCRAPED_AT.isoformat(),
                }, index,
            )
        index.publish.assert_not_awaited()

    async def test_works_without_index(self) -> None:
        with self.assertNoLogs(level='WARNING'):
            self.assertTrue(await self.save(
                'tiktok-creatorid-S1.json.br', {
                    'sec_uid': 'S1',
                    'scraped_timestamp': SCRAPED_AT.isoformat(),
                }, None,
            ))


class TestChannelScraper(FreshnessTestCase):

    def channel(self) -> YouTubeChannel:
        channel: YouTubeChannel = YouTubeChannel(
            'channel', channel_id=CHANNEL_ID, with_download_client=False,
        )
        channel.title = 'Title'
        channel.about_page_succeeded = True
        channel.video_ids = {'vid00000001'}
        return channel

    async def persist(self, channel: YouTubeChannel, **kwargs: Any) -> None:
        self.assertTrue(await yt_channel_scrape._persist_scraped_channel(
            self.fm, channel, 'channel', scraped_at=SCRAPED_AT,
            index=self.index(), **kwargs,
        ))

    async def test_complete_channel_is_published(self) -> None:
        await self.persist(self.channel())
        record: dict[str, Any] = await self.fm.read_file(FULL)
        self.assertEqual(
            parse_scraped_at(record['scraped_timestamp']), SCRAPED_AT,
        )
        self.assertEqual(await published(self.redis), {
            f'fresh:1:youtube:full:{CHANNEL_ID}': to_version(SCRAPED_AT),
        })

    async def test_partial_channel_is_not_published(self) -> None:
        failed: YouTubeChannel = self.channel()
        failed.about_page_succeeded = False
        channel: YouTubeChannel
        metadata_only: bool
        for channel, metadata_only in (
            (failed, False), (self.channel(), True),
        ):
            with self.subTest(metadata_only=metadata_only):
                await self.persist(channel, metadata_only=metadata_only)
                self.assertNotIn(
                    'scraped_timestamp', await self.fm.read_file(PARTIAL),
                )
                self.assertFalse((self.root / FULL).exists())
        self.assertEqual(await published(self.redis), {})

    async def test_readers_accept_timestamp(self) -> None:
        await self.persist(self.channel())
        records: list[LocalChannelRecord] = [
            record async for record
            in iter_local_channel_records(self.fm, CHANNEL_ID)
        ]
        self.assertEqual(len(records), 1)
        channel: YouTubeChannel = YouTubeChannel.from_dict(records[0].data)
        self.assertEqual(channel.title, 'Title')
        self.assertNotIn('scraped_timestamp', channel.to_dict())

    async def test_both_paths_use_the_time_before_the_scrape(self) -> None:
        requested: list[datetime] = []

        async def scrape(*args: Any, **kwargs: Any) -> Any:
            requested.append(datetime.now(UTC))
            return None

        async def scrape_list(*args: Any, **kwargs: Any) -> Any:
            await scrape()
            return True, None

        persist: AsyncMock = AsyncMock(return_value=True)
        with (
            patch.multiple(
                yt_channel_scrape,
                YouTubeChannel=MagicMock(
                    side_effect=lambda *a, **k: self.channel(),
                ),
                _try_scrape_channel=scrape_list,
                _try_scrape_channel_typed=scrape,
                _apply_privacy_limits=AsyncMock(return_value=False),
                _persist_scraped_channel=persist,
                enrich_channel_category=AsyncMock(),
                set_channel_country=AsyncMock(),
            ),
        ):
            extra: dict[str, str] = {'channel_id': CHANNEL_ID}
            await yt_channel_scrape._do_scrape_channel_to_disk(
                self.settings, self.fm, CHANNEL_ID, FULL, extra,
            )
            await yt_channel_scrape._do_scrape_channel_to_disk_typed(
                self.settings, self.fm, 'channel', FULL, extra,
                exchange_video_ids=MagicMock(),
            )
        self.assertEqual(persist.await_count, 2)
        call: Any
        before: datetime
        for call, before in zip(
            persist.await_args_list, requested, strict=True,
        ):
            self.assertLess(call.kwargs['scraped_at'], before)
            self.assertIsNotNone(call.kwargs['index'])


class TestRssScraper(FreshnessTestCase):

    def record(self, subscribers: int | None) -> dict[str, Any]:
        record: dict[str, Any] = {'channel_id': CHANNEL_ID, 'title': 'T'}
        if subscribers is not None:
            record['subscriber_count'] = subscribers
        return record

    async def write(
        self, subscribers: int | None, suffix: str = '',
    ) -> None:
        record: dict[str, Any] = self.record(subscribers)
        await yt_rss_scrape._write_channel(
            record, self.settings, suffix, scraped_at=SCRAPED_AT,
        )
        self.assertEqual(record, self.record(subscribers))

    async def test_publication_limit(self) -> None:
        limit: int
        subscribers: int | None
        expected: bool
        for limit, subscribers, expected in (
            (100_000, 100_000, True), (100_000, 99_999, False),
            (100_000, None, False), (0, 0, True), (0, None, False),
        ):
            with self.subTest(limit=limit, subscribers=subscribers):
                await self.redis.flushall()
                self.settings.freshness_rss_min_subscribers = limit
                await self.write(subscribers)
                record: dict[str, Any] = await self.fm.read_file(RSS)
                self.assertEqual(
                    version_of(record), to_version(SCRAPED_AT),
                )
                self.assertEqual(
                    await published(self.redis),
                    {
                        f'fresh:1:youtube:rss:{CHANNEL_ID}':
                            to_version(SCRAPED_AT),
                    } if expected else {},
                )

    async def test_newer_file_is_kept(self) -> None:
        await self.fm.write_file(RSS, {'scraped_timestamp': LATER})
        subscribers: int
        for subscribers in (5, 200_000):
            with self.subTest(subscribers=subscribers):
                await self.write(subscribers)
                self.assertEqual(
                    await self.fm.read_file(RSS),
                    {'scraped_timestamp': LATER},
                )
        self.assertEqual(await published(self.redis), {})

    async def test_low_subs_file_is_unchanged(self) -> None:
        self.settings.freshness_rss_min_subscribers = 0
        await self.write(3, '.low_subs')
        self.assertEqual(
            await self.fm.read_file(f'{RSS}.low_subs'), self.record(3),
        )
        self.assertEqual(await published(self.redis), {})

    async def test_timestamp_is_added_after_validation(self) -> None:
        requested: list[datetime] = []

        async def browse() -> dict[str, Any]:
            requested.append(datetime.now(UTC))
            return {'metadata': {'channelMetadataRenderer': {'title': 'T'}}}

        validator: MagicMock = MagicMock()
        validator.validate.side_effect = lambda record: (
            'unexpected field' if 'scraped_timestamp' in record else None
        )
        started: datetime = datetime.now(UTC)
        with patch.multiple(
            yt_rss_scrape, YouTubeChannelTabs=MagicMock(
                return_value=MagicMock(browse_channel=browse),
            ), canonical_handle_from_browse=MagicMock(return_value='t'),
        ), patch.multiple(
            yt_rss_scrape.YouTubeChannel,
            parse_subscriber_count_with_outcome=MagicMock(
                return_value=(200_000, 'found'),
            ),
            parse_view_count=MagicMock(return_value=1),
            parse_video_count=MagicMock(return_value=1),
        ):
            self.assertTrue((await yt_rss_scrape.update_channel(
                't', CHANNEL_ID, AsyncMock(), AsyncMock(), validator,
                settings=self.settings,
            ))[0])
        validator.validate.assert_called_once()
        record: dict[str, Any] = await self.fm.read_file(RSS)
        scraped_at: datetime | None = parse_scraped_at(
            record['scraped_timestamp'],
        )
        assert scraped_at is not None
        self.assertLessEqual(started, scraped_at)
        self.assertLess(scraped_at, requested[0])


if __name__ == '__main__':
    unittest.main()
