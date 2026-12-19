'''Scrape-phase tests for the new queue path.'''

import asyncio
import json
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scrape_exchange.channel_scrape_queue import (
    LISTING_RESUME_FIELD,
    VIDEO_IDS_ENUMERATED_FIELD,
    ChannelScrapeProgress,
    ChannelState,
)
from scrape_exchange.youtube.channel_identity import (
    ChannelNotFoundError,
)
from scrape_exchange.watchdog import Watchdog


# A channel that has been scraped before and already had its one full
# enumeration, so re-scrapes follow the normal decision logic.
_ENUMERATED: dict[str, str] = {VIDEO_IDS_ENUMERATED_FIELD: '1790000000'}


def _mock_queue() -> AsyncMock:
    queue: AsyncMock = AsyncMock()
    queue.get_scrape_progress.return_value = ChannelScrapeProgress(1, 11)
    queue.get_meta.return_value = dict(_ENUMERATED)
    return queue


class ScrapePhaseTestCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        # These tests isolate channel outcomes. Real video delivery and
        # Redis progress are covered in test_channel_video_refresh.
        self.enterContext(patch(
            'tools.yt_channel_scrape.queue_channel_videos',
            new_callable=AsyncMock,
        ))


def _mock_settings() -> MagicMock:
    s = MagicMock()
    s.channel_unavailable_hard_threshold = 3
    s.channel_not_found_terminal_threshold = 3
    s.channel_not_found_retry_seconds = 3600
    s.exchange_url = 'https://scrape.exchange'
    s.channel_min_subscribers = 10
    s.channel_privacy_subscribers = 4000
    s.channel_views_per_subscriber = 100
    s.extra_allowed_domains = frozenset()
    s.youtube_rescrape_min_subscribers = 0
    return s


def _mock_channel(
    *,
    subscriber_count: int | None = 1_000_000,
    video_count: int | None = 1,
    title: str | None = 'Channel',
    channel_handle: str | None = 'channel',
    view_count: int | None = None,
) -> MagicMock:
    channel = MagicMock()
    channel.subscriber_count = subscriber_count
    channel.view_count = view_count
    channel.video_count = video_count
    channel.video_ids = {'video-id'}
    channel.video_ids_complete = True
    channel.video_listing_complete = True
    channel.listing_state = {}
    channel.partial_error = None
    channel.channel_id = 'UCabc00000000000000000000'
    channel.channel_handle = channel_handle
    channel.title = title
    return channel


class TestChannelEndState(unittest.TestCase):

    def test_topic_channel_has_no_end_state(self) -> None:
        from tools.yt_channel_scrape import _channel_end_state

        # A topic channel is exempt from the privacy rules, so neither
        # low subscribers nor a title-derived topic state applies.
        self.assertIsNone(_channel_end_state(_mock_channel(
            subscriber_count=0,
            title='Bulldog - Topic',
        )))

    def test_topic_handle_alone_is_not_topic(self) -> None:
        # Only a ' - Topic' title makes a topic channel: a personal
        # channel whose handle ends in '-topic' keeps the privacy rules.
        from tools.yt_channel_scrape import _channel_end_state

        self.assertEqual(
            _channel_end_state(_mock_channel(
                subscriber_count=None,
                title='Artist',
                channel_handle='artist-topic',
            )),
            ChannelState.LOW_SUBS,
        )

    def test_unknown_counts_mark_low_subs(self) -> None:
        from tools.yt_channel_scrape import _channel_end_state

        self.assertEqual(
            _channel_end_state(_mock_channel(
                subscriber_count=None,
                video_count=None,
            )),
            ChannelState.LOW_SUBS,
        )


class TestScrapeOne(
    ScrapePhaseTestCase,
):

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_success_updates_tier(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        channel = _mock_channel(subscriber_count=1_000_000)
        mock_scrape.return_value = channel
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.update_tier.assert_awaited_once()
        kwargs = queue.update_tier.await_args.kwargs
        self.assertEqual(kwargs['sub_count'], 1_000_000)
        queue.set_meta.assert_awaited_once_with(
            'i:UCabc00000000000000000000',
            subscriber_count='1000000',
        )

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_missing_count_marked_not_public_is_counted(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = True
        mock_scrape.return_value = _mock_channel(
            subscriber_count=None, view_count=10**9,
        )
        queue = _mock_queue()
        # After update_tier the queue has marked the count not public
        # and cleared the retry flags.
        queue.get_meta.side_effect = lambda member: (
            {**_ENUMERATED, 'subscriber_count_not_public': '1'}
            if queue.update_tier.await_count else dict(_ENUMERATED)
        )
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools import yt_channel_scrape

        outcomes: MagicMock = MagicMock()
        with patch.object(
            yt_channel_scrape, 'CHANNEL_SCRAPE_OUTCOMES', outcomes,
        ):
            await yt_channel_scrape._scrape_one_queued(
                'UCabc00000000000000000000',
                queue=queue,
                settings=_mock_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
            )

        outcomes.labels.assert_any_call(
            outcome='subscriber_count_not_public',
        )

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_missing_subscriber_count_completes_scrape(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = True
        mock_scrape.return_value = _mock_channel(
            subscriber_count=None, view_count=10**9,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )

        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )

        queue.update_tier.assert_awaited_once()
        self.assertIsNone(queue.update_tier.await_args.kwargs['sub_count'])
        queue.retry_missing_subscriber_count.assert_not_awaited()
        queue.set_meta.assert_awaited_once_with(
            'i:UCabc00000000000000000000',
            view_count=str(10**9),
        )
        queue.clear_force_rescrape.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_low_subscribers_marks_terminal(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_scrape.return_value = _mock_channel(
            subscriber_count=9,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark.assert_awaited_once()
        self.assertEqual(
            queue.mark.await_args.kwargs['state'],
            ChannelState.LOW_SUBS,
        )
        queue.update_tier.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_ten_subscribers_remains_schedulable(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_scrape.return_value = _mock_channel(
            subscriber_count=10,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark.assert_not_awaited()
        queue.update_tier.assert_awaited_once()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_no_videos_marks_terminal(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_scrape.return_value = _mock_channel(
            subscriber_count=10,
            video_count=0,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark.assert_awaited_once()
        self.assertEqual(
            queue.mark.await_args.kwargs['state'],
            ChannelState.NO_VIDEOS,
        )
        queue.update_tier.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_redirect_to_system_page_marks_removed(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.channel_errors import (
            ChannelRedirectedError,
        )
        store: str = 'UClgRkhTL3_hImCAmdLfDE4g'
        mock_exists.return_value = False
        mock_scrape.side_effect = ChannelRedirectedError(
            'UCabc00000000000000000000', store,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import _scrape_one_queued

        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )

        queue.enqueue_new.assert_not_awaited()
        kwargs: dict = queue.mark.await_args.kwargs
        self.assertEqual(kwargs['state'], ChannelState.REMOVED)
        self.assertEqual(kwargs['extra'], {'redirected_to': store})

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_redirect_marks_moved_and_queues_target(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.channel_errors import (
            ChannelRedirectedError,
        )
        target: str = 'UCWpk9PSGHoJW1hZT4egxTNQ'
        mock_exists.return_value = False
        mock_scrape.side_effect = ChannelRedirectedError(
            'UCabc00000000000000000000', target,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import _scrape_one_queued

        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )

        queue.enqueue_new.assert_awaited_once_with(
            target, source='channel_redirect',
        )
        queue.mark.assert_awaited_once()
        kwargs: dict = queue.mark.await_args.kwargs
        self.assertEqual(
            queue.mark.await_args.args[0], 'i:UCabc00000000000000000000',
        )
        self.assertEqual(kwargs['state'], ChannelState.MOVED)
        self.assertEqual(kwargs['extra'], {'moved_to': target})
        queue.update_tier.assert_not_called()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_not_found_marks(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_scrape.side_effect = ChannelNotFoundError(
            '404',
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        (
            queue.mark_not_found_confirmed
            .assert_awaited_once_with(
                'i:UCabc00000000000000000000',
                last_error='404',
            )
        )
        queue.update_tier.assert_not_called()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_no_content_with_unknown_video_count_is_retryable(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        channel = MagicMock()
        channel.subscriber_count = None
        channel.view_count = 10**9
        channel.video_count = None
        channel.channel_id = 'UCabc00000000000000000000'
        channel.channel_handle = 'empty'
        channel.title = 'Empty Channel'
        from tools.yt_channel_scrape import (
            ChannelNoContentError,
            _scrape_one_queued,
        )
        mock_scrape.side_effect = ChannelNoContentError(
            'scraped but has no content',
            channel,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'empty'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark_not_found_confirmed.assert_not_awaited()
        queue.mark.assert_not_awaited()
        queue.mark_soft_unavailable.assert_awaited_once_with(
            'UCabc00000000000000000000',
            last_error='scraped but has no content',
        )
        queue.update_tier.assert_not_called()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_no_content_with_positive_video_count_is_retryable(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        channel = MagicMock()
        channel.subscriber_count = None
        channel.view_count = 10**9
        channel.video_count = 37
        channel.channel_id = 'UCabc00000000000000000000'
        channel.channel_handle = 'active'
        channel.title = 'Active Channel'
        from tools.yt_channel_scrape import (
            ChannelNoContentError,
            _scrape_one_queued,
        )
        mock_scrape.side_effect = ChannelNoContentError(
            'scraped but has no content',
            channel,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'active'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark_not_found_confirmed.assert_not_awaited()
        queue.mark.assert_not_awaited()
        queue.mark_soft_unavailable.assert_awaited_once_with(
            'UCabc00000000000000000000',
            last_error='scraped but has no content',
        )
        queue.update_tier.assert_not_called()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_no_content_with_zero_video_count_marks_no_videos(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        channel = MagicMock()
        channel.subscriber_count = None
        channel.view_count = 10**9
        channel.video_count = 0
        channel.channel_id = 'UCabc00000000000000000000'
        channel.channel_handle = 'empty'
        channel.title = 'Empty Channel'
        from tools.yt_channel_scrape import (
            ChannelNoContentError,
            _scrape_one_queued,
        )
        mock_scrape.side_effect = ChannelNoContentError(
            'scraped but has no content',
            channel,
        )
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'empty'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark_not_found_confirmed.assert_not_awaited()
        queue.mark.assert_awaited_once()
        self.assertEqual(
            queue.mark.await_args.kwargs['state'],
            ChannelState.NO_VIDEOS,
        )
        queue.update_tier.assert_not_called()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_transient_soft_unavailable(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_scrape.side_effect = OSError('timeout')
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark_soft_unavailable.assert_awaited_once()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_terminal_page_message_stays_soft_unavailable(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        message: str = (
            'This channel was removed because it violated our '
            'Community Guidelines.'
        )
        mock_exists.return_value = False
        mock_scrape.side_effect = RuntimeError(message)
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        queue.mark_soft_unavailable.assert_awaited_once_with(
            'UCabc00000000000000000000',
            last_error=message,
        )
        queue.mark.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_no_handle_scrapes_by_id_not_unresolved(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        # A missing creator_map handle no longer diverts the channel to
        # the terminal 'unresolved' state; it is scraped by channel_id.
        mock_exists.return_value = False
        channel = MagicMock()
        channel.subscriber_count = 5
        channel.channel_id = 'UCabc00000000000000000000'
        channel.channel_handle = None
        channel.title = None
        mock_scrape.return_value = channel
        queue = _mock_queue()
        creator_map = AsyncMock()
        creator_map.get.return_value = None
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        mock_scrape.assert_awaited_once()
        for call in queue.mark.await_args_list:
            self.assertNotEqual(
                call.kwargs.get('state'),
                ChannelState.UNRESOLVED,
            )


class TestRescrapeGate(
    ScrapePhaseTestCase,
):

    def _gate_settings(self, floor: int = 100000) -> MagicMock:
        settings: MagicMock = _mock_settings()
        settings.youtube_rescrape_min_subscribers = floor
        return settings

    def _small_meta(self) -> dict[str, str]:
        return {
            **_ENUMERATED,
            'state': 'scheduled',
            'successful_scrapes': '1',
            'subscriber_count': '99999',
        }

    @patch(
        'tools.yt_channel_scrape._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape.check_channel_migration',
        new_callable=AsyncMock,
    )
    async def test_skip_before_exchange_and_progress(
        self,
        mock_migration: AsyncMock,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.rescrape import MigrationResult
        from tools.yt_channel_scrape import _scrape_one_queued

        mock_migration.return_value = MigrationResult(
            outcome='not_migrated', exchange_exists=False,
        )
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = self._small_meta()
        queue.defer_scheduled.return_value = True
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=self._gate_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
            exchange_client=MagicMock(
                authenticated_username='account',
                exchange_url='https://scrape.exchange',
            ),
        )
        queue.defer_scheduled.assert_awaited_once()
        delay: int = queue.defer_scheduled.await_args.kwargs['delay_seconds']
        self.assertGreaterEqual(delay, 86400)
        self.assertLessEqual(delay, 95040)
        queue.get_scrape_progress.assert_not_awaited()
        queue.set_meta.assert_not_awaited()
        queue.update_tier.assert_not_awaited()
        queue.mark.assert_not_awaited()
        mock_exists.assert_not_awaited()
        mock_scrape.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape.check_channel_migration',
        new_callable=AsyncMock,
    )
    async def test_missing_count_on_legacy_storage_defers(
        self,
        mock_migration: AsyncMock,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.rescrape import MigrationResult
        from tools.yt_channel_scrape import _scrape_one_queued

        mock_migration.return_value = MigrationResult(
            outcome='not_migrated', exchange_exists=True,
            has_legacy_path=True,
        )
        queue: AsyncMock = _mock_queue()
        meta = self._small_meta()
        del meta['subscriber_count']
        queue.get_meta.return_value = meta
        queue.defer_scheduled.return_value = True
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=self._gate_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
            exchange_client=MagicMock(
                authenticated_username='account',
                exchange_url='https://scrape.exchange',
            ),
        )
        queue.defer_scheduled.assert_awaited_once()
        delay: int = queue.defer_scheduled.await_args.kwargs['delay_seconds']
        self.assertGreaterEqual(delay, 86400)
        self.assertLessEqual(delay, 95040)
        queue.get_scrape_progress.assert_not_awaited()
        queue.set_meta.assert_not_awaited()
        queue.update_tier.assert_not_awaited()
        queue.mark.assert_not_awaited()
        mock_exists.assert_not_awaited()
        mock_scrape.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_unknown_defers_exactly_one_week(
        self,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        import httpx2

        from scrape_exchange.youtube.rescrape import (
            UNKNOWN_MIGRATION_DELAY_SECONDS,
        )
        from tools.yt_channel_scrape import _scrape_one_queued

        self.assertEqual(UNKNOWN_MIGRATION_DELAY_SECONDS, 604800)
        # A real httpx2 429 whose Retry-After is longer than a week
        # (1209600 seconds): the worker boundary runs the real
        # migration check, classifies the response unknown and
        # defers exactly once by the fixed one-week delay, skipping
        # all progress and scrape work.
        request = httpx2.Request('GET', 'https://scrape.exchange/x')
        response = httpx2.Response(
            429, request=request, headers={'Retry-After': '1209600'},
        )
        error = httpx2.HTTPStatusError(
            'rate limited', request=request, response=response,
        )
        with patch(
            'scrape_exchange.scrape_api.get_data_by_content',
            new=AsyncMock(side_effect=error),
        ):
            queue: AsyncMock = _mock_queue()
            queue.get_meta.return_value = self._small_meta()
            queue.defer_scheduled.return_value = True
            creator_map = AsyncMock()
            creator_map.get.return_value = 'foo'
            # Bypass the Dragonfly membership cache so the real
            # lookup runs against the mocked content endpoint.
            creator_map.redis_client = None
            await _scrape_one_queued(
                'UCabc00000000000000000000',
                queue=queue,
                settings=self._gate_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
                exchange_client=MagicMock(
                    authenticated_username='account',
                    exchange_url='https://scrape.exchange',
                ),
            )
        queue.defer_scheduled.assert_awaited_once()
        delay: int = (
            queue.defer_scheduled.await_args.kwargs[
                'delay_seconds'
            ]
        )
        self.assertEqual(delay, UNKNOWN_MIGRATION_DELAY_SECONDS)
        queue.get_scrape_progress.assert_not_awaited()
        queue.set_meta.assert_not_awaited()
        queue.update_tier.assert_not_awaited()
        queue.mark.assert_not_awaited()
        mock_exists.assert_not_awaited()
        mock_scrape.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape.check_channel_migration',
        new_callable=AsyncMock,
    )
    async def test_migrated_api_match_reuses_existence(
        self,
        mock_migration: AsyncMock,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.rescrape import MigrationResult
        from tools.yt_channel_scrape import _scrape_one_queued

        mock_migration.return_value = MigrationResult(
            outcome='migrated', exchange_exists=True,
        )
        mock_scrape.return_value = _mock_channel(
            subscriber_count=1_000_000,
        )
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = self._small_meta()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=self._gate_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
            exchange_client=MagicMock(
                authenticated_username='account',
                exchange_url='https://scrape.exchange',
            ),
        )
        mock_exists.assert_not_awaited()
        mock_scrape.assert_awaited_once()
        queue.get_scrape_progress.assert_awaited_once()

    @patch(
        'tools.yt_channel_scrape._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._worker_sleep',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape.check_channel_migration',
        new_callable=AsyncMock,
    )
    async def test_deferral_errors_never_mark_unavailable(
        self,
        mock_migration: AsyncMock,
        mock_sleep: AsyncMock,
        mock_scrape: AsyncMock,
        mock_exists: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.rescrape import MigrationResult
        from tools.yt_channel_scrape import _scrape_one_queued

        mock_migration.return_value = MigrationResult(
            outcome='not_migrated',
        )
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = self._small_meta()
        queue.defer_scheduled.side_effect = RuntimeError('redis down')
        queue.requeue_interrupted.return_value = True
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=self._gate_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
            exchange_client=MagicMock(
                authenticated_username='account',
                exchange_url='https://scrape.exchange',
            ),
        )
        queue.mark_soft_unavailable.assert_not_awaited()
        queue.requeue_interrupted.assert_awaited_once()
        mock_sleep.assert_awaited_once()
        mock_scrape.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape.check_channel_migration',
        new_callable=AsyncMock,
    )
    async def test_stale_deferral_is_counted_not_requeued(
        self,
        mock_migration: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.rescrape import MigrationResult
        from tools.yt_channel_scrape import _scrape_one_queued

        mock_migration.return_value = MigrationResult(
            outcome='not_migrated',
        )
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = self._small_meta()
        queue.defer_scheduled.return_value = False
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=self._gate_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
            exchange_client=MagicMock(
                authenticated_username='account',
                exchange_url='https://scrape.exchange',
            ),
        )
        queue.mark_soft_unavailable.assert_not_awaited()
        queue.requeue_interrupted.assert_not_awaited()

    @patch(
        'tools.yt_channel_scrape.check_channel_migration',
        new_callable=AsyncMock,
    )
    async def test_cancellation_propagates(
        self,
        mock_migration: AsyncMock,
    ) -> None:
        from scrape_exchange.youtube.rescrape import MigrationResult
        from tools.yt_channel_scrape import _scrape_one_queued

        mock_migration.return_value = MigrationResult(
            outcome='not_migrated',
        )
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = self._small_meta()
        queue.defer_scheduled.side_effect = asyncio.CancelledError()
        creator_map = AsyncMock()
        creator_map.get.return_value = 'foo'
        with self.assertRaises(asyncio.CancelledError):
            await _scrape_one_queued(
                'UCabc00000000000000000000',
                queue=queue,
                settings=self._gate_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
                exchange_client=MagicMock(
                    authenticated_username='account',
                    exchange_url='https://scrape.exchange',
                ),
            )
        queue.mark_soft_unavailable.assert_not_awaited()

    def test_startup_requires_authenticated_account(self) -> None:
        from tools.yt_channel_scrape import _validate_rescrape_startup

        settings: MagicMock = self._gate_settings()
        with self.assertRaises(SystemExit):
            _validate_rescrape_startup(settings, None)
        with self.assertRaises(SystemExit):
            _validate_rescrape_startup(
                settings, MagicMock(authenticated_username=None),
            )
        _validate_rescrape_startup(
            settings, MagicMock(authenticated_username='account'),
        )
        settings.youtube_rescrape_min_subscribers = 0
        _validate_rescrape_startup(settings, None)

    async def test_startup_refuses_unsupported_server(self) -> None:
        from scrape_exchange.channel_scrape_queue import (
            DelayedReleaseUnsupported,
        )
        from tools.yt_channel_scrape import (
            _validate_rescrape_server_capability,
        )

        queue: AsyncMock = AsyncMock()
        queue.require_delayed_release.side_effect = (
            DelayedReleaseUnsupported('old server')
        )
        with self.assertRaises(SystemExit):
            await _validate_rescrape_server_capability(
                queue, self._gate_settings(),
            )
        settings: MagicMock = self._gate_settings()
        settings.youtube_rescrape_min_subscribers = 0
        await _validate_rescrape_server_capability(queue, settings)
        self.assertEqual(queue.require_delayed_release.await_count, 1)


class TestScrapeWorkers(
    unittest.IsolatedAsyncioTestCase,
):
    def setUp(self) -> None:
        self.watchdog = Watchdog(loop_timeout=0.0, work_timeout=0.0)
        self.watchdog.touch_work = MagicMock()
        Watchdog.set_instance(self.watchdog)

    def tearDown(self) -> None:
        Watchdog.reset()

    @patch(
        'tools.yt_channel_scrape._scrape_one_queued',
        new_callable=AsyncMock,
    )
    async def test_workers_keep_claiming_while_peer_is_slow(
        self,
        mock_scrape: AsyncMock,
    ) -> None:
        slow_started: asyncio.Event = asyncio.Event()
        fast_completed: asyncio.Event = asyncio.Event()
        unblock_slow: asyncio.Event = asyncio.Event()
        pop_count: int = 0

        async def pop_scheduled(
            count: int,
            *,
            now: float,
        ) -> list[str]:
            nonlocal pop_count
            self.assertEqual(count, 1)
            self.assertGreater(now, 0.0)
            pop_count += 1
            if pop_count == 1:
                return ['UCslow']
            if pop_count == 2:
                return ['UCfast']
            return []

        async def scrape_one(channel_id: str, **kwargs) -> None:
            if channel_id == 'UCslow':
                slow_started.set()
                await unblock_slow.wait()
                return
            if channel_id == 'UCfast':
                fast_completed.set()
                return
            self.fail(f'unexpected channel_id {channel_id}')

        mock_scrape.side_effect = scrape_one
        settings = _mock_settings()
        settings.channel_queue_idle_poll_seconds = 0.01
        shutdown_event: asyncio.Event = asyncio.Event()
        queue = _mock_queue()
        queue.pop_scheduled.side_effect = pop_scheduled
        active_started_at: dict[str, float] = {}
        completed_count: int = 0

        def record_completed() -> None:
            nonlocal completed_count
            completed_count += 1

        from tools.yt_channel_scrape import (
            _scrape_scheduled_worker,
        )
        tasks: list[asyncio.Task[None]] = [
            asyncio.create_task(
                _scrape_scheduled_worker(
                    worker_index=index,
                    queue=queue,
                    settings=settings,
                    fm=MagicMock(),
                    creator_map_backend=AsyncMock(),
                    http_client=MagicMock(),
                    shutdown_event=shutdown_event,
                    active_started_at=active_started_at,
                    record_completed=record_completed,
                )
            )
            for index in range(2)
        ]
        try:
            await slow_started.wait()
            await fast_completed.wait()
            self.assertEqual(completed_count, 1)
            self.assertIn('0:UCslow', active_started_at)
        finally:
            shutdown_event.set()
            unblock_slow.set()
            await asyncio.gather(*tasks)

        self.assertEqual(mock_scrape.await_count, 2)
        self.assertEqual(completed_count, 2)

    @patch(
        'tools.yt_channel_scrape._scrape_one_queued',
        new_callable=AsyncMock,
    )
    async def test_unexpected_scrape_error_marks_soft_unavailable(
        self,
        mock_scrape: AsyncMock,
    ) -> None:
        mock_scrape.side_effect = RuntimeError('redis pool saturated')
        settings = _mock_settings()
        settings.channel_queue_idle_poll_seconds = 0.01
        shutdown_event: asyncio.Event = asyncio.Event()
        queue = _mock_queue()
        queue.pop_scheduled.return_value = ['UC1']
        active_started_at: dict[str, float] = {}

        def record_completed() -> None:
            shutdown_event.set()

        from tools.yt_channel_scrape import (
            _scrape_scheduled_worker,
        )

        await _scrape_scheduled_worker(
            worker_index=0,
            queue=queue,
            settings=settings,
            fm=MagicMock(),
            creator_map_backend=AsyncMock(),
            http_client=MagicMock(),
            shutdown_event=shutdown_event,
            active_started_at=active_started_at,
            record_completed=record_completed,
        )

        queue.mark_soft_unavailable.assert_awaited_once_with(
            'UC1',
            last_error='redis pool saturated',
        )
        self.assertGreaterEqual(
            self.watchdog.touch_work.call_count,
            1,
        )

    @patch(
        'tools.yt_channel_scrape._scrape_one_queued',
        new_callable=AsyncMock,
    )
    async def test_cancelled_scrape_requeues_channel(
        self,
        mock_scrape: AsyncMock,
    ) -> None:
        started: asyncio.Event = asyncio.Event()

        async def scrape_one(channel_id: str, **kwargs) -> None:
            started.set()
            await asyncio.Event().wait()

        mock_scrape.side_effect = scrape_one
        settings = _mock_settings()
        settings.channel_queue_idle_poll_seconds = 0.01
        queue = _mock_queue()
        queue.pop_scheduled.return_value = ['UC1']
        from tools.yt_channel_scrape import (
            _scrape_scheduled_worker,
        )
        task: asyncio.Task[None] = asyncio.create_task(
            _scrape_scheduled_worker(
                worker_index=0,
                queue=queue,
                settings=settings,
                fm=MagicMock(),
                creator_map_backend=AsyncMock(),
                http_client=MagicMock(),
                shutdown_event=asyncio.Event(),
                active_started_at={},
                record_completed=MagicMock(),
            )
        )
        await started.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        queue.requeue_interrupted.assert_awaited_once()
        self.assertEqual(
            queue.requeue_interrupted.await_args.args, ('UC1',),
        )
        queue.mark_soft_unavailable.assert_not_awaited()

    async def test_long_running_workers_report_progress(self) -> None:
        active_started_at: dict[str, float] = {
            '0:UCslow': 1.0,
        }
        shutdown_event: asyncio.Event = asyncio.Event()

        from tools.yt_channel_scrape import (
            _report_scrape_worker_progress,
        )

        with patch(
            'tools.yt_channel_scrape.'
            'CHANNEL_BATCH_PROGRESS_INTERVAL_SECONDS',
            0.01,
        ):
            with self.assertLogs(level='INFO') as logs:
                reporter: asyncio.Task[None] = asyncio.create_task(
                    _report_scrape_worker_progress(
                        active_started_at,
                        get_completed_count=lambda: 3,
                        worker_count=4,
                        shutdown_event=shutdown_event,
                    ),
                )
                await asyncio.sleep(0.03)
                shutdown_event.set()
                await reporter

        self.assertIn(
            'channel scrape worker progress',
            '\n'.join(logs.output),
        )
        self.assertGreaterEqual(
            self.watchdog.touch_work.call_count,
            1,
        )

    async def test_worker_count_keeps_existing_proxy_floor(
        self,
    ) -> None:
        settings = _mock_settings()
        settings.channel_concurrency = 2
        settings.proxies = ['p1', 'p2', 'p3']
        from tools.yt_channel_scrape import (
            _channel_scrape_worker_count,
        )

        self.assertEqual(
            _channel_scrape_worker_count(settings),
            3,
        )


class TestTypedScrape(
    unittest.IsolatedAsyncioTestCase,
):

    async def test_success_metric_uses_channel_status(self) -> None:
        channel: MagicMock = MagicMock()
        channel.subscriber_count = 1_000_000
        channel.view_count = None
        channel.channel_id = 'UCabc00000000000000000000'
        channel.channel_handle = 'channel'
        channel.about_page_succeeded = True
        channel.partial_error = None
        settings: MagicMock = _mock_settings()
        settings.channel_data_directory = '/tmp'
        from tools.yt_channel_scrape import (
            _do_scrape_channel_to_disk_typed,
        )

        with (
            patch(
                'tools.yt_channel_scrape.YouTubeChannel',
                return_value=channel,
            ),
            patch(
                'tools.yt_channel_scrape'
                '._try_scrape_channel_typed',
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                'tools.yt_channel_scrape._persist_scraped_channel',
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                'tools.yt_channel_scrape.METRIC_CHANNELS_SCRAPED',
            ) as completed,
            patch(
                'tools.yt_channel_scrape.observe_scrape',
            ),
        ):
            await _do_scrape_channel_to_disk_typed(
                settings,
                MagicMock(),
                'channel',
                'channel-UCabc00000000000000000000.json.br',
                {
                    'channel_id': 'UCabc00000000000000000000',
                    'channel_status': 'existing',
                },
                metadata_only=True,
                exchange_video_ids=MagicMock(),
            )

        self.assertEqual(
            completed.labels.call_args.kwargs['channel_status'],
            'existing',
        )

    @patch(
        'tools.yt_channel_scrape._apply_privacy_limits',
        new_callable=AsyncMock,
        return_value=False,
    )
    @patch(
        'tools.yt_channel_scrape._persist_scraped_channel',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._channel_has_no_content',
        return_value=True,
    )
    @patch(
        'tools.yt_channel_scrape._try_scrape_channel_typed',
        new_callable=AsyncMock,
    )
    async def test_no_content_raises_distinct_error(
        self,
        mock_try: AsyncMock,
        mock_no_content: MagicMock,
        mock_persist: AsyncMock,
        _mock_privacy: AsyncMock,
    ) -> None:
        mock_try.return_value = None
        settings = _mock_settings()
        settings.channel_data_directory = '/tmp'
        from tools.yt_channel_scrape import (
            ChannelNoContentError,
            _do_scrape_channel_to_disk_typed,
        )
        with self.assertRaises(ChannelNoContentError):
            await _do_scrape_channel_to_disk_typed(
                settings,
                MagicMock(),
                'empty',
                'channel-UCabc00000000000000000000.json.br',
                {'channel_id': 'UCabc00000000000000000000'},
                metadata_only=False,
                exchange_video_ids=MagicMock(),
            )
        mock_no_content.assert_called_once()
        mock_persist.assert_not_awaited()


class TestExistenceCheck(
    ScrapePhaseTestCase,
):

    async def test_not_found_response_returns_missing(self) -> None:
        http_client: AsyncMock = AsyncMock()
        response: MagicMock = MagicMock()
        response.status_code = 404
        http_client.get.return_value = response
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIs(result, False)

    async def test_transport_error_returns_unknown(self) -> None:
        http_client: AsyncMock = AsyncMock()
        http_client.get.side_effect = OSError('network error')
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIsNone(result)

    @patch(
        'tools.yt_channel_scrape'
        '._EXCHANGE_CHECK_RETRY_BACKOFF_SECONDS',
        0,
    )
    async def test_transport_error_retried_then_success(
        self,
    ) -> None:
        http_client: AsyncMock = AsyncMock()
        missing: MagicMock = MagicMock()
        missing.status_code = 404
        http_client.get.side_effect = [
            OSError('network error'),
            missing,
        ]
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIs(result, False)
        self.assertEqual(http_client.get.await_count, 2)

    @patch(
        'tools.yt_channel_scrape'
        '._EXCHANGE_CHECK_RETRY_BACKOFF_SECONDS',
        0,
    )
    async def test_transport_error_both_attempts_fail(
        self,
    ) -> None:
        http_client: AsyncMock = AsyncMock()
        http_client.get.side_effect = OSError('network error')
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIsNone(result)
        self.assertEqual(http_client.get.await_count, 2)

    @patch(
        'tools.yt_channel_scrape'
        '._EXCHANGE_CHECK_RETRY_BACKOFF_SECONDS',
        0,
    )
    async def test_transient_502_retried_then_exists(
        self,
    ) -> None:
        http_client: AsyncMock = AsyncMock()
        bad_gateway: MagicMock = MagicMock()
        bad_gateway.status_code = 502
        exists: MagicMock = MagicMock()
        exists.status_code = 200
        exists.json.return_value = {'total_count': 1}
        http_client.get.side_effect = [bad_gateway, exists]
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIs(result, True)
        self.assertEqual(http_client.get.await_count, 2)

    async def test_unexpected_status_not_retried(self) -> None:
        http_client: AsyncMock = AsyncMock()
        server_error: MagicMock = MagicMock()
        server_error.status_code = 500
        http_client.get.return_value = server_error
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIsNone(result)
        self.assertEqual(http_client.get.await_count, 1)

    async def test_not_found_not_retried(self) -> None:
        http_client: AsyncMock = AsyncMock()
        missing: MagicMock = MagicMock()
        missing.status_code = 404
        http_client.get.return_value = missing
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIs(result, False)
        self.assertEqual(http_client.get.await_count, 1)

    async def test_malformed_json_not_retried(self) -> None:
        http_client: AsyncMock = AsyncMock()
        bad_body: MagicMock = MagicMock()
        bad_body.status_code = 200
        bad_body.json.side_effect = ValueError('not JSON')
        http_client.get.return_value = bad_body
        from tools.yt_channel_scrape import (
            _channel_exists_on_exchange,
        )

        result: bool | None = await _channel_exists_on_exchange(
            http_client,
            'https://api.scrape.exchange',
            'UCabc00000000000000000000',
        )

        self.assertIsNone(result)
        self.assertEqual(http_client.get.await_count, 1)

    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    async def test_existing_channel_uses_metadata_only(
        self,
        mock_exists: AsyncMock,
        mock_typed: AsyncMock,
    ) -> None:
        mock_exists.return_value = True
        mock_channel: MagicMock = MagicMock()
        mock_channel.subscriber_count = 1_000_000
        mock_typed.return_value = mock_channel
        queue: AsyncMock = _mock_queue()
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'foo'
        http_client: MagicMock = MagicMock()
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000000',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=http_client,
        )
        mock_typed.assert_awaited_once()
        kwargs: dict = mock_typed.await_args.kwargs
        self.assertTrue(kwargs.get('metadata_only'))
        extra: dict[str, str] = mock_typed.await_args.args[4]
        self.assertEqual(extra['channel_status'], 'existing')

    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    async def test_missing_channel_uses_full_scrape(
        self,
        mock_exists: AsyncMock,
        mock_typed: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_channel: MagicMock = MagicMock()
        mock_channel.subscriber_count = 0
        mock_typed.return_value = mock_channel
        queue: AsyncMock = _mock_queue()
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'bar'
        http_client: MagicMock = MagicMock()
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000001',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=http_client,
        )
        mock_typed.assert_awaited_once()
        self.assertEqual(
            mock_typed.await_args.args[3],
            'channel-UCabc00000000000000000001.json.br',
        )
        kwargs: dict = mock_typed.await_args.kwargs
        self.assertFalse(kwargs.get('metadata_only'))
        extra: dict[str, str] = mock_typed.await_args.args[4]
        self.assertEqual(extra['channel_status'], 'new')

    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    async def test_unknown_existence_falls_back_to_full_scrape(
        self,
        mock_exists: AsyncMock,
        mock_typed: AsyncMock,
    ) -> None:
        mock_exists.return_value = None
        mock_channel: MagicMock = MagicMock()
        mock_channel.subscriber_count = 500
        mock_typed.return_value = mock_channel
        queue: AsyncMock = _mock_queue()
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'baz'
        http_client: MagicMock = MagicMock()
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000002',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=http_client,
        )
        mock_typed.assert_awaited_once()
        kwargs: dict = mock_typed.await_args.kwargs
        self.assertFalse(kwargs.get('metadata_only'))
        extra: dict[str, str] = mock_typed.await_args.args[4]
        self.assertEqual(extra['channel_status'], 'unknown')


class TestForceRescrapeMode(
    ScrapePhaseTestCase,
):

    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    async def test_full_mode_checks_existence_for_label(
        self,
        mock_exists: AsyncMock,
        mock_typed: AsyncMock,
    ) -> None:
        mock_exists.return_value = True
        mock_channel: MagicMock = MagicMock()
        mock_channel.subscriber_count = 250
        mock_typed.return_value = mock_channel
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = {
            'force_rescrape_mode': 'full', **_ENUMERATED,
        }
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000003',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        mock_exists.assert_awaited_once()
        kwargs: dict = mock_typed.await_args.kwargs
        self.assertFalse(kwargs.get('metadata_only'))
        extra: dict[str, str] = mock_typed.await_args.args[4]
        self.assertEqual(extra['channel_status'], 'existing')
        queue.clear_force_rescrape.assert_awaited_once_with(
            'i:UCabc00000000000000000003',
        )

    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    async def test_metadata_mode_checks_existence_for_label(
        self,
        mock_exists: AsyncMock,
        mock_typed: AsyncMock,
    ) -> None:
        mock_exists.return_value = False
        mock_channel: MagicMock = MagicMock()
        mock_channel.subscriber_count = 250
        mock_typed.return_value = mock_channel
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = {
            'force_rescrape_mode': 'metadata', **_ENUMERATED,
        }
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000004',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        mock_exists.assert_awaited_once()
        kwargs: dict = mock_typed.await_args.kwargs
        self.assertTrue(kwargs.get('metadata_only'))
        extra: dict[str, str] = mock_typed.await_args.args[4]
        self.assertEqual(extra['channel_status'], 'new')
        queue.clear_force_rescrape.assert_awaited_once_with(
            'i:UCabc00000000000000000004',
        )

    @patch(
        'tools.yt_channel_scrape'
        '._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape'
        '._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    async def test_transient_failure_keeps_force_metadata(
        self,
        mock_exists: AsyncMock,
        mock_typed: AsyncMock,
    ) -> None:
        mock_exists.return_value = True
        mock_typed.side_effect = RuntimeError('timeout')
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = {
            'force_rescrape_mode': 'full', **_ENUMERATED,
        }
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'foo'
        from tools.yt_channel_scrape import (
            _scrape_one_queued,
        )
        await _scrape_one_queued(
            'UCabc00000000000000000005',
            queue=queue,
            settings=_mock_settings(),
            fm=MagicMock(),
            creator_map_backend=creator_map,
            http_client=MagicMock(),
        )
        mock_exists.assert_awaited_once()
        queue.clear_force_rescrape.assert_not_called()


class TestScrapeOneHandleOptional(
    ScrapePhaseTestCase,
):
    '''A missing creator-map handle permits scraping by channel ID.

    The scrape must discover a canonical handle before persistence;
    successful discovery self-heals the identity and name maps.
    '''

    def _patches(self):
        return (
            patch(
                'tools.yt_channel_scrape'
                '._channel_exists_on_exchange',
                new_callable=AsyncMock, return_value=False,
            ),
            patch(
                'tools.yt_channel_scrape'
                '._do_scrape_channel_to_disk_typed',
                new_callable=AsyncMock,
            ),
        )

    async def test_missing_handle_moves_to_soft_unavailable(self) -> None:
        channel_id: str = 'UCabc00000000000000000000'
        channel: MagicMock = MagicMock()
        channel.subscriber_count = 10
        channel.view_count = None
        channel.description = None
        channel.external_urls = set()
        channel.video_count = 1
        channel.channel_id = channel_id
        channel.channel_handle = None
        channel.title = None
        channel.about_page_succeeded = True
        queue: AsyncMock = _mock_queue()
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = None
        from tools.yt_channel_scrape import _scrape_one_queued

        with (
            patch(
                'tools.yt_channel_scrape._channel_exists_on_exchange',
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch(
                'tools.yt_channel_scrape.YouTubeChannel',
                return_value=channel,
            ),
            patch(
                'tools.yt_channel_scrape._try_scrape_channel_typed',
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                'tools.yt_channel_scrape._channel_has_no_content',
                return_value=False,
            ),
            patch(
                'tools.yt_channel_scrape._persist_scraped_channel',
                new_callable=AsyncMock,
                return_value=True,
            ) as persist,
        ):
            await _scrape_one_queued(
                channel_id,
                queue=queue,
                settings=_mock_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
            )

        persist.assert_not_awaited()
        queue.mark_soft_unavailable.assert_awaited_once_with(
            channel_id,
            last_error=(
                f'channel {channel_id!r} scraped without a '
                'channel_handle'
            ),
        )
        queue.update_tier.assert_not_awaited()

    async def test_topic_without_handle_uses_title_handle(self) -> None:
        # A topic channel has no vanity handle: its handle is its
        # title, like the display-name handles in the creator map.
        channel_id: str = 'UCabc00000000000000000000'
        channel: MagicMock = MagicMock()
        channel.subscriber_count = None
        channel.view_count = None
        channel.description = None
        channel.external_urls = set()
        channel.video_count = 1
        channel.channel_id = channel_id
        channel.channel_handle = None
        channel.title = 'Queen - Topic'
        channel.about_page_succeeded = True
        channel.partial_error = None
        channel.content_partial = False
        queue: AsyncMock = _mock_queue()
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = None
        from tools.yt_channel_scrape import _scrape_one_queued

        with (
            patch(
                'tools.yt_channel_scrape._channel_exists_on_exchange',
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch(
                'tools.yt_channel_scrape.YouTubeChannel',
                return_value=channel,
            ),
            patch(
                'tools.yt_channel_scrape._try_scrape_channel_typed',
                new_callable=AsyncMock,
                return_value=None,
            ),
            patch(
                'tools.yt_channel_scrape._channel_has_no_content',
                return_value=False,
            ),
            patch(
                'tools.yt_channel_scrape._persist_scraped_channel',
                new_callable=AsyncMock,
                return_value=True,
            ) as persist,
        ):
            await _scrape_one_queued(
                channel_id,
                queue=queue,
                settings=_mock_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
            )

        self.assertEqual(channel.channel_handle, 'queen - topic')
        persist.assert_awaited_once()
        queue.mark_soft_unavailable.assert_not_awaited()
        queue.update_tier.assert_awaited_once()

    async def test_self_heal_skips_display_name_handle(self) -> None:
        # identity.bind rejects a handle with whitespace; the self-heal
        # must skip it rather than fail the scrape it follows.
        from tools.yt_channel_scrape import _self_heal_identity

        channel: MagicMock = MagicMock()
        channel.channel_id = 'UCabc00000000000000000000'
        channel.channel_handle = 'anower fokir - topic'
        channel.title = 'Anower Fokir - Topic'
        identity: AsyncMock = AsyncMock()
        identity.bind.side_effect = ValueError(
            "channel_handle contains whitespace: 'anower fokir - topic'",
        )
        name_map: AsyncMock = AsyncMock()

        await _self_heal_identity(channel, identity, name_map)

        identity.bind.assert_awaited_once()
        name_map.put.assert_awaited_once_with(
            'Anower Fokir - Topic', 'UCabc00000000000000000000',
        )

    async def test_self_heal_binds_and_name_maps(self) -> None:
        p_exists, p_scrape = self._patches()
        with p_exists, p_scrape as mock_scrape:
            channel = MagicMock()
            channel.subscriber_count = 10
            channel.channel_id = 'UCabc00000000000000000000'
            channel.channel_handle = 'discovered'
            channel.title = 'Discovered Title'
            mock_scrape.return_value = channel
            queue = _mock_queue()
            creator_map = AsyncMock()
            creator_map.get.return_value = None
            identity = AsyncMock()
            name_map = AsyncMock()
            from tools.yt_channel_scrape import _scrape_one_queued
            await _scrape_one_queued(
                'UCabc00000000000000000000',
                queue=queue,
                settings=_mock_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
                identity=identity,
                name_map=name_map,
            )
            identity.bind.assert_awaited_once_with(
                'UCabc00000000000000000000', 'discovered',
            )
            name_map.put.assert_awaited_once_with(
                'Discovered Title', 'UCabc00000000000000000000',
            )

    async def test_self_heal_bind_inconsistent_swallowed(
        self,
    ) -> None:
        from scrape_exchange.youtube.channel_identity import (
            InconsistentIdentityError,
        )
        p_exists, p_scrape = self._patches()
        with p_exists, p_scrape as mock_scrape:
            channel = MagicMock()
            channel.subscriber_count = 10
            channel.channel_id = 'UCabc00000000000000000000'
            channel.channel_handle = 'discovered'
            channel.title = None
            mock_scrape.return_value = channel
            queue = _mock_queue()
            creator_map = AsyncMock()
            creator_map.get.return_value = None
            identity = AsyncMock()
            identity.bind.side_effect = InconsistentIdentityError('x')
            from tools.yt_channel_scrape import _scrape_one_queued
            await _scrape_one_queued(
                'UCabc00000000000000000000',
                queue=queue,
                settings=_mock_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
                identity=identity,
                name_map=AsyncMock(),
            )
            # Bind raised, but the scrape still counts as success.
            queue.update_tier.assert_awaited_once()


class TestFullEnumeration(ScrapePhaseTestCase):
    '''One exhaustive pass of videos, shorts and live per channel.'''

    async def _run(
        self, *, meta: dict[str, str], progress: ChannelScrapeProgress,
        exists: bool, complete: bool = True,
        listing_state: dict[str, str] | None = None,
    ) -> tuple[AsyncMock, AsyncMock]:
        queue: AsyncMock = _mock_queue()
        queue.get_meta.return_value = meta
        queue.get_scrape_progress.return_value = progress
        queue.update_tier.return_value = True
        channel: MagicMock = _mock_channel()
        channel.video_ids_complete = complete
        channel.video_listing_complete = complete
        channel.listing_state = listing_state or {}
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'foo'
        with patch(
            'tools.yt_channel_scrape._channel_exists_on_exchange',
            new_callable=AsyncMock, return_value=exists,
        ), patch(
            'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
            new_callable=AsyncMock, return_value=channel,
        ) as mock_scrape, patch(
            'tools.yt_channel_scrape._load_known_video_ids',
            new_callable=AsyncMock, return_value=MagicMock(),
        ), patch(
            'tools.yt_channel_scrape._add_channel_to_rss_queue',
            new_callable=AsyncMock,
        ):
            settings: MagicMock = _mock_settings()
            settings.channel_first_scrape_max_videos = 200
            from tools.yt_channel_scrape import _scrape_one_queued
            await _scrape_one_queued(
                'UCabc00000000000000000000', queue=queue,
                settings=settings, fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
            )
        return queue, mock_scrape

    def _enumerated_marked(self, queue: AsyncMock) -> bool:
        return any(
            VIDEO_IDS_ENUMERATED_FIELD in call.kwargs
            for call in queue.set_meta.await_args_list
        )

    async def test_rescrape_without_marker_pages_everything(self) -> None:
        '''An existing channel would normally get a metadata-only
        scrape; without the marker it pages all tabs, without the
        known-ID early stop or a cap, and is then marked.'''
        queue, mock_scrape = await self._run(
            meta={}, progress=ChannelScrapeProgress(3, 11), exists=True,
        )
        kwargs: dict = mock_scrape.await_args.kwargs
        self.assertFalse(kwargs['metadata_only'])
        self.assertIsNone(kwargs['known_video_ids'])
        self.assertEqual(kwargs['oldest_first_limit'], 0)
        extra: dict[str, str] = mock_scrape.await_args.args[4]
        self.assertEqual(extra['scrape_decision'], 'full_enumeration')
        self.assertTrue(self._enumerated_marked(queue))
        self.assertTrue(
            queue.update_tier.await_args.kwargs['full_scrape'],
        )

    async def test_incomplete_pass_is_retried(self) -> None:
        queue, _ = await self._run(
            meta={}, progress=ChannelScrapeProgress(3, 11), exists=True,
            complete=False,
        )
        self.assertFalse(self._enumerated_marked(queue))

    async def test_marked_channel_uses_existing_logic(self) -> None:
        queue, mock_scrape = await self._run(
            meta=dict(_ENUMERATED), progress=ChannelScrapeProgress(3, 11),
            exists=True,
        )
        self.assertTrue(mock_scrape.await_args.kwargs['metadata_only'])
        self.assertFalse(self._enumerated_marked(queue))

    async def test_marked_channel_keeps_known_id_early_stop(self) -> None:
        _, mock_scrape = await self._run(
            meta=dict(_ENUMERATED), progress=ChannelScrapeProgress(3, 11),
            exists=False,
        )
        kwargs: dict = mock_scrape.await_args.kwargs
        self.assertFalse(kwargs['metadata_only'])
        self.assertIsNotNone(kwargs['known_video_ids'])

    async def test_first_scrape_reaching_every_tab_end_counts(self) -> None:
        '''A small channel's capped first scrape that saw every tab
        to its end needs no second pass.'''
        queue, mock_scrape = await self._run(
            meta={}, progress=ChannelScrapeProgress(0, 1), exists=False,
        )
        self.assertGreater(
            mock_scrape.await_args.kwargs['oldest_first_limit'], 0,
        )
        self.assertTrue(self._enumerated_marked(queue))

    async def test_capped_first_scrape_is_not_marked(self) -> None:
        queue, _ = await self._run(
            meta={}, progress=ChannelScrapeProgress(0, 1), exists=False,
            complete=False,
        )
        self.assertFalse(self._enumerated_marked(queue))

    def _saved_resume(self, queue: AsyncMock) -> list[dict[str, str]]:
        return [
            json.loads(call.kwargs[LISTING_RESUME_FIELD])
            for call in queue.set_meta.await_args_list
            if LISTING_RESUME_FIELD in call.kwargs
        ]

    async def test_full_enumeration_resumes_saved_listing(self) -> None:
        _, mock_scrape = await self._run(
            meta={LISTING_RESUME_FIELD: json.dumps({'videos': 'tok'})},
            progress=ChannelScrapeProgress(3, 11), exists=True,
        )
        kwargs: dict = mock_scrape.await_args.kwargs
        self.assertEqual(kwargs['listing_resume'], {'videos': 'tok'})
        self.assertIsNotNone(kwargs['on_listing_checkpoint'])

    async def test_other_scrapes_are_not_resumable(self) -> None:
        for meta, progress in (
            ({}, ChannelScrapeProgress(0, 1)),
            (dict(_ENUMERATED), ChannelScrapeProgress(3, 11)),
        ):
            _, mock_scrape = await self._run(
                meta=meta, progress=progress, exists=False,
            )
            kwargs: dict = mock_scrape.await_args.kwargs
            self.assertIsNone(kwargs['listing_resume'])
            self.assertIsNone(kwargs['on_listing_checkpoint'])

    async def test_incomplete_listing_saves_resume_point(self) -> None:
        state: dict[str, str] = {'videos': 'tok', 'shorts': ''}
        queue, _ = await self._run(
            meta={}, progress=ChannelScrapeProgress(3, 11), exists=True,
            complete=False, listing_state=state,
        )
        self.assertEqual(self._saved_resume(queue), [state])
        self.assertFalse(self._enumerated_marked(queue))
        queue.delete_meta.assert_not_awaited()

    async def test_completed_listing_clears_resume_point(self) -> None:
        queue, _ = await self._run(
            meta={LISTING_RESUME_FIELD: json.dumps({'videos': ''})},
            progress=ChannelScrapeProgress(3, 11), exists=True,
        )
        self.assertTrue(self._enumerated_marked(queue))
        queue.delete_meta.assert_awaited_once_with(
            'i:UCabc00000000000000000000', LISTING_RESUME_FIELD,
        )


class TestTopicChannel(ScrapePhaseTestCase):
    '''A topic channel is scraped, written and scheduled like any
    other channel, exempt from the privacy limits.'''

    CHANNEL_ID: str = 'UCabc00000000000000000000'

    @patch(
        'tools.yt_channel_scrape._channel_exists_on_exchange',
        new_callable=AsyncMock,
    )
    @patch(
        'tools.yt_channel_scrape._do_scrape_channel_to_disk_typed',
        new_callable=AsyncMock,
    )
    async def test_topic_channel_scraped_and_scheduled(
        self, mock_scrape: AsyncMock, mock_exists: AsyncMock,
    ) -> None:
        from tools.yt_channel_scrape import (
            CHANNEL_SCRAPE_OUTCOMES,
            _scrape_one_queued,
        )
        mock_exists.return_value = False
        mock_scrape.return_value = _mock_channel(
            subscriber_count=None, title='Bulldog - Topic',
            channel_handle='bulldog-topic',
        )
        queue: AsyncMock = _mock_queue()
        creator_map: AsyncMock = AsyncMock()
        creator_map.get.return_value = 'bulldog-topic'
        before: float = CHANNEL_SCRAPE_OUTCOMES.labels(
            outcome='scraped',
        )._value.get()
        with patch(
            'tools.yt_channel_scrape.queue_channel_videos',
            new_callable=AsyncMock,
        ):
            await _scrape_one_queued(
                self.CHANNEL_ID,
                queue=queue,
                settings=_mock_settings(),
                fm=MagicMock(),
                creator_map_backend=creator_map,
                http_client=MagicMock(),
            )
        # Not parked, and scheduled with the topic tier rule.
        queue.mark.assert_not_awaited()
        self.assertTrue(queue.update_tier.await_args.kwargs['topic'])
        queue.set_meta.assert_any_await(
            f'i:{self.CHANNEL_ID}', topic='1',
        )
        # A missing subscriber count is not a failure for a topic
        # channel: the outcome is a plain scrape.
        self.assertEqual(
            CHANNEL_SCRAPE_OUTCOMES.labels(
                outcome='scraped',
            )._value.get() - before,
            1,
        )

    async def test_topic_checkpoint_queues_videos(self) -> None:
        from tools.yt_channel_scrape import _listing_checkpoint_fn
        queue: AsyncMock = _mock_queue()
        events: list[str] = []
        queue.set_meta.side_effect = (
            lambda *args, **kwargs: events.append('set_meta')
        )
        exchange_ids: MagicMock = MagicMock()
        exchange_ids.get = AsyncMock(return_value=set())
        with patch(
            'tools.yt_channel_scrape.queue_video_ids',
            new_callable=AsyncMock,
            side_effect=lambda *args, **kwargs: events.append('queue'),
        ) as queued, patch(
            'tools.yt_channel_scrape.AssetFileManagement',
        ):
            checkpoint = _listing_checkpoint_fn(
                queue, f'i:{self.CHANNEL_ID}', {},
                settings=_mock_settings(),
                stored_counts=(None, None),
                redis=MagicMock(),
                http_client=MagicMock(),
                exchange_video_ids=exchange_ids,
                extra={'channel_id': self.CHANNEL_ID},
            )
            self.assertIsNotNone(checkpoint)
            await checkpoint(
                _mock_channel(
                    subscriber_count=0, title='Bulldog - Topic',
                ),
                'uploads', 'tok', {'vid00000002'},
            )
        queued.assert_awaited_once()
        self.assertEqual(queued.await_args.args[0], {'vid00000002'})
        # The flag must be set before the tracks are queued; the
        # resume point is saved after them.
        self.assertEqual(events[:2], ['set_meta', 'queue'])
        first_meta: MagicMock = queue.set_meta.await_args_list[0]
        self.assertEqual(first_meta.kwargs, {'topic': '1'})


class TestParseListingResume(unittest.TestCase):
    def test_reads_saved_state(self) -> None:
        from tools.yt_channel_scrape import _parse_listing_resume
        state: dict[str, str] = {'videos': 'tok', 'live': ''}
        self.assertEqual(
            _parse_listing_resume(
                {LISTING_RESUME_FIELD: json.dumps(state)}, {},
            ),
            state,
        )

    def test_missing_or_bad_state_is_empty(self) -> None:
        from tools.yt_channel_scrape import _parse_listing_resume
        raw: str | None
        for raw in (None, '', 'not json', '[1]', '{"videos": 1}'):
            meta: dict[str, str] = (
                {} if raw is None else {LISTING_RESUME_FIELD: raw}
            )
            with self.assertNoLogs(level='ERROR'):
                self.assertEqual(_parse_listing_resume(meta, {}), {})


class TestListingCheckpoint(unittest.IsolatedAsyncioTestCase):
    def _checkpoint(self, queue: AsyncMock, stored: dict[str, str]):
        from tools.yt_channel_scrape import (
            ExchangeVideoIds,
            _listing_checkpoint_fn,
        )
        settings: MagicMock = _mock_settings()
        settings.video_data_directory = '/tmp'
        return _listing_checkpoint_fn(
            queue, 'i:UCabc00000000000000000000', stored,
            settings=settings, stored_counts=(None, None),
            redis=MagicMock(), http_client=MagicMock(),
            exchange_video_ids=ExchangeVideoIds(
                MagicMock(), settings.exchange_url,
                'UCabc00000000000000000000',
            ),
            extra={},
        )

    async def test_queues_ids_then_saves_token(self) -> None:
        queue: AsyncMock = _mock_queue()
        channel: MagicMock = _mock_channel(subscriber_count=50_000)
        checkpoint = self._checkpoint(queue, {'shorts': ''})
        calls: list[str] = []
        queue.set_meta.side_effect = lambda *a, **k: calls.append('meta')
        with patch(
            'tools.yt_channel_scrape.fetch_exchange_video_ids',
            new_callable=AsyncMock, return_value={'v1'},
        ) as fetch, patch(
            'tools.yt_channel_scrape.queue_video_ids',
            new_callable=AsyncMock,
            side_effect=lambda *a, **k: calls.append('queue'),
        ) as queue_ids:
            await checkpoint(channel, 'videos', 't100', {'v1', 'v2'})
            await checkpoint(channel, 'videos', 't200', {'v3'})
        fetch.assert_awaited_once()
        self.assertEqual(calls, ['queue', 'meta', 'queue', 'meta'])
        self.assertEqual(queue_ids.await_args_list[0].args[0], {'v1', 'v2'})
        self.assertEqual(
            queue_ids.await_args.kwargs['exchange_ids'], {'v1'},
        )
        self.assertEqual(
            json.loads(
                queue.set_meta.await_args.kwargs[LISTING_RESUME_FIELD],
            ),
            {'shorts': '', 'videos': 't200'},
        )

    async def test_tiny_channel_gets_no_checkpoint(self) -> None:
        queue: AsyncMock = _mock_queue()
        checkpoint = self._checkpoint(queue, {})
        channel: MagicMock
        for channel in (
            _mock_channel(subscriber_count=5),
            _mock_channel(subscriber_count=None),
        ):
            with patch(
                'tools.yt_channel_scrape.queue_video_ids',
                new_callable=AsyncMock,
            ) as queue_ids:
                await checkpoint(channel, 'videos', 't100', {'v1'})
            queue_ids.assert_not_awaited()
        queue.set_meta.assert_not_awaited()

    async def test_no_redis_no_checkpoint(self) -> None:
        from tools.yt_channel_scrape import _listing_checkpoint_fn
        self.assertIsNone(_listing_checkpoint_fn(
            _mock_queue(), 'i:UCabc00000000000000000000', {},
            settings=_mock_settings(), stored_counts=(None, None),
            redis=None, http_client=MagicMock(),
            exchange_video_ids=MagicMock(), extra={},
        ))
