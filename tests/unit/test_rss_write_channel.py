'''Unit tests for RSS channel file naming.'''

import unittest
from pathlib import Path
from unittest import mock

from tools import yt_rss_scrape as mod
from datetime import UTC, datetime


class TestRssWriteChannel(unittest.IsolatedAsyncioTestCase):

    async def test_writes_channel_rss_with_channel_id(self) -> None:
        settings = mock.Mock()
        settings.channel_data_directory = '/tmp/scrape-test'
        settings.redis_dsn = None
        settings.freshness_rss_min_subscribers = 100_000
        record = {
            'channel_id': 'UCabcdefghijklmnopqrstuv',
            'channel_handle': 'somehandle',
        }
        with mock.patch.object(
            mod, 'install_scrape',
        ) as writer:
            await mod._write_channel(
                record, settings, scraped_at=datetime.now(UTC),
            )
        target: Path = writer.call_args.args[0]
        self.assertEqual(
            target.name,
            'channel-rss-UCabcdefghijklmnopqrstuv.json.br',
        )

    async def test_skips_write_when_no_channel_id(self) -> None:
        settings = mock.Mock()
        settings.channel_data_directory = '/tmp/scrape-test'
        settings.redis_dsn = None
        settings.freshness_rss_min_subscribers = 100_000
        record = {'channel_id': '', 'channel_handle': 'somehandle'}
        with mock.patch.object(
            mod, 'install_scrape',
        ) as writer, mock.patch.object(
            mod, 'METRIC_RSS_FAILURES',
        ) as metric:
            await mod._write_channel(
                record, settings, scraped_at=datetime.now(UTC),
            )
        writer.assert_not_called()
        metric.labels.assert_called_once()
        self.assertEqual(
            metric.labels.call_args.kwargs['reason'],
            'no_channel_id',
        )


if __name__ == '__main__':
    unittest.main()
