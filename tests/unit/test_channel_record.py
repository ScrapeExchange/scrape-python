'''
Which channel scrapes are complete, and how partial ones are combined.
'''

import unittest

from scrape_exchange.youtube.channel_record import (
    is_complete_channel_scrape,
    merge_partial_channel,
)
from scrape_exchange.youtube.youtube_channel import YouTubeChannel


def _complete_channel() -> YouTubeChannel:
    channel: YouTubeChannel = YouTubeChannel(
        'channel', channel_id='UCx', with_download_client=False,
    )
    channel.about_page_succeeded = True
    return channel


class TestCompleteScrape(unittest.TestCase):

    def test_complete_scrape_classification(self) -> None:
        self.assertTrue(is_complete_channel_scrape(
            _complete_channel(), metadata_only=False,
        ))
        self.assertFalse(is_complete_channel_scrape(
            _complete_channel(), metadata_only=True,
        ))
        attribute: str
        value: object
        for attribute, value in (
            ('partial_error', 'boom'),
            ('content_partial', True),
            ('scrape_stopped_early', True),
            ('about_page_succeeded', False),
        ):
            with self.subTest(attribute=attribute):
                channel: YouTubeChannel = _complete_channel()
                setattr(channel, attribute, value)
                self.assertFalse(is_complete_channel_scrape(
                    channel, metadata_only=False,
                ))


class TestMergePartialChannel(unittest.TestCase):

    def test_merge_keeps_unfetched_fields(self) -> None:
        self.assertEqual(
            merge_partial_channel(
                {
                    'channel_id': 'UCx', 'playlists': ['p'],
                    'video_ids': ['b'],
                },
                None,
                {'channel_id': 'UCx', 'title': 'T', 'video_ids': ['a']},
            ),
            {
                'channel_id': 'UCx', 'playlists': ['p'], 'title': 'T',
                'video_ids': ['a', 'b'],
            },
        )

    def test_merge_takes_only_video_ids_from_uploaded(self) -> None:
        self.assertEqual(
            merge_partial_channel(
                None,
                {'playlists': ['p'], 'video_ids': ['b']},
                {'title': 'T', 'video_ids': ['a']},
            ),
            {'title': 'T', 'video_ids': ['a', 'b']},
        )

    def test_merge_without_video_ids_omits_key(self) -> None:
        self.assertNotIn('video_ids', merge_partial_channel(
            {'video_ids': []}, None, {'title': 'T', 'video_ids': []},
        ))

    def test_maskable_fields_are_never_kept(self) -> None:
        # They may date from when the channel was too large to be masked.
        pending: dict = {
            'description': 'mail jan@mail.example',
            'external_urls': [{'url': 'https://private.example'}],
            'playlists': ['p'],
        }
        self.assertEqual(
            merge_partial_channel(pending, pending, {'title': 'T'}),
            {'title': 'T', 'playlists': ['p']},
        )
        self.assertEqual(
            merge_partial_channel(pending, None, {'description': 'new'}),
            {'description': 'new', 'playlists': ['p']},
        )

    def test_malformed_video_ids_are_ignored(self) -> None:
        value: object
        for value in (None, 5, 'abc', [None, 3, 'b']):
            with self.subTest(value=value):
                merged: dict = merge_partial_channel(
                    {'video_ids': value}, None, {'video_ids': ['a']},
                )
                self.assertEqual(
                    merged['video_ids'],
                    ['a', 'b'] if isinstance(value, list) else ['a'],
                )


if __name__ == '__main__':
    unittest.main()
