'''
The local files that hold a YouTube channel's records.

The channel scraper writes ``channel-<id>`` for a complete record. A
``channel-partial-<id>`` file holds only the fields that a scrape could
fetch, so that uploading it does not clear the other fields. Either can
be pending or in ``uploaded/``.

:maintainer : Boinko <boinko@scrape.exchange>
:copyright  : Copyright 2026
:license    : GPLv3
'''

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path

from scrape_exchange.asset_files import AssetSnapshot, read_snapshot
from scrape_exchange.file_management import (
    AssetFileManagement,
    CHANNEL_FILE_PREFIX,
    CHANNEL_PARTIAL_FILE_PREFIX,
    COMPRESSED_JSON_SUFFIX,
    LOW_SUBS_SUFFIX,
)
from scrape_exchange.youtube.youtube_channel import YouTubeChannel


# What ``privacy.mask_channel`` masks for a small channel.
_MASKABLE_FIELDS: frozenset[str] = frozenset(
    {'description', 'external_urls'},
)


@dataclass(frozen=True)
class LocalChannelRecord:
    data: dict
    uploaded: bool


def partial_channel_filename(channel_id: str) -> str:
    return (
        f'{CHANNEL_PARTIAL_FILE_PREFIX}{channel_id}{COMPRESSED_JSON_SUFFIX}'
    )


def is_complete_channel_scrape(
    channel: YouTubeChannel, *, metadata_only: bool,
) -> bool:
    '''Whether the scrape fetched everything, so that its record may
    replace the channel's complete record.'''
    return (
        not metadata_only
        and channel.partial_error is None
        and not channel.content_partial
        and not channel.scrape_stopped_early
        and channel.about_page_succeeded
    )


def _video_ids(record: dict | None) -> set[str]:
    video_ids: object = (record or {}).get('video_ids')
    if not isinstance(video_ids, list):
        return set()
    return {item for item in video_ids if isinstance(item, str)}


def merge_partial_channel(
    pending: dict | None, uploaded: dict | None, new: dict,
) -> dict:
    '''Add a partial scrape to the channel's pending partial record.

    Fields that *new* did not fetch are kept from *pending*, except the
    description and links: the channel may have become small enough
    since then that they must be masked. From
    *uploaded* only the ``video_ids`` are kept: its other fields were
    sent, but uploads leave out ``video_ids``, and the uploaded file is
    deleted once this newer record is written.
    '''
    merged: dict = {
        key: value for key, value in (pending or {}).items()
        if key not in _MASKABLE_FIELDS
    }
    merged.update(new)
    video_ids: set[str] = (
        _video_ids(pending) | _video_ids(uploaded) | _video_ids(new)
    )
    merged.pop('video_ids', None)
    if video_ids:
        merged['video_ids'] = sorted(video_ids)
    return merged


async def iter_local_channel_records(
    fm: AssetFileManagement, channel_id: str, *,
    include_parked: bool = False,
) -> AsyncIterator[LocalChannelRecord]:
    '''Yield the complete and partial records of a channel, pending and
    uploaded, most recently written first. Unreadable files are skipped.
    A file that is uploaded meanwhile can be yielded twice.

    :param include_parked: also yield records that were kept back for
        having too few subscribers.
    '''
    full: str = f'{CHANNEL_FILE_PREFIX}{channel_id}{COMPRESSED_JSON_SUFFIX}'
    names: list[str] = [full, partial_channel_filename(channel_id)]
    if include_parked:
        names.append(f'{full}{LOW_SUBS_SUFFIX}')
    found: list[tuple[AssetSnapshot, bool]] = []
    name: str
    for name in names:
        uploaded: bool
        for uploaded in (False, True):
            path: Path = fm.resolve_path(
                fm.uploaded_dir if uploaded else fm.base_dir, name,
            )
            # Read the pending file before looking in uploaded/, where
            # it can be moved to at any time.
            try:
                found.append((
                    await asyncio.to_thread(read_snapshot, path), uploaded,
                ))
            except OSError:
                continue
    found.sort(key=lambda item: item[0].identity.mtime_ns, reverse=True)
    snapshot: AssetSnapshot
    for snapshot, uploaded in found:
        try:
            data: object = await asyncio.to_thread(snapshot.decode)
        except Exception:  # noqa: BLE001 - corrupt record is skipped
            continue
        if isinstance(data, dict):
            yield LocalChannelRecord(data=data, uploaded=uploaded)
