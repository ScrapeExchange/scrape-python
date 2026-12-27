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


@dataclass(frozen=True)
class LocalChannelRecord:
    data: dict
    uploaded: bool


def partial_channel_filename(channel_id: str) -> str:
    return (
        f'{CHANNEL_PARTIAL_FILE_PREFIX}{channel_id}{COMPRESSED_JSON_SUFFIX}'
    )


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
