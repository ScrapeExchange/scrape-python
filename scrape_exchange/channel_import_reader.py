'''Stream channel-ID files of arbitrary size with bounded memory.

Yields one InputRecord per line and groups them into Batch objects.
'''

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from typing import BinaryIO, Literal

from scrape_exchange.youtube.youtube_channel import YouTubeChannel

_BOM: bytes = b'\xef\xbb\xbf'
_COMMENT_PREFIX: str = '#'
DEFAULT_MAX_LINE_BYTES: int = 65536

RecordKind = Literal['id', 'skip', 'invalid']


@dataclass(frozen=True)
class InputRecord:
    '''One logical line of a channel-ID file.'''

    line_no: int
    end_offset: int
    kind: RecordKind
    channel_id: str | None
    reason: str | None


@dataclass
class Batch:
    '''A bounded group of records plus their deduplicated channel IDs.'''

    records: list[InputRecord]
    channel_ids: list[str]
    end_offset: int
    end_line: int


def iter_id_records(
    stream: BinaryIO,
    *,
    start_offset: int = 0,
    start_line: int = 1,
    max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
) -> Iterator[InputRecord]:
    '''Yield an InputRecord per line, streaming with bounded memory.

    Lines longer than max_line_bytes are classified as invalid with
    reason 'too_long' without ever holding more than that many bytes.
    '''
    if start_offset > 0:
        stream.seek(start_offset)
    offset: int = start_offset
    line_no: int = start_line
    while True:
        raw: bytes = stream.readline(max_line_bytes + 1)
        if not raw:
            return
        oversized: bool = (
            b'\n' not in raw and len(raw) > max_line_bytes
        )
        if oversized:
            drained: int = 0
            while True:
                chunk: bytes = stream.readline(max_line_bytes)
                if not chunk:
                    break
                drained += len(chunk)
                if chunk.endswith(b'\n'):
                    break
            end_offset = offset + len(raw) + drained
            yield InputRecord(
                line_no=line_no,
                end_offset=end_offset,
                kind='invalid',
                channel_id=None,
                reason='too_long',
            )
            offset = end_offset
            line_no += 1
            continue
        end_offset = offset + len(raw)
        body: bytes = raw
        if offset == 0 and body.startswith(_BOM):
            body = body[3:]
        try:
            text: str = body.decode('utf-8')
        except UnicodeDecodeError:
            yield InputRecord(
                line_no=line_no,
                end_offset=end_offset,
                kind='invalid',
                channel_id=None,
                reason='utf8',
            )
            offset = end_offset
            line_no += 1
            continue
        stripped: str = text.strip()
        if stripped == '' or stripped.startswith(_COMMENT_PREFIX):
            kind: RecordKind = 'skip'
            channel_id: str | None = None
            reason: str | None = None
        elif YouTubeChannel.CHANNEL_ID_REGEX_MATCH.fullmatch(
            stripped
        ):
            kind = 'id'
            channel_id = stripped
            reason = None
        else:
            kind = 'invalid'
            channel_id = None
            reason = 'not_channel_id'
        yield InputRecord(
            line_no=line_no,
            end_offset=end_offset,
            kind=kind,
            channel_id=channel_id,
            reason=reason,
        )
        offset = end_offset
        line_no += 1


def iter_batches(
    records: Iterable[InputRecord],
    *,
    max_records: int,
    max_bytes: int,
    request_bytes: Callable[[str], int],
) -> Iterator[Batch]:
    '''Group records into batches bounded by count and request bytes.

    Stays lazy: only the records needed for the batch being built are
    pulled from the iterable. Deduplication is per batch, in first-
    seen order.
    '''
    current: list[InputRecord] = []
    ids: list[str] = []
    seen: set[str] = set()
    total_bytes: int = 0

    def close_batch() -> Batch:
        '''Return the accumulated batch and reset the accumulators.'''
        nonlocal current, ids, seen, total_bytes
        last: InputRecord = current[-1]
        batch: Batch = Batch(
            records=current,
            channel_ids=ids,
            end_offset=last.end_offset,
            end_line=last.line_no,
        )
        current = []
        ids = []
        seen = set()
        total_bytes = 0
        return batch

    for record in records:
        if (
            record.kind == 'id'
            and ids
            and total_bytes + request_bytes(
                record.channel_id or ''
            )
            > max_bytes
        ):
            yield close_batch()
        current.append(record)
        if (
            record.kind == 'id'
            and record.channel_id
            and record.channel_id not in seen
        ):
            seen.add(record.channel_id)
            ids.append(record.channel_id)
            total_bytes += request_bytes(record.channel_id)
        if len(current) == max_records:
            yield close_batch()
    if current:
        yield close_batch()
