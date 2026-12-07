'''Unit tests for the bounded channel-ID reader and batcher.'''

import io
import os
import unittest

from scrape_exchange.channel_import_reader import (
    Batch,
    InputRecord,
    iter_batches,
    iter_id_records,
)

ID_A: str = 'UC' + 'A' * 22
ID_B: str = 'UC' + 'B' * 22


class TestIterIdRecords(unittest.TestCase):
    '''Line-level behaviour of iter_id_records.'''

    class RecordingBytesIO(io.BytesIO):
        '''BytesIO that records the largest readline chunk.'''

        peak: int = 0

        def readline(self, size: int | None = -1) -> bytes:
            '''Read one chunk and remember the largest one.'''
            chunk: bytes = super().readline(size)
            cls: type = type(self)
            cls.peak = max(cls.peak, len(chunk))
            return chunk

    def setUp(self) -> None:
        '''Reset the peak-chunk recorder before each test.'''
        TestIterIdRecords.RecordingBytesIO.peak = 0

    def _records(
        self,
        data: bytes,
        **kwargs: int,
    ) -> list[InputRecord]:
        '''Run iter_id_records over data and return all records.'''
        stream: io.BytesIO = io.BytesIO(data)
        return list(iter_id_records(stream, **kwargs))

    def test_lf_crlf_and_final_line_without_newline(self) -> None:
        '''CRLF separators and a newline-less final line parse.'''
        data: bytes = f'{ID_A}\r\n{ID_B}'.encode()
        records: list[InputRecord] = self._records(data)
        self.assertEqual(len(records), 2)
        self.assertEqual([r.kind for r in records], ['id', 'id'])
        self.assertEqual(
            [r.channel_id for r in records], [ID_A, ID_B]
        )
        self.assertEqual([r.line_no for r in records], [1, 2])
        self.assertEqual(records[1].end_offset, len(data))

    def test_bom_only_at_offset_zero(self) -> None:
        '''A BOM is stripped only at the very start of the file.'''
        data: bytes = (
            b'\xef\xbb\xbf'
            + ID_A.encode()
            + b'\n'
            + b'\xef\xbb\xbf'
            + ID_B.encode()
            + b'\n'
        )
        records: list[InputRecord] = self._records(data)
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0].kind, 'id')
        self.assertEqual(records[0].channel_id, ID_A)
        self.assertEqual(records[0].line_no, 1)
        self.assertEqual(records[1].kind, 'invalid')
        self.assertEqual(records[1].reason, 'not_channel_id')
        self.assertIsNone(records[1].channel_id)
        self.assertEqual(records[1].line_no, 2)

    def test_blank_and_comment_are_skip_and_advance_offset(
        self,
    ) -> None:
        '''Blank and comment lines yield skips and advance offsets.'''
        parts: list[bytes] = [
            b'\n',
            b'  \n',
            b'# comment\n',
            ID_A.encode() + b'\n',
        ]
        data: bytes = b''.join(parts)
        expected_ends: list[int] = []
        running: int = 0
        for part in parts:
            running += len(part)
            expected_ends.append(running)
        records: list[InputRecord] = self._records(data)
        self.assertEqual(
            [r.kind for r in records],
            ['skip', 'skip', 'skip', 'id'],
        )
        self.assertEqual(
            [r.line_no for r in records], [1, 2, 3, 4]
        )
        self.assertEqual(
            [r.end_offset for r in records],
            expected_ends,
        )
        skips: list[InputRecord] = [
            r for r in records if r.kind == 'skip'
        ]
        self.assertEqual(len(skips), 3)
        for skip in skips:
            self.assertIsNone(skip.channel_id)
            self.assertIsNone(skip.reason)

    def test_strict_ids(self) -> None:
        '''Only exact UC + 22 body chars count as channel IDs.'''
        lines: list[str] = [
            'uc' + 'A' * 22,
            '@' + ID_A,
            'UC' + 'A' * 21,
            'UC' + 'A' * 23,
            ID_A + '+',
            '  ' + ID_A + '  ',
        ]
        data: bytes = ('\n'.join(lines) + '\n').encode()
        records: list[InputRecord] = self._records(data)
        self.assertEqual(
            [r.kind for r in records],
            [
                'invalid',
                'invalid',
                'invalid',
                'invalid',
                'invalid',
                'id',
            ],
        )
        invalids: list[InputRecord] = [
            r for r in records if r.kind == 'invalid'
        ]
        self.assertEqual(len(invalids), 5)
        for invalid in invalids:
            self.assertEqual(invalid.reason, 'not_channel_id')
        self.assertEqual(records[5].channel_id, ID_A)

    def test_invalid_utf8_is_invalid_and_reading_continues(
        self,
    ) -> None:
        '''A bad UTF-8 line does not stop the iteration.'''
        data: bytes = b'\xff\xfe\n' + ID_A.encode() + b'\n'
        records: list[InputRecord] = self._records(data)
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0].kind, 'invalid')
        self.assertEqual(records[0].reason, 'utf8')
        self.assertEqual(records[1].kind, 'id')
        self.assertEqual(records[1].channel_id, ID_A)

    def test_oversized_line_drained_in_chunks(self) -> None:
        '''Oversized lines yield too_long after bounded reads.'''
        data: bytes = (
            b'A' * (200 * 1024) + b'\n' + ID_A.encode() + b'\n'
        )
        stream: TestIterIdRecords.RecordingBytesIO = (
            TestIterIdRecords.RecordingBytesIO(data)
        )
        records: list[InputRecord] = list(
            iter_id_records(stream, max_line_bytes=65536)
        )
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0].kind, 'invalid')
        self.assertEqual(records[0].reason, 'too_long')
        self.assertEqual(records[0].line_no, 1)
        self.assertEqual(records[1].kind, 'id')
        self.assertEqual(records[1].line_no, 2)
        self.assertEqual(records[1].end_offset, len(data))
        self.assertLessEqual(
            TestIterIdRecords.RecordingBytesIO.peak, 2 * 65536
        )

    def test_non_seekable_stream_from_zero(self) -> None:
        '''Reading from zero must never seek the stream.'''
        read_fd: int
        write_fd: int
        read_fd, write_fd = os.pipe()
        os.write(write_fd, f'{ID_A}\n{ID_B}\n'.encode())
        os.close(write_fd)
        stream: io.BufferedReader = os.fdopen(read_fd, 'rb')
        try:
            records: list[InputRecord] = list(
                iter_id_records(stream)
            )
        finally:
            stream.close()
        self.assertEqual(
            [r.channel_id for r in records], [ID_A, ID_B]
        )

    def test_start_offset_and_line(self) -> None:
        '''Resuming mid-file honours offset and starting line.'''
        data: bytes = f'{ID_A}\n{ID_B}\n'.encode()
        start: int = len(ID_A) + 1
        records: list[InputRecord] = self._records(
            data, start_offset=start, start_line=2
        )
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].line_no, 2)
        self.assertEqual(records[0].channel_id, ID_B)
        self.assertEqual(records[0].end_offset, len(data))


class TestIterBatches(unittest.TestCase):
    '''Batching behaviour of iter_batches.'''

    @staticmethod
    def _five_ids() -> list[str]:
        '''Five distinct valid channel IDs.'''
        return [f'UC{letter}' + 'A' * 21 for letter in 'ABCDE']

    def test_invalid_lines_bounded_by_record_cap(self) -> None:
        '''Invalid-only input still batches strictly by record cap.'''
        data: bytes = b'bad\n' * 20000
        stream: io.BytesIO = io.BytesIO(data)
        batches: list[Batch] = list(
            iter_batches(
                iter_id_records(stream),
                max_records=1000,
                max_bytes=10**7,
                request_bytes=len,
            )
        )
        self.assertEqual(len(batches), 20)
        for batch in batches:
            self.assertEqual(len(batch.records), 1000)
            self.assertEqual(batch.channel_ids, [])
        self.assertEqual(
            sum(len(b.records) for b in batches), 20000
        )

    def test_batches_respect_record_cap(self) -> None:
        '''Record counts split batches at the record cap.'''
        ids: list[str] = self._five_ids()
        data: bytes = ('\n'.join(ids) + '\n').encode()
        stream: io.BytesIO = io.BytesIO(data)
        batches: list[Batch] = list(
            iter_batches(
                iter_id_records(stream),
                max_records=2,
                max_bytes=10**7,
                request_bytes=len,
            )
        )
        self.assertEqual(
            [len(b.records) for b in batches], [2, 2, 1]
        )

    def test_batches_respect_byte_cap(self) -> None:
        '''Byte budget splits batches even under the record cap.'''
        ids: list[str] = self._five_ids()
        data: bytes = ('\n'.join(ids) + '\n').encode()
        stream: io.BytesIO = io.BytesIO(data)
        batches: list[Batch] = list(
            iter_batches(
                iter_id_records(stream),
                max_records=100,
                max_bytes=1000,
                request_bytes=lambda _channel_id: 400,
            )
        )
        self.assertEqual(
            [len(b.channel_ids) for b in batches], [2, 2, 1]
        )

    def test_batch_dedups_within_batch_only(self) -> None:
        '''Duplicate IDs merge only inside their own batch.'''
        data: bytes = (
            f'{ID_A}\n{ID_A}\n{ID_B}\n{ID_A}\n'.encode()
        )
        stream: io.BytesIO = io.BytesIO(data)
        batches: list[Batch] = list(
            iter_batches(
                iter_id_records(stream),
                max_records=3,
                max_bytes=10**7,
                request_bytes=len,
            )
        )
        self.assertEqual(len(batches), 2)
        self.assertEqual(batches[0].channel_ids, [ID_A, ID_B])
        self.assertEqual(len(batches[0].records), 3)
        self.assertEqual(batches[1].channel_ids, [ID_A])
        self.assertEqual(len(batches[1].records), 1)

    def test_batch_of_only_skips_flushes_at_eof(self) -> None:
        '''A skip-only batch is still flushed at end of input.'''
        data: bytes = b'# x\n\n'
        stream: io.BytesIO = io.BytesIO(data)
        batches: list[Batch] = list(
            iter_batches(
                iter_id_records(stream),
                max_records=10,
                max_bytes=999,
                request_bytes=len,
            )
        )
        self.assertEqual(len(batches), 1)
        self.assertEqual(len(batches[0].records), 2)
        self.assertEqual(batches[0].channel_ids, [])
        self.assertEqual(batches[0].end_offset, len(data))

    def test_batches_are_lazy(self) -> None:
        '''Building one batch consumes only its own lines.'''
        data: bytes = ('\n'.join([ID_A] * 500) + '\n').encode()
        stream: io.BytesIO = io.BytesIO(data)
        batch: Batch = next(
            iter_batches(
                iter_id_records(stream),
                max_records=10,
                max_bytes=10**7,
                request_bytes=len,
            )
        )
        self.assertIsInstance(batch, Batch)
        self.assertEqual(len(batch.records), 10)
        self.assertLess(stream.tell(), len(data))


if __name__ == '__main__':
    unittest.main()
