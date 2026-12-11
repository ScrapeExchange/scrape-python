//! The channel change log: one group per command in segment files
//! `wal/<first_lsn:020>.log`, each after a [`Header`] of
//! [`FileKind::ChannelWal`] whose `wal_cut` field holds the segment's
//! first LSN.
//!
//! A group is framed as
//!
//! ```text
//! [len u32 LE][crc32 u32 LE][lsn u64 LE][count u16][entries…]
//! ```
//!
//! where `len` is the byte length of `lsn + count + entries` and the
//! CRC32 covers exactly those bytes. One LSN is assigned per group and
//! every entry of the group is replayed with that LSN, so a command's
//! entries commit atomically. LSNs start at 1 and increase by one per
//! group; `replay` returns 0 for an empty directory.
//!
//! A torn or CRC-bad group at the tail of the last segment is dropped
//! (and [`Wal::open`] truncates the file back to the last whole group
//! before appending). A bad group anywhere else is
//! [`WalError::Corrupt`]: it means an earlier segment lost data.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use backlog_core::fileformat::{FileKind, HEADER_LEN};
use backlog_core::walseg::{
    check_segment_header_kind, create_segment_kind, segment_firsts,
    segment_path, truncate_dir_before,
};

use crate::blobs::BlobField;
use crate::id::ChannelId;
use crate::record::{RECORD_LEN, Record};

/// Default rollover threshold of one segment file (64 MiB).
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

const GROUP_HEADER_LEN: usize = 8;
/// Smallest group body: the LSN and the entry count.
const MIN_BODY: usize = 10;

const TAG_PUT: u8 = 1;
const TAG_BLOB: u8 = 2;
const TAG_SCHED: u8 = 3;
const TAG_LEASE_GRANT: u8 = 4;
const TAG_LEASE_END: u8 = 5;
const TAG_DUE: u8 = 6;

/// One physical change of a channel command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// Replace the whole fixed record.
    Put { id: ChannelId, rec: Record },
    /// Set one blob field; `None` clears it.
    Blob {
        id: ChannelId,
        field: BlobField,
        value: Option<String>,
    },
    /// Append a schedule entry.
    Sched {
        tier: u8,
        id: ChannelId,
        due: u32,
        seq: u32,
    },
    /// Grant or extend a lease. A touch is a new `LeaseGrant` with the
    /// same `token` and the new `deadline`.
    LeaseGrant {
        id: ChannelId,
        tier: u8,
        deadline: u32,
        token: u64,
    },
    /// End a channel's lease.
    LeaseEnd { id: ChannelId },
    /// Put a soft-unavailable channel in the due index at `due`, or
    /// take it out when `due` is `0`. `REAPSOFT` reads the index
    /// instead of walking every partition.
    Due { id: ChannelId, due: u32 },
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("channel change log corrupt: {0}")]
    Corrupt(String),
    #[error(
        "channel change log poisoned by an earlier unrecoverable write error"
    )]
    Poisoned,
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// A bounds-checked read position into a group body.
struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Cursor<'a> {
        Cursor { bytes, pos: 0 }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end: usize = self.pos.checked_add(n)?;
        let slice: &'a [u8] = self.bytes.get(self.pos..end)?;
        self.pos = end;
        Some(slice)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    fn u128(&mut self) -> Option<u128> {
        Some(u128::from_le_bytes(self.take(16)?.try_into().ok()?))
    }

    fn done(&self) -> bool {
        self.pos == self.bytes.len()
    }
}

fn encode_entry(entry: &Entry, out: &mut Vec<u8>) {
    match entry {
        Entry::Put { id, rec } => {
            out.push(TAG_PUT);
            out.extend_from_slice(&id.0.to_le_bytes());
            out.extend_from_slice(&rec.encode());
        }
        Entry::Blob { id, field, value } => {
            out.push(TAG_BLOB);
            out.extend_from_slice(&id.0.to_le_bytes());
            out.push(*field as u8);
            match value {
                None => out.push(0),
                Some(text) => {
                    out.push(1);
                    let len: u32 = u32::try_from(text.len())
                        .expect("blob values fit in u32");
                    out.extend_from_slice(&len.to_le_bytes());
                    out.extend_from_slice(text.as_bytes());
                }
            }
        }
        Entry::Sched { tier, id, due, seq } => {
            out.push(TAG_SCHED);
            out.push(*tier);
            out.extend_from_slice(&id.0.to_le_bytes());
            out.extend_from_slice(&due.to_le_bytes());
            out.extend_from_slice(&seq.to_le_bytes());
        }
        Entry::LeaseGrant {
            id,
            tier,
            deadline,
            token,
        } => {
            out.push(TAG_LEASE_GRANT);
            out.extend_from_slice(&id.0.to_le_bytes());
            out.push(*tier);
            out.extend_from_slice(&deadline.to_le_bytes());
            out.extend_from_slice(&token.to_le_bytes());
        }
        Entry::LeaseEnd { id } => {
            out.push(TAG_LEASE_END);
            out.extend_from_slice(&id.0.to_le_bytes());
        }
        Entry::Due { id, due } => {
            out.push(TAG_DUE);
            out.extend_from_slice(&id.0.to_le_bytes());
            out.extend_from_slice(&due.to_le_bytes());
        }
    }
}

fn decode_entry(cursor: &mut Cursor<'_>) -> Option<Entry> {
    let tag: u8 = cursor.u8()?;
    Some(match tag {
        TAG_PUT => {
            let id: ChannelId = ChannelId(cursor.u128()?);
            let rec: Record = Record::decode(cursor.take(RECORD_LEN)?);
            Entry::Put { id, rec }
        }
        TAG_BLOB => {
            let id: ChannelId = ChannelId(cursor.u128()?);
            let field_id: u8 = cursor.u8()?;
            let field: BlobField = BlobField::ALL
                .iter()
                .copied()
                .find(|f| *f as u8 == field_id)?;
            let value: Option<String> = match cursor.u8()? {
                0 => None,
                1 => {
                    let len: usize = cursor.u32()? as usize;
                    let bytes: &[u8] = cursor.take(len)?;
                    Some(std::str::from_utf8(bytes).ok()?.to_string())
                }
                _ => return None,
            };
            Entry::Blob { id, field, value }
        }
        TAG_SCHED => Entry::Sched {
            tier: cursor.u8()?,
            id: ChannelId(cursor.u128()?),
            due: cursor.u32()?,
            seq: cursor.u32()?,
        },
        TAG_LEASE_GRANT => Entry::LeaseGrant {
            id: ChannelId(cursor.u128()?),
            tier: cursor.u8()?,
            deadline: cursor.u32()?,
            token: cursor.u64()?,
        },
        TAG_LEASE_END => Entry::LeaseEnd {
            id: ChannelId(cursor.u128()?),
        },
        TAG_DUE => Entry::Due {
            id: ChannelId(cursor.u128()?),
            due: cursor.u32()?,
        },
        _ => return None,
    })
}

fn encode_group(lsn: u64, entries: &[Entry]) -> Result<Vec<u8>, WalError> {
    let count: u16 = u16::try_from(entries.len()).map_err(|_| {
        WalError::Corrupt("group has more than 65535 entries".to_string())
    })?;
    let mut body: Vec<u8> = Vec::new();
    body.extend_from_slice(&lsn.to_le_bytes());
    body.extend_from_slice(&count.to_le_bytes());
    for entry in entries {
        encode_entry(entry, &mut body);
    }
    Ok(body)
}

fn decode_group(body: &[u8]) -> Option<(u64, Vec<Entry>)> {
    let mut cursor: Cursor<'_> = Cursor::new(body);
    let lsn: u64 = cursor.u64()?;
    let count: u16 = cursor.u16()?;
    let mut entries: Vec<Entry> = Vec::with_capacity(usize::from(count));
    for _ in 0..count {
        entries.push(decode_entry(&mut cursor)?);
    }
    if !cursor.done() {
        return None;
    }
    Some((lsn, entries))
}

/// The valid groups of one segment and the offset just past the last
/// whole group. `tail_bad` is true when a torn or CRC-bad group
/// follows.
struct SegmentRead {
    groups: Vec<(u64, Vec<Entry>)>,
    valid_end: u64,
    tail_bad: bool,
}

fn read_segment(dir: &Path, first: u64) -> Result<SegmentRead, WalError> {
    let mut bytes: Vec<u8> = Vec::new();
    File::open(segment_path(dir, first))?.read_to_end(&mut bytes)?;
    check_segment_header_kind(&bytes, first, FileKind::ChannelWal)
        .map_err(WalError::Corrupt)?;
    let mut pos: usize = HEADER_LEN;
    let mut groups: Vec<(u64, Vec<Entry>)> = Vec::new();
    let mut tail_bad: bool = false;
    while pos < bytes.len() {
        let Some(head) = bytes.get(pos..pos + GROUP_HEADER_LEN) else {
            tail_bad = true;
            break;
        };
        // A failed group is a torn tail only when nothing valid can
        // follow it: its body reaches the end of the file, or the rest
        // of the file is zeros (blocks allocated but never written).
        // Anything else is corruption in the middle of the segment;
        // cutting there would drop groups already acknowledged.
        let rest_is_tail = |end: usize| -> bool {
            end >= bytes.len() || bytes[pos..].iter().all(|&b| b == 0)
        };
        let len: usize =
            u32::from_le_bytes(head[0..4].try_into().expect("four bytes"))
                as usize;
        let crc: u32 =
            u32::from_le_bytes(head[4..8].try_into().expect("four bytes"));
        let body_start: usize = pos + GROUP_HEADER_LEN;
        let Some(end) = body_start.checked_add(len) else {
            tail_bad = true;
            break;
        };
        let Some(body) = bytes.get(body_start..end) else {
            tail_bad = true;
            break;
        };
        if len < MIN_BODY || crc32fast::hash(body) != crc {
            if !rest_is_tail(end) {
                return Err(WalError::Corrupt(format!(
                    "segment {first}: bad group at offset {pos}"
                )));
            }
            tail_bad = true;
            break;
        }
        let Some(group) = decode_group(body) else {
            if !rest_is_tail(end) {
                return Err(WalError::Corrupt(format!(
                    "segment {first}: undecodable group at offset {pos}"
                )));
            }
            tail_bad = true;
            break;
        };
        groups.push(group);
        pos = end;
    }
    Ok(SegmentRead {
        groups,
        valid_end: pos as u64,
        tail_bad,
    })
}

/// Call `f` for every entry of every group with `lsn >= from`, in
/// order, and return the last valid LSN (0 when the directory is
/// empty). A torn or CRC-bad group at the tail of the last segment is
/// dropped; one anywhere else is [`WalError::Corrupt`].
pub fn replay(
    dir: &Path,
    from: u64,
    mut f: impl FnMut(u64, Entry),
) -> Result<u64, WalError> {
    let firsts: Vec<u64> = segment_firsts(dir)?;
    let count: usize = firsts.len();
    let mut last: u64 = 0;
    for (i, first) in firsts.into_iter().enumerate() {
        let segment: SegmentRead = read_segment(dir, first)?;
        if segment.tail_bad && i + 1 != count {
            return Err(WalError::Corrupt(format!(
                "segment {first} is not a complete prefix"
            )));
        }
        for (lsn, entries) in segment.groups {
            last = lsn;
            if lsn >= from {
                for entry in entries {
                    f(lsn, entry);
                }
            }
        }
    }
    Ok(last)
}

/// Bytes over all segment files in *dir* (0 when unreadable).
fn dir_size(dir: &Path) -> u64 {
    let mut total: u64 = 0;
    if let Ok(firsts) = segment_firsts(dir) {
        for first in firsts {
            if let Ok(meta) = fs::metadata(segment_path(dir, first)) {
                total += meta.len();
            }
        }
    }
    total
}

pub struct Wal {
    dir: PathBuf,
    segment_bytes: u64,
    file: File,
    next_lsn: u64,
    size: u64,
    /// Bytes over all segments, kept up to date so callers checking
    /// the WAL cap on every command never touch the file system.
    total: u64,
    poisoned: bool,
}

impl Wal {
    /// Open (or create) the change log in *dir*, dropping a torn tail
    /// group from the last segment.
    pub fn open(dir: &Path) -> Result<Wal, WalError> {
        Wal::open_with(dir, DEFAULT_SEGMENT_BYTES)
    }

    /// Open with a custom segment rollover threshold (tests use a
    /// small value).
    pub fn open_with(dir: &Path, segment_bytes: u64) -> Result<Wal, WalError> {
        fs::create_dir_all(dir)?;
        let firsts: Vec<u64> = segment_firsts(dir)?;
        let Some(&last) = firsts.last() else {
            let file: File = create_segment_kind(dir, 1, FileKind::ChannelWal)?;
            return Ok(Wal::from_parts(
                dir,
                segment_bytes,
                file,
                1,
                HEADER_LEN as u64,
            ));
        };
        for &first in &firsts[..firsts.len() - 1] {
            let segment: SegmentRead = read_segment(dir, first)?;
            if segment.tail_bad {
                return Err(WalError::Corrupt(format!(
                    "segment {first} is not a complete prefix"
                )));
            }
        }
        let segment: SegmentRead = read_segment(dir, last)?;
        let mut file: File = OpenOptions::new()
            .write(true)
            .open(segment_path(dir, last))?;
        if segment.tail_bad {
            file.set_len(segment.valid_end)?;
            file.sync_all()?;
        }
        let next_lsn: u64 = segment
            .groups
            .last()
            .map_or(last, |(lsn, _)| lsn.saturating_add(1));
        file.seek(SeekFrom::End(0))?;
        let size: u64 = file.metadata()?.len();
        Ok(Wal::from_parts(dir, segment_bytes, file, next_lsn, size))
    }

    fn from_parts(
        dir: &Path,
        segment_bytes: u64,
        file: File,
        next_lsn: u64,
        size: u64,
    ) -> Wal {
        Wal {
            dir: dir.to_path_buf(),
            segment_bytes,
            file,
            next_lsn,
            size,
            total: dir_size(dir),
            poisoned: false,
        }
    }

    /// The LSN the next group will get.
    pub fn next_lsn(&self) -> u64 {
        self.next_lsn
    }

    /// Append one group and return its LSN. On a write error the
    /// segment is cut back to its last whole group.
    pub fn append(&mut self, entries: &[Entry]) -> Result<u64, WalError> {
        if self.poisoned {
            return Err(WalError::Poisoned);
        }
        let body: Vec<u8> = encode_group(self.next_lsn, entries)?;
        let len: u32 = u32::try_from(body.len())
            .map_err(|_| WalError::Corrupt("group too large".to_string()))?;
        if self.size >= self.segment_bytes && self.size > HEADER_LEN as u64 {
            self.rotate()?;
        }
        let crc: u32 = crc32fast::hash(&body);
        let mut record: Vec<u8> =
            Vec::with_capacity(GROUP_HEADER_LEN + body.len());
        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(&crc.to_le_bytes());
        record.extend_from_slice(&body);
        let good: u64 = self.size;
        if let Err(err) = self.file.write_all(&record) {
            let rollback: io::Result<u64> = self
                .file
                .set_len(good)
                .and_then(|_| self.file.seek(SeekFrom::Start(good)));
            if rollback.is_err() {
                self.poisoned = true;
            }
            return Err(WalError::Io(err));
        }
        let lsn: u64 = self.next_lsn;
        self.size += record.len() as u64;
        self.total += record.len() as u64;
        self.next_lsn += 1;
        Ok(lsn)
    }

    fn rotate(&mut self) -> Result<(), WalError> {
        self.file.sync_data()?;
        self.file = create_segment_kind(
            &self.dir,
            self.next_lsn,
            FileKind::ChannelWal,
        )?;
        self.size = HEADER_LEN as u64;
        self.total += HEADER_LEN as u64;
        Ok(())
    }

    /// fsync the current segment.
    pub fn sync(&mut self) -> Result<(), WalError> {
        self.file.sync_data()?;
        Ok(())
    }

    /// Total size of every segment file (tracked, no file system
    /// access).
    pub fn size_bytes(&self) -> u64 {
        self.total
    }

    /// Delete whole segments whose entries all lie below *lsn*. The
    /// current segment is never deleted.
    pub fn truncate_before(&mut self, lsn: u64) -> Result<(), WalError> {
        let result: io::Result<()> = truncate_dir_before(&self.dir, lsn);
        self.total = dir_size(&self.dir);
        result?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHANNEL_A: &str = "UCIDDTKpFprPwQ36bbhYbSvw";
    const CHANNEL_B: &str = "UC6SOIzIoYSUqawUdE2MPMzA";

    fn id(value: &str) -> ChannelId {
        ChannelId::parse(value).unwrap()
    }

    fn rec(seed: u8) -> Record {
        let mut record: Record = Record::decode(&[0u8; RECORD_LEN]);
        record.tier = seed;
        record.sched_seq = u32::from(seed) + 1;
        record.next_due = u32::from(seed) * 100;
        record
    }

    fn put(seed: u8) -> Entry {
        Entry::Put {
            id: id(CHANNEL_A),
            rec: rec(seed),
        }
    }

    fn every_kind() -> Vec<Entry> {
        vec![
            Entry::Put {
                id: id(CHANNEL_A),
                rec: rec(3),
            },
            Entry::Blob {
                id: id(CHANNEL_A),
                field: BlobField::Note,
                value: Some("a note".to_string()),
            },
            Entry::Blob {
                id: id(CHANNEL_B),
                field: BlobField::Handle,
                value: None,
            },
            Entry::Sched {
                tier: 2,
                id: id(CHANNEL_B),
                due: 1_234,
                seq: 7,
            },
            Entry::LeaseGrant {
                id: id(CHANNEL_A),
                tier: 1,
                deadline: 999,
                token: 42,
            },
            Entry::LeaseEnd { id: id(CHANNEL_A) },
        ]
    }

    #[test]
    fn append_replay_roundtrip() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let groups: Vec<Vec<Entry>> =
            vec![every_kind(), vec![put(5)], vec![put(6), put(7)]];
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            for (i, group) in groups.iter().enumerate() {
                assert_eq!(w.append(group).unwrap(), i as u64 + 1);
            }
            w.sync().unwrap();
        }
        let mut seen: Vec<(u64, Entry)> = Vec::new();
        let last: u64 =
            replay(d.path(), 0, |lsn, entry| seen.push((lsn, entry))).unwrap();
        assert_eq!(last, 3);
        let mut expected: Vec<(u64, Entry)> = Vec::new();
        for (i, group) in groups.into_iter().enumerate() {
            for entry in group {
                expected.push((i as u64 + 1, entry));
            }
        }
        assert_eq!(seen, expected);
    }

    #[test]
    fn every_entry_kind_roundtrips() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let group: Vec<Entry> = every_kind();
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            assert_eq!(w.append(&group).unwrap(), 1);
        }
        let mut seen: Vec<Entry> = Vec::new();
        let last: u64 =
            replay(d.path(), 0, |_, entry| seen.push(entry)).unwrap();
        assert_eq!(last, 1);
        assert_eq!(seen, group);
        // The `None` blob stays `None` and the lease token survives.
        assert!(matches!(seen[2], Entry::Blob { value: None, .. }));
        assert!(matches!(seen[4], Entry::LeaseGrant { token: 42, .. }));
    }

    #[test]
    fn torn_tail_group_dropped() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            for i in 0..3 {
                w.append(&[put(i)]).unwrap();
            }
        }
        let path: PathBuf = segment_path(d.path(), 1);
        let len: u64 = std::fs::metadata(&path).unwrap().len();
        let file: File = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 5).unwrap();
        drop(file);

        let mut seen: Vec<u64> = Vec::new();
        let last: u64 = replay(d.path(), 0, |lsn, _| seen.push(lsn)).unwrap();
        assert_eq!(seen, vec![1, 2]);
        assert_eq!(last, 2);

        let mut w: Wal = Wal::open(d.path()).unwrap();
        assert_eq!(w.next_lsn(), 3);
        assert_eq!(w.append(&[put(9)]).unwrap(), 3);
        drop(w);
        let mut seen: Vec<u64> = Vec::new();
        let last: u64 = replay(d.path(), 0, |lsn, _| seen.push(lsn)).unwrap();
        assert_eq!(seen, vec![1, 2, 3]);
        assert_eq!(last, 3);
    }

    #[test]
    fn replay_from_lsn_skips_earlier() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            for i in 0..5 {
                w.append(&[put(i)]).unwrap();
            }
        }
        let mut seen: Vec<u64> = Vec::new();
        let last: u64 = replay(d.path(), 3, |lsn, _| seen.push(lsn)).unwrap();
        assert_eq!(seen, vec![3, 4, 5]);
        assert_eq!(last, 5);
    }

    #[test]
    fn open_continues_lsn_after_reopen() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            assert_eq!(w.append(&[put(1)]).unwrap(), 1);
            assert_eq!(w.append(&[put(2)]).unwrap(), 2);
        }
        let mut w: Wal = Wal::open(d.path()).unwrap();
        assert_eq!(w.next_lsn(), 3);
        assert_eq!(w.append(&[put(3)]).unwrap(), 3);
        drop(w);
        let last: u64 = replay(d.path(), 0, |_, _| {}).unwrap();
        assert_eq!(last, 3);
    }

    #[test]
    fn rollover_and_truncate_before() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let threshold: u64 = HEADER_LEN as u64 + 1;
        let mut w: Wal = Wal::open_with(d.path(), threshold).unwrap();
        for i in 0..5 {
            w.append(&[put(i)]).unwrap();
        }
        assert_eq!(segment_firsts(d.path()).unwrap(), vec![1, 2, 3, 4, 5]);
        let before: u64 = w.size_bytes();
        w.truncate_before(4).unwrap();
        assert_eq!(segment_firsts(d.path()).unwrap(), vec![4, 5]);
        let after: u64 = w.size_bytes();
        assert!(after < before, "{after} not below {before}");
        let mut seen: Vec<u64> = Vec::new();
        let last: u64 = replay(d.path(), 0, |lsn, _| seen.push(lsn)).unwrap();
        assert_eq!(seen, vec![4, 5]);
        assert_eq!(last, 5);
        // The open handle keeps appending after the deletion.
        assert_eq!(w.append(&[put(8)]).unwrap(), 6);
    }

    #[test]
    fn corrupt_middle_group_is_error() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let threshold: u64 = HEADER_LEN as u64 + 1;
        let mut w: Wal = Wal::open_with(d.path(), threshold).unwrap();
        for i in 0..5 {
            w.append(&[put(i)]).unwrap();
        }
        drop(w);
        let path: PathBuf = segment_path(d.path(), 3);
        let mut bytes: Vec<u8> = std::fs::read(&path).unwrap();
        let offset: usize = HEADER_LEN + GROUP_HEADER_LEN;
        bytes[offset] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let err: WalError = replay(d.path(), 0, |_, _| {})
            .expect_err("corrupt middle segment replayed");
        assert!(matches!(err, WalError::Corrupt(_)), "{err:?}");
        // Opening for append must refuse it too, since it is not the
        // last segment.
        assert!(Wal::open_with(d.path(), threshold).is_err());
    }

    #[test]
    fn corrupt_group_mid_last_segment_is_error() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            for i in 0..3 {
                w.append(&[put(i)]).unwrap();
            }
        }
        let path: PathBuf = segment_path(d.path(), 1);
        let mut bytes: Vec<u8> = std::fs::read(&path).unwrap();
        // Flip a byte in the first group's body; groups 2 and 3 follow.
        bytes[HEADER_LEN + GROUP_HEADER_LEN + 12] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();
        let err: WalError =
            replay(d.path(), 0, |_, _| {}).expect_err("corrupt group replayed");
        assert!(matches!(err, WalError::Corrupt(_)), "{err:?}");
        assert!(Wal::open(d.path()).is_err(), "open truncated good groups");
        assert_eq!(std::fs::read(&path).unwrap(), bytes, "file was changed");
    }

    #[test]
    fn zero_filled_tail_is_dropped() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut w: Wal = Wal::open(d.path()).unwrap();
            w.append(&[put(1)]).unwrap();
            w.append(&[put(2)]).unwrap();
        }
        let path: PathBuf = segment_path(d.path(), 1);
        let mut bytes: Vec<u8> = std::fs::read(&path).unwrap();
        bytes.extend_from_slice(&[0u8; 4096]);
        std::fs::write(&path, &bytes).unwrap();
        let last: u64 = replay(d.path(), 0, |_, _| {}).unwrap();
        assert_eq!(last, 2);
        let mut w: Wal = Wal::open(d.path()).unwrap();
        assert_eq!(w.append(&[put(3)]).unwrap(), 3);
    }

    #[test]
    fn size_bytes_tracks_appends_and_truncation() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let threshold: u64 = HEADER_LEN as u64 + 1;
        let mut w: Wal = Wal::open_with(d.path(), threshold).unwrap();
        for i in 0..4 {
            w.append(&[put(i)]).unwrap();
        }
        assert_eq!(w.size_bytes(), dir_size(d.path()));
        w.truncate_before(3).unwrap();
        assert_eq!(w.size_bytes(), dir_size(d.path()));
        w.append(&[put(9)]).unwrap();
        assert_eq!(w.size_bytes(), dir_size(d.path()));
    }

    #[test]
    fn empty_dir_replays_to_zero() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let last: u64 = replay(d.path(), 0, |_, _| {}).unwrap();
        assert_eq!(last, 0);
    }
}
