//! A partition's base generation: sorted IDs, records and blobs.
//!
//! A partition directory is `dir/p<pp>/` where `pp` is the partition
//! number in two lowercase hex digits. It holds three generation
//! files, `<name>.<gen>` with `gen` zero-padded to eight digits:
//!
//! - `ids.<gen>`: sorted `u128` IDs, little-endian, 16 bytes each;
//! - `recs.<gen>`: the records in the same order, `RECORD_LEN` bytes
//!   each, so record *i* belongs to ID *i*;
//! - `blobs.<gen>`: sorted entries for the records whose `HAS_BLOBS`
//!   flag is set only, each `(id u128 LE, len u32 LE, Blobs::encode)`
//!   with `len` the byte length of the encoded blobs.
//!
//! Generation 0 means "empty partition" and has no files.
//!
//! ## Header and channel block
//!
//! Every file starts with the shared [`Header`]. Its `count` is the
//! generation's record count in all three files: the blobs file's
//! entry count can be smaller, because only records with `HAS_BLOBS`
//! have one, and is found by scanning the file. `generation`,
//! `wal_cut`, `count` and the file kinds must agree across the three
//! files.
//!
//! The shared header has only seven `state_counts` slots, while a
//! partition has fourteen states. So `ids.<gen>` carries, right after
//! the 128-byte header, a channel block:
//!
//! ```text
//! [block_len u32][crc32 u32][RECORD_LAYOUT_VERSION u16][partition u8]
//! [Counts::encode bytes]
//! ```
//!
//! `block_len` is the block's total length, including the eight-byte
//! length/CRC prefix; the CRC covers the bytes after that prefix. The
//! ID array starts at `HEADER_LEN + block_len`.
//!
//! Opening checks the magic, format version and header CRC (through
//! [`Header::decode`]), the file kinds and key types, the generation,
//! count and `wal_cut`, the block CRC, the record layout version (an
//! error names both versions) and the file sizes. It does **not**
//! checksum the whole payload: startup runs over 256 partitions and
//! must stay fast.
//!
//! ## Lookup
//!
//! `open` mmaps the three files and keeps a sparse index of every
//! [`INDEX_STRIDE`]th ID, for `ids` and for `blobs`. `get` binary
//! searches the sparse index and then scans at most one stride.

use std::fs::{self, File};
use std::io::{self, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use backlog_core::fileformat::{FileKind, HEADER_LEN, Header, KeyType};
use backlog_core::fsutil::{fsync_dir, tmp_path};
use backlog_core::pacing::{PacedFile, Pacer};
use memmap2::{Advice, Mmap};

use crate::blobs::Blobs;
use crate::counts::Counts;
use crate::id::ChannelId;
use crate::record::{Flags, RECORD_LAYOUT_VERSION, RECORD_LEN, Record};

/// Every this many entries, one ID goes into the sparse index.
pub const INDEX_STRIDE: usize = 4096;

/// Blob entries between two in-memory blob index points. Entries vary
/// in length, so a lookup steps over at most this many; at 24 bytes a
/// point, a store of 100 M blob entries spends about 38 MB on them.
pub const BLOB_INDEX_STRIDE: usize = 64;

/// Bytes of one ID in `ids.<gen>`.
const ID_LEN: usize = 16;
/// Bytes of a blob entry's `(id, len)` prefix.
const BLOB_PREFIX: usize = 20;
/// The `[block_len u32][crc32 u32]` prefix of the channel block.
const BLOCK_PREFIX: usize = 8;
/// The block's fixed part: layout version `u16` and partition `u8`.
const BLOCK_FIXED: usize = 3;
/// State counts that fit in the shared header.
const HEADER_STATES: usize = 7;

/// `dir/p<pp>/`, the directory of partition `p`.
fn partition_dir(dir: &Path, p: u8) -> PathBuf {
    dir.join(format!("p{p:02x}"))
}

/// A generation file path inside the partition directory.
fn generation_path(part: &Path, name: &str, generation: u64) -> PathBuf {
    part.join(format!("{name}.{generation:08}"))
}

/// The states the shared header can carry.
fn header_state_counts(counts: &Counts) -> [u64; HEADER_STATES] {
    let mut out: [u64; HEADER_STATES] = [0; HEADER_STATES];
    out.copy_from_slice(&counts.by_state[..HEADER_STATES]);
    out
}

/// An invalid-generation error.
fn corrupt(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

fn read_u128(bytes: &[u8], offset: usize) -> Option<u128> {
    let slice: &[u8] = bytes.get(offset..offset.checked_add(16)?)?;
    Some(u128::from_le_bytes(slice.try_into().ok()?))
}

fn read_u32(bytes: &[u8], offset: usize) -> Option<u32> {
    let slice: &[u8] = bytes.get(offset..offset.checked_add(4)?)?;
    Some(u32::from_le_bytes(slice.try_into().ok()?))
}

/// Encode the channel block that follows the `ids.<gen>` header.
fn encode_channel_block(p: u8, counts: &Counts) -> Vec<u8> {
    let payload: Vec<u8> = counts.encode();
    let block_len: usize = BLOCK_PREFIX + BLOCK_FIXED + payload.len();
    let mut block: Vec<u8> = Vec::with_capacity(block_len);
    block.extend_from_slice(&(block_len as u32).to_le_bytes());
    block.extend_from_slice(&0u32.to_le_bytes());
    block.extend_from_slice(&RECORD_LAYOUT_VERSION.to_le_bytes());
    block.push(p);
    block.extend_from_slice(&payload);
    let crc: u32 = crc32fast::hash(&block[BLOCK_PREFIX..]);
    block[4..8].copy_from_slice(&crc.to_le_bytes());
    block
}

/// Validate the channel block of a mapped `ids.<gen>` and return its
/// counts and total length.
fn decode_channel_block(bytes: &[u8], p: u8) -> io::Result<(Counts, usize)> {
    let block_len: usize = read_u32(bytes, HEADER_LEN)
        .ok_or_else(|| corrupt("channel block is truncated"))?
        as usize;
    if block_len < BLOCK_PREFIX + BLOCK_FIXED {
        return Err(corrupt("channel block is too short"));
    }
    let end: usize = HEADER_LEN
        .checked_add(block_len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| corrupt("channel block runs past the file end"))?;
    let stored_crc: u32 = read_u32(bytes, HEADER_LEN + 4)
        .ok_or_else(|| corrupt("channel block is truncated"))?;
    if crc32fast::hash(&bytes[HEADER_LEN + BLOCK_PREFIX..end]) != stored_crc {
        return Err(corrupt("channel block checksum mismatch"));
    }
    let at: usize = HEADER_LEN + BLOCK_PREFIX;
    let version: u16 = u16::from_le_bytes([bytes[at], bytes[at + 1]]);
    if version != RECORD_LAYOUT_VERSION {
        return Err(corrupt(format!(
            "record layout version {version}, expected \
             {RECORD_LAYOUT_VERSION}"
        )));
    }
    let stored_partition: u8 = bytes[at + 2];
    if stored_partition != p {
        return Err(corrupt(format!(
            "channel block is for partition {stored_partition}, \
             expected {p}"
        )));
    }
    let counts: Counts = Counts::decode(&bytes[at + BLOCK_FIXED..end])
        .map_err(|err| corrupt(format!("channel counts: {err}")))?;
    Ok((counts, block_len))
}

/// Open and mmap one generation file, checking kind, key type and
/// generation.
fn map_generation(
    path: &Path,
    kind: FileKind,
    generation: u64,
) -> io::Result<(Header, Mmap)> {
    let file: File = File::open(path).map_err(|err| context(path, err))?;
    // SAFETY: generation files are immutable once renamed into place;
    // nothing writes to them while they are mapped.
    let map: Mmap =
        unsafe { Mmap::map(&file) }.map_err(|err| context(path, err))?;
    let header: Header = Header::decode(&map)
        .map_err(|err| corrupt(format!("{}: {err}", path.display())))?;
    if header.kind != kind {
        return Err(corrupt(format!(
            "{}: unexpected file kind {:?}, expected {kind:?}",
            path.display(),
            header.kind
        )));
    }
    if header.key_type != KeyType::U128 {
        return Err(corrupt(format!(
            "{}: unexpected key type {:?}, expected U128",
            path.display(),
            header.key_type
        )));
    }
    if header.generation != generation {
        return Err(corrupt(format!(
            "{}: generation {}, expected {generation}",
            path.display(),
            header.generation
        )));
    }
    Ok((header, map))
}

/// Attach a file path to an I/O error.
fn context(path: &Path, err: io::Error) -> io::Error {
    io::Error::new(err.kind(), format!("{}: {err}", path.display()))
}

#[cfg(test)]
thread_local! {
    /// IDs read from the ids file by lookups on this thread.
    static ID_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Blob entries stepped over by lookups on this thread.
    static BLOB_STEPS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// `(ids read, blob entries stepped)` by lookups on this thread since
/// the last [`reset_lookup_probes`].
#[cfg(test)]
pub(crate) fn lookup_probes() -> (u64, u64) {
    (ID_READS.with(|c| c.get()), BLOB_STEPS.with(|c| c.get()))
}

#[cfg(test)]
pub(crate) fn reset_lookup_probes() {
    ID_READS.with(|c| c.set(0));
    BLOB_STEPS.with(|c| c.set(0));
}

/// One partition's current base generation, mmap'd and read-only.
pub struct PartitionBase {
    count: u64,
    counts: Counts,
    wal_cut: u64,
    ids: Option<Mmap>,
    recs: Option<Mmap>,
    blobs: Option<Mmap>,
    /// Offset of the first ID in `ids`.
    ids_offset: usize,
    /// ID of every [`INDEX_STRIDE`]th record.
    ids_index: Vec<u128>,
    /// `(id, file offset)` of every [`BLOB_INDEX_STRIDE`]th blob entry.
    blobs_index: Vec<(u128, usize)>,
}

impl PartitionBase {
    /// An empty partition (generation 0 or a generation without
    /// records); it has no files and every lookup misses.
    fn empty() -> PartitionBase {
        PartitionBase {
            count: 0,
            counts: Counts::default(),
            wal_cut: 0,
            ids: None,
            recs: None,
            blobs: None,
            ids_offset: 0,
            ids_index: Vec::new(),
            blobs_index: Vec::new(),
        }
    }

    /// Open generation `generation` of partition `p`. Generation 0 is
    /// the empty partition and has no files.
    pub fn open(
        dir: &Path,
        p: u8,
        generation: u64,
    ) -> io::Result<PartitionBase> {
        if generation == 0 {
            return Ok(PartitionBase::empty());
        }
        let part: PathBuf = partition_dir(dir, p);
        let ids_path: PathBuf = generation_path(&part, "ids", generation);
        let recs_path: PathBuf = generation_path(&part, "recs", generation);
        let blobs_path: PathBuf = generation_path(&part, "blobs", generation);
        let (ids_header, ids) =
            map_generation(&ids_path, FileKind::ChannelIds, generation)?;
        let (recs_header, recs) =
            map_generation(&recs_path, FileKind::ChannelRecs, generation)?;
        let (blobs_header, blobs) =
            map_generation(&blobs_path, FileKind::ChannelBlobs, generation)?;

        let count: u64 = ids_header.count;
        if recs_header.count != count || blobs_header.count != count {
            return Err(corrupt(format!(
                "partition {p} generation {generation}: record counts \
                 {} and {} do not match {count}",
                recs_header.count, blobs_header.count
            )));
        }
        if recs_header.wal_cut != ids_header.wal_cut
            || blobs_header.wal_cut != ids_header.wal_cut
        {
            return Err(corrupt(format!(
                "partition {p} generation {generation}: wal_cut does \
                 not match"
            )));
        }

        let (counts, block_len) = decode_channel_block(&ids, p)?;
        let ids_offset: usize = HEADER_LEN + block_len;
        let ids_len: u64 =
            ids_offset as u64 + count.saturating_mul(ID_LEN as u64);
        if ids.len() as u64 != ids_len {
            return Err(corrupt(format!(
                "{}: {} bytes, expected {ids_len}",
                ids_path.display(),
                ids.len()
            )));
        }
        let recs_len: u64 =
            HEADER_LEN as u64 + count.saturating_mul(RECORD_LEN as u64);
        if recs.len() as u64 != recs_len {
            return Err(corrupt(format!(
                "{}: {} bytes, expected {recs_len}",
                recs_path.display(),
                recs.len()
            )));
        }
        if blobs.len() < HEADER_LEN {
            return Err(corrupt(format!(
                "{}: too short for a header",
                blobs_path.display()
            )));
        }

        let mut ids_index: Vec<u128> =
            Vec::with_capacity((count as usize).div_ceil(INDEX_STRIDE));
        for position in (0..count as usize).step_by(INDEX_STRIDE) {
            let id: u128 = read_u128(&ids, ids_offset + position * ID_LEN)
                .ok_or_else(|| corrupt("ids file is truncated"))?;
            ids_index.push(id);
        }

        let mut blobs_index: Vec<(u128, usize)> = Vec::new();
        let mut offset: usize = HEADER_LEN;
        let mut entry: usize = 0;
        let mut previous: Option<u128> = None;
        while offset < blobs.len() {
            let id: u128 = read_u128(&blobs, offset)
                .ok_or_else(|| corrupt("blobs file has a truncated id"))?;
            let len: usize = read_u32(&blobs, offset + 16)
                .ok_or_else(|| corrupt("blobs file has a truncated length"))?
                as usize;
            let data_end: usize = offset
                .checked_add(BLOB_PREFIX + len)
                .filter(|end| *end <= blobs.len())
                .ok_or_else(|| corrupt("blob entry runs past the file end"))?;
            if previous.is_some_and(|last| id <= last) {
                return Err(corrupt(format!(
                    "{}: blob ids are not strictly increasing",
                    blobs_path.display()
                )));
            }
            if entry.is_multiple_of(BLOB_INDEX_STRIDE) {
                blobs_index.push((id, offset));
            }
            previous = Some(id);
            entry += 1;
            offset = data_end;
        }

        ids.advise(Advice::Random)?;
        recs.advise(Advice::Random)?;
        blobs.advise(Advice::Random)?;
        Ok(PartitionBase {
            count,
            counts,
            wal_cut: ids_header.wal_cut,
            ids: Some(ids),
            recs: Some(recs),
            blobs: Some(blobs),
            ids_offset,
            ids_index,
            blobs_index,
        })
    }

    /// The record of `id` without its blobs.
    pub fn record(&self, id: ChannelId) -> Option<Record> {
        self.find(id.0).map(|position| self.record_at(position))
    }

    /// The record and, when the record has blobs, its blob entry.
    pub fn get(&self, id: ChannelId) -> Option<(Record, Option<Blobs>)> {
        let position: usize = self.find(id.0)?;
        let record: Record = self.record_at(position);
        let blobs: Option<Blobs> = if record.flags.contains(Flags::HAS_BLOBS) {
            self.blob_entry(id.0)
        } else {
            None
        };
        Some((record, blobs))
    }

    /// All `(id, record)` pairs in partition/ID order.
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            base: self,
            position: 0,
        }
    }

    /// The counts stored in the generation header.
    pub fn header_counts(&self) -> &Counts {
        &self.counts
    }

    /// The last LSN merged into this generation.
    pub fn wal_cut(&self) -> u64 {
        self.wal_cut
    }

    /// The record at `position`, which must be below the count.
    fn record_at(&self, position: usize) -> Record {
        let recs: &Mmap = self.recs.as_ref().expect("non-empty base");
        let offset: usize = HEADER_LEN + position * RECORD_LEN;
        Record::decode(&recs[offset..offset + RECORD_LEN])
    }

    fn id_at(&self, position: usize) -> u128 {
        #[cfg(test)]
        ID_READS.with(|c| c.set(c.get() + 1));
        let ids: &Mmap = self.ids.as_ref().expect("non-empty base");
        read_u128(ids, self.ids_offset + position * ID_LEN)
            .expect("ids file was size-checked on open")
    }

    /// The position of `id`, or `None`.
    fn find(&self, id: u128) -> Option<usize> {
        if self.count == 0 {
            return None;
        }
        let slot: usize = self
            .ids_index
            .partition_point(|probe| *probe <= id)
            .checked_sub(1)?;
        // IDs are fixed-width and sorted: binary-search the block.
        let mut low: usize = slot * INDEX_STRIDE;
        let mut high: usize =
            (low + INDEX_STRIDE).min(self.count as usize);
        while low < high {
            let middle: usize = low + (high - low) / 2;
            match self.id_at(middle).cmp(&id) {
                std::cmp::Ordering::Equal => return Some(middle),
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
            }
        }
        None
    }

    /// The blob entry of `id`, or `None` when absent or unreadable.
    fn blob_entry(&self, id: u128) -> Option<Blobs> {
        let blobs: &Mmap = self.blobs.as_ref()?;
        let slot: usize = self
            .blobs_index
            .partition_point(|(probe, _)| *probe <= id)
            .checked_sub(1)?;
        let start: usize = self.blobs_index[slot].1;
        let end: usize = self
            .blobs_index
            .get(slot + 1)
            .map(|(_, offset)| *offset)
            .unwrap_or(blobs.len());
        let mut offset: usize = start;
        while offset < end {
            #[cfg(test)]
            BLOB_STEPS.with(|c| c.set(c.get() + 1));
            let probe: u128 = read_u128(blobs, offset)?;
            if probe == id {
                let len: usize = read_u32(blobs, offset + 16)? as usize;
                let data: &[u8] = blobs
                    .get(offset + BLOB_PREFIX..offset + BLOB_PREFIX + len)?;
                return Blobs::decode(data).ok();
            }
            if probe > id {
                return None;
            }
            let len: usize = read_u32(blobs, offset + 16)? as usize;
            offset += BLOB_PREFIX + len;
        }
        None
    }
}

/// A sequential pass over a [`PartitionBase`].
pub struct Iter<'a> {
    base: &'a PartitionBase,
    position: usize,
}

impl Iterator for Iter<'_> {
    type Item = (ChannelId, Record);

    fn next(&mut self) -> Option<Self::Item> {
        if self.position >= self.base.count as usize {
            return None;
        }
        let position: usize = self.position;
        self.position += 1;
        let id: ChannelId = ChannelId(self.base.id_at(position));
        Some((id, self.base.record_at(position)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let left: usize = self.base.count as usize - self.position;
        (left, Some(left))
    }
}

impl ExactSizeIterator for Iter<'_> {}

/// Write generation `generation` of partition `p` from sorted `items`
/// and return the counts written into its header.
///
/// IDs must be strictly increasing; anything else is an
/// [`io::ErrorKind::InvalidInput`] error. `HAS_BLOBS` is set when an
/// item carries a non-empty blob entry and cleared otherwise. The
/// three files are written as `.tmp` through `pacer`, fsynced,
/// renamed, and the partition directory is fsynced. It is created
/// when missing.
pub fn write_generation(
    dir: &Path,
    p: u8,
    generation: u64,
    wal_cut: u64,
    items: impl Iterator<Item = (ChannelId, Record, Option<Blobs>)>,
    pacer: &Arc<Pacer>,
) -> io::Result<Counts> {
    let part: PathBuf = partition_dir(dir, p);
    fs::create_dir_all(&part)?;
    let ids_path: PathBuf = generation_path(&part, "ids", generation);
    let recs_path: PathBuf = generation_path(&part, "recs", generation);
    let blobs_path: PathBuf = generation_path(&part, "blobs", generation);

    // The three files draw on the caller's pacer, so every merge
    // shares the server-wide write budget.
    let mut ids_writer: BufWriter<PacedFile> = paced_tmp(&ids_path, pacer)?;
    let mut recs_writer: BufWriter<PacedFile> = paced_tmp(&recs_path, pacer)?;
    let mut blobs_writer: BufWriter<PacedFile> = paced_tmp(&blobs_path, pacer)?;

    let mut counts: Counts = Counts::default();
    let mut ids: Vec<u8> = Vec::new();
    let mut count: u64 = 0;
    let mut previous: Option<u128> = None;
    for (id, mut record, blobs) in items {
        if previous.is_some_and(|last| id.0 <= last) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("id {id} is not strictly increasing"),
            ));
        }
        previous = Some(id.0);
        let blobs: Option<Blobs> = blobs.filter(|blobs| !blobs.is_empty());
        match &blobs {
            Some(_) => record.flags.insert(Flags::HAS_BLOBS),
            None => record.flags.remove(Flags::HAS_BLOBS),
        }
        ids.extend_from_slice(&id.0.to_le_bytes());
        recs_writer.write_all(&record.encode())?;
        if let Some(blobs) = &blobs {
            let encoded: Vec<u8> = blobs.encode();
            let len: u32 = u32::try_from(encoded.len()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "blob entry does not fit in u32",
                )
            })?;
            blobs_writer.write_all(&id.0.to_le_bytes())?;
            blobs_writer.write_all(&len.to_le_bytes())?;
            blobs_writer.write_all(&encoded)?;
        }
        counts.add(&record);
        count += 1;
    }

    let block: Vec<u8> = encode_channel_block(p, &counts);
    ids_writer.write_all(&block)?;
    ids_writer.write_all(&ids)?;

    let state_counts: [u64; HEADER_STATES] = header_state_counts(&counts);
    let ids_header: Header = Header {
        kind: FileKind::ChannelIds,
        key_type: KeyType::U128,
        count,
        generation,
        wal_cut,
        state_counts,
        payload_crc: 0,
    };
    let recs_header: Header = Header {
        kind: FileKind::ChannelRecs,
        ..ids_header
    };
    let blobs_header: Header = Header {
        kind: FileKind::ChannelBlobs,
        ..ids_header
    };
    finish_paced(ids_writer, &ids_header, &ids_path)?;
    finish_paced(recs_writer, &recs_header, &recs_path)?;
    finish_paced(blobs_writer, &blobs_header, &blobs_path)?;
    fsync_dir(&part)?;
    Ok(counts)
}

/// Create `<path>.tmp` with a zeroed header reserved at the front.
fn paced_tmp(
    path: &Path,
    pacer: &Arc<Pacer>,
) -> io::Result<BufWriter<PacedFile>> {
    let file: File = File::create(tmp_path(path))?;
    let mut writer: BufWriter<PacedFile> =
        BufWriter::new(PacedFile::new(file, pacer.clone()));
    writer.write_all(&[0; HEADER_LEN])?;
    Ok(writer)
}

/// Write `header` over the reserved front of a `.tmp` file, fsync it
/// and rename it into place.
fn finish_paced(
    writer: BufWriter<PacedFile>,
    header: &Header,
    path: &Path,
) -> io::Result<()> {
    let mut file: File = writer
        .into_inner()
        .map_err(|err| err.into_error())?
        .into_file();
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header.encode())?;
    file.sync_all()?;
    fs::rename(tmp_path(path), path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blobs::BlobField;
    use crate::record::State;
    use backlog_core::pacing::WritePacing;

    fn pacer() -> Arc<Pacer> {
        Pacer::new(WritePacing::default())
    }

    fn due_record(i: u128) -> Record {
        let mut flags: Flags = Flags::default();
        flags.insert(Flags::HAS_NEXT_DUE);
        Record {
            state: State::Scheduled,
            tier: (i % 5) as u8,
            next_due: 1_000 + i as u32,
            flags,
            ..Record::default()
        }
    }

    fn note(i: u128) -> Blobs {
        let mut blobs: Blobs = Blobs::new();
        blobs
            .set(BlobField::Note, &format!("note {i}"))
            .expect("note fits");
        blobs
    }

    fn open_error(dir: &Path, p: u8, generation: u64) -> io::Error {
        match PartitionBase::open(dir, p, generation) {
            Ok(_) => panic!("corrupt generation accepted"),
            Err(err) => err,
        }
    }

    #[test]
    fn write_open_get() {
        let d = tempfile::tempdir().unwrap();
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = (0..10_000u128)
            .map(|i| {
                let blobs: Option<Blobs> = i.is_multiple_of(7).then(|| note(i));
                (ChannelId(i + 1), due_record(i), blobs)
            })
            .collect();
        let counts: Counts = write_generation(
            d.path(),
            3,
            1,
            42,
            items.iter().cloned(),
            &pacer(),
        )
        .unwrap();

        let base: PartitionBase = PartitionBase::open(d.path(), 3, 1).unwrap();
        assert_eq!(base.header_counts(), &counts);
        assert_eq!(base.wal_cut(), 42);
        assert_eq!(base.iter().count(), items.len());

        for (id, record, blobs) in &items {
            let (got, got_blobs): (Record, Option<Blobs>) =
                base.get(*id).expect("id is present");
            assert_eq!(got.state, record.state);
            assert_eq!(got.tier, record.tier);
            assert_eq!(got.next_due, record.next_due);
            assert_eq!(
                got.flags.contains(Flags::HAS_BLOBS),
                blobs.is_some(),
                "HAS_BLOBS for {id}"
            );
            match blobs {
                Some(expected) => {
                    assert_eq!(
                        got_blobs.expect("blob entry is present"),
                        *expected
                    );
                }
                None => assert!(got_blobs.is_none(), "blobs for {id}"),
            }
        }

        let iterated: Vec<(ChannelId, Record)> = base.iter().collect();
        assert_eq!(iterated.len(), items.len());
        for (index, (id, record)) in iterated.iter().enumerate() {
            assert_eq!(*id, items[index].0);
            assert_eq!(record.tier, items[index].1.tier);
        }
    }

    #[test]
    fn header_counts_match_records() {
        let d = tempfile::tempdir().unwrap();
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(10), due_record(0), None),
            (
                ChannelId(20),
                Record {
                    state: State::Scheduled,
                    tier: 1,
                    ..Record::default()
                },
                None,
            ),
            (
                ChannelId(30),
                Record {
                    state: State::NotFound,
                    ..Record::default()
                },
                None,
            ),
            (ChannelId(40), due_record(4), Some(note(40))),
            (
                ChannelId(50),
                Record {
                    state: State::LowSubs,
                    ..Record::default()
                },
                None,
            ),
        ];
        let written: Counts =
            write_generation(d.path(), 0, 2, 9, items.into_iter(), &pacer())
                .unwrap();
        let base: PartitionBase = PartitionBase::open(d.path(), 0, 2).unwrap();
        let mut recounted: Counts = Counts::default();
        for (_, record) in base.iter() {
            recounted.add(&record);
        }
        assert_eq!(base.header_counts(), &recounted);
        assert_eq!(&written, &recounted);
        assert_eq!(written.by_state[State::Scheduled as usize], 3);
        assert_eq!(written.by_state[State::NotFound as usize], 1);
        assert_eq!(written.by_state[State::LowSubs as usize], 1);
        assert_eq!(written.due_by_tier, vec![1, 0, 0, 0, 1]);
    }

    #[test]
    fn layout_version_mismatch_refused() {
        let d = tempfile::tempdir().unwrap();
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(1), due_record(1), None),
            (ChannelId(2), due_record(2), None),
        ];
        write_generation(d.path(), 3, 1, 0, items.into_iter(), &pacer())
            .unwrap();

        let path: PathBuf = d.path().join("p03").join("ids.00000001");
        let mut bytes: Vec<u8> = fs::read(&path).unwrap();
        let block_len: usize = u32::from_le_bytes(
            bytes[HEADER_LEN..HEADER_LEN + 4].try_into().unwrap(),
        ) as usize;
        let at: usize = HEADER_LEN + BLOCK_PREFIX;
        let newer: u16 = RECORD_LAYOUT_VERSION + 1;
        bytes[at..at + 2].copy_from_slice(&newer.to_le_bytes());
        let crc: u32 = crc32fast::hash(
            &bytes[HEADER_LEN + BLOCK_PREFIX..HEADER_LEN + block_len],
        );
        bytes[HEADER_LEN + 4..HEADER_LEN + BLOCK_PREFIX]
            .copy_from_slice(&crc.to_le_bytes());
        fs::write(&path, bytes).unwrap();

        let err: io::Error = open_error(d.path(), 3, 1);
        let message: String = err.to_string();
        assert!(message.contains(&format!("version {newer}")), "{message:?}");
        assert!(
            message.contains(&format!("expected {RECORD_LAYOUT_VERSION}")),
            "{message:?}"
        );
    }

    #[test]
    fn unsorted_items_rejected() {
        let d = tempfile::tempdir().unwrap();
        let unsorted: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(2), due_record(2), None),
            (ChannelId(1), due_record(1), None),
        ];
        let err: io::Error =
            write_generation(d.path(), 1, 1, 0, unsorted.into_iter(), &pacer())
                .expect_err("unsorted items accepted");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        let duplicate: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(1), due_record(1), None),
            (ChannelId(1), due_record(1), None),
        ];
        let err: io::Error = write_generation(
            d.path(),
            1,
            1,
            0,
            duplicate.into_iter(),
            &pacer(),
        )
        .expect_err("duplicate id accepted");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn empty_generation_roundtrip() {
        let d = tempfile::tempdir().unwrap();
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = Vec::new();
        let counts: Counts =
            write_generation(d.path(), 9, 4, 77, items.into_iter(), &pacer())
                .unwrap();
        assert_eq!(counts, Counts::default());

        for name in ["ids.00000004", "recs.00000004", "blobs.00000004"] {
            assert!(d.path().join("p09").join(name).exists(), "{name}");
        }
        let base: PartitionBase = PartitionBase::open(d.path(), 9, 4).unwrap();
        assert_eq!(base.header_counts(), &Counts::default());
        assert_eq!(base.wal_cut(), 77);
        assert_eq!(base.iter().count(), 0);
        assert!(base.get(ChannelId(1)).is_none());
    }

    #[test]
    fn gen_zero_is_empty() {
        let d = tempfile::tempdir().unwrap();
        let base: PartitionBase = PartitionBase::open(d.path(), 5, 0).unwrap();
        assert_eq!(base.header_counts(), &Counts::default());
        assert_eq!(base.wal_cut(), 0);
        assert_eq!(base.iter().count(), 0);
        assert!(base.get(ChannelId(7)).is_none());
    }

    /// A base of `n` records with IDs 2, 4, 6, ..., so every odd ID
    /// is absent, and a short note on every record.
    fn spaced_base(
        dir: &Path,
        n: u128,
    ) -> (PartitionBase, Vec<(ChannelId, Record, Option<Blobs>)>) {
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = (0..n)
            .map(|i| (ChannelId(2 * i + 2), due_record(i), Some(note(i))))
            .collect();
        write_generation(dir, 4, 1, 0, items.iter().cloned(), &pacer())
            .unwrap();
        (PartitionBase::open(dir, 4, 1).unwrap(), items)
    }

    /// Positions at the start, end and block edges of a 20,000-record
    /// base, and in between.
    const SAMPLE: [usize; 10] =
        [0, 1, 4_095, 4_096, 4_097, 8_191, 8_192, 12_345, 16_384, 19_999];

    #[test]
    fn lookups_read_a_logarithmic_number_of_ids() {
        let d = tempfile::tempdir().unwrap();
        let (base, items) = spaced_base(d.path(), 20_000);
        for position in SAMPLE {
            let (id, record, _) = &items[position];
            reset_lookup_probes();
            let (got, _) = base.get(*id).expect("id is present");
            assert_eq!(got.next_due, record.next_due, "{id}");
            let (ids_read, _) = lookup_probes();
            assert!(ids_read <= 16, "{ids_read} ids read for {id}");
            // The absent ID just above it.
            reset_lookup_probes();
            assert!(base.get(ChannelId(id.0 + 1)).is_none());
            let (ids_read, _) = lookup_probes();
            assert!(ids_read <= 16, "{ids_read} ids read for {}", id.0 + 1);
        }
        assert!(base.get(ChannelId(1)).is_none());
        assert!(base.get(ChannelId(u128::MAX)).is_none());
    }

    #[test]
    fn blob_lookups_step_over_a_short_run() {
        let d = tempfile::tempdir().unwrap();
        let (base, items) = spaced_base(d.path(), 20_000);
        for position in SAMPLE {
            let (id, _, blobs) = &items[position];
            reset_lookup_probes();
            let (_, got) = base.get(*id).expect("id is present");
            assert_eq!(got.as_ref(), blobs.as_ref(), "{id}");
            let (_, steps) = lookup_probes();
            assert!(steps <= 64, "{steps} blob entries stepped for {id}");
        }
    }

    #[test]
    fn get_missing_id_is_none() {
        let d = tempfile::tempdir().unwrap();
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(10), due_record(10), None),
            (ChannelId(20), due_record(20), None),
            (ChannelId(30), due_record(30), None),
        ];
        write_generation(d.path(), 2, 1, 0, items.into_iter(), &pacer())
            .unwrap();
        let base: PartitionBase = PartitionBase::open(d.path(), 2, 1).unwrap();
        assert!(base.get(ChannelId(10)).is_some());
        assert!(base.get(ChannelId(15)).is_none());
        assert!(base.get(ChannelId(5)).is_none());
        assert!(base.get(ChannelId(35)).is_none());
        assert!(base.get(ChannelId(u128::MAX)).is_none());
    }

    #[test]
    fn corrupt_channel_block_refused() {
        let d = tempfile::tempdir().unwrap();
        let items: Vec<(ChannelId, Record, Option<Blobs>)> = vec![
            (ChannelId(1), due_record(1), None),
            (ChannelId(2), due_record(2), None),
        ];
        write_generation(d.path(), 4, 1, 0, items.into_iter(), &pacer())
            .unwrap();

        let path: PathBuf = d.path().join("p04").join("ids.00000001");
        let mut bytes: Vec<u8> = fs::read(&path).unwrap();
        // The first counts byte, right after the block's fixed part.
        bytes[HEADER_LEN + BLOCK_PREFIX + BLOCK_FIXED] ^= 1;
        fs::write(&path, bytes).unwrap();

        let err: io::Error = open_error(d.path(), 4, 1);
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("checksum"),
            "{:?}",
            err.to_string()
        );
    }
}
