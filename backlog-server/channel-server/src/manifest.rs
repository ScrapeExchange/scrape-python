//! The store manifest: the atomically replaced `dir/MANIFEST` file.
//!
//! The manifest is the store's root of truth. It names, per partition,
//! the published generation and the last LSN merged into it
//! (`wal_cut`), the schedule cursor per tier, the durable leases, the
//! never-reused lease-token counter and the first LSN still needed by
//! the WAL. Everything a restart must know before replaying the WAL
//! lives here.
//!
//! ## Encoding
//!
//! The file is `[format byte][body][crc32]`. The format byte is
//! [`FORMAT_VERSION`]; the CRC32 (little endian) covers the body. The
//! body is little endian:
//!
//! ```text
//! [partition count u32 = 256]
//! [per partition: generation u64, wal_cut u64]        × 256
//! [tier count u32]
//! [per tier: hour u32, near_file len u16, near_file bytes]
//! [lease count u32]
//! [per lease: id u128, tier u8, deadline u32, token u64]
//! [next_lease_token u64]
//! [wal_start u64]
//! [sched_lsn u64]
//! [imported_at present u8, imported_at u32]
//! ```
//!
//! [`write`] replaces the file atomically (temp, fsync, rename, fsync
//! the directory). [`read`] returns `Ok(None)` when the file is absent
//! and an error when it is truncated or fails its checksum: a damaged
//! manifest must never be mistaken for a new store.

use std::fs;
use std::io;
use std::path::Path;

use backlog_core::fsutil::write_atomic;

use crate::id::{ChannelId, PARTITIONS};

/// Version byte of the [`write`] format. Version 1 had no `due`
/// cursor; [`Manifest::decode`] still reads it.
pub const FORMAT_VERSION: u8 = 2;

/// Upper bound on the number of tiers the manifest accepts.
const MAX_TIERS: usize = 256;
/// Upper bound on the number of leases the manifest accepts. The
/// durable lease table can hold one lease per channel, but a manifest
/// this large is a corrupt or hostile file, not a real one.
const MAX_LEASES: usize = 1 << 24;

/// One partition's published generation and its merge watermark.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PartitionRef {
    /// The generation whose `ids`/`recs`/`blobs` files are current;
    /// `0` is the empty partition.
    pub generation: u64,
    /// The last LSN merged into that generation. WAL `Put`/`Blob`
    /// entries at or below it are already in the base.
    pub wal_cut: u64,
}

/// One tier's schedule cursor: the hour whose file is loaded and the
/// near-segment file the heap was rebuilt from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TierCursor {
    /// Hour number of the farthest hour file loaded.
    pub hour: u32,
    /// The near-segment file name the tier's heap is rebuilt from.
    pub near_file: String,
}

/// The store's root of truth, as encoded in `dir/MANIFEST`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// Exactly [`PARTITIONS`] entries, indexed by partition number.
    pub partitions: Vec<PartitionRef>,
    /// The schedule cursor of each tier.
    pub tiers: Vec<TierCursor>,
    /// The cursor of the soft-unavailable due index.
    pub due: TierCursor,
    /// Durable leases as `(id, tier, deadline, token)`.
    pub leases: Vec<(ChannelId, u8, u32, u64)>,
    /// The next lease token to hand out; never reused.
    pub next_lease_token: u64,
    /// The first LSN the WAL must still hold.
    pub wal_start: u64,
    /// The last LSN covered by the persisted schedule (`tiers`) and
    /// `leases`: replay re-applies `Sched`/`LeaseGrant`/`LeaseEnd`
    /// entries only above it, so a restart never re-adds what the
    /// schedule files already hold.
    pub sched_lsn: u64,
    /// When the store was imported, if it ever was.
    pub imported_at: Option<u32>,
}

impl Manifest {
    /// A fresh store: every partition empty, no leases, no WAL tail.
    pub fn empty(tiers: usize) -> Manifest {
        Manifest {
            partitions: vec![PartitionRef::default(); PARTITIONS],
            tiers: (0..tiers).map(|_| TierCursor::default()).collect(),
            due: TierCursor::default(),
            leases: Vec::new(),
            next_lease_token: 0,
            wal_start: 1,
            sched_lsn: 0,
            imported_at: None,
        }
    }

    /// Encode the manifest as described in the module docs.
    pub fn encode(&self) -> Vec<u8> {
        let mut body: Vec<u8> = Vec::new();
        body.extend_from_slice(&(PARTITIONS as u32).to_le_bytes());
        for partition in &self.partitions {
            body.extend_from_slice(&partition.generation.to_le_bytes());
            body.extend_from_slice(&partition.wal_cut.to_le_bytes());
        }
        body.extend_from_slice(&(self.tiers.len() as u32).to_le_bytes());
        for tier in &self.tiers {
            body.extend_from_slice(&tier.hour.to_le_bytes());
            let name: &[u8] = tier.near_file.as_bytes();
            body.extend_from_slice(&(name.len() as u16).to_le_bytes());
            body.extend_from_slice(name);
        }
        body.extend_from_slice(&(self.leases.len() as u32).to_le_bytes());
        for &(id, tier, deadline, token) in &self.leases {
            body.extend_from_slice(&id.0.to_le_bytes());
            body.push(tier);
            body.extend_from_slice(&deadline.to_le_bytes());
            body.extend_from_slice(&token.to_le_bytes());
        }
        body.extend_from_slice(&self.next_lease_token.to_le_bytes());
        body.extend_from_slice(&self.wal_start.to_le_bytes());
        body.extend_from_slice(&self.sched_lsn.to_le_bytes());
        match self.imported_at {
            None => {
                body.push(0);
                body.extend_from_slice(&0u32.to_le_bytes());
            }
            Some(at) => {
                body.push(1);
                body.extend_from_slice(&at.to_le_bytes());
            }
        }
        body.extend_from_slice(&self.due.hour.to_le_bytes());
        let due_name: &[u8] = self.due.near_file.as_bytes();
        body.extend_from_slice(&(due_name.len() as u16).to_le_bytes());
        body.extend_from_slice(due_name);
        let mut out: Vec<u8> = Vec::with_capacity(body.len() + 5);
        out.push(FORMAT_VERSION);
        out.extend_from_slice(&body);
        let crc: u32 = crc32fast::hash(&body);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decode and validate a manifest. Rejects an unknown version, a
    /// bad checksum, a wrong partition count, truncation, an oversized
    /// tier or lease table and trailing bytes.
    pub fn decode(bytes: &[u8]) -> io::Result<Manifest> {
        let Some(&version) = bytes.first() else {
            return Err(corrupt("the manifest is empty"));
        };
        if version != FORMAT_VERSION && version != 1 {
            return Err(corrupt(format!(
                "manifest format version {version}, expected \
                 {FORMAT_VERSION}"
            )));
        }
        let Some(body_end) = bytes.len().checked_sub(4) else {
            return Err(corrupt("the manifest has no checksum"));
        };
        let body: &[u8] = &bytes[1..body_end];
        let stored: u32 = u32::from_le_bytes(
            bytes[body_end..]
                .try_into()
                .expect("four checksum bytes are present"),
        );
        if crc32fast::hash(body) != stored {
            return Err(corrupt("manifest checksum mismatch"));
        }
        let mut cursor: Cursor<'_> = Cursor::new(body);
        let partitions: usize = cursor.u32()? as usize;
        if partitions != PARTITIONS {
            return Err(corrupt(format!(
                "manifest names {partitions} partitions, expected \
                 {PARTITIONS}"
            )));
        }
        let mut refs: Vec<PartitionRef> = Vec::with_capacity(PARTITIONS);
        for _ in 0..PARTITIONS {
            refs.push(PartitionRef {
                generation: cursor.u64()?,
                wal_cut: cursor.u64()?,
            });
        }
        let tier_count: usize = cursor.u32()? as usize;
        if tier_count > MAX_TIERS {
            return Err(corrupt("manifest has too many tiers"));
        }
        let mut tiers: Vec<TierCursor> = Vec::with_capacity(tier_count);
        for _ in 0..tier_count {
            let hour: u32 = cursor.u32()?;
            let len: usize = usize::from(cursor.u16()?);
            let name: String = cursor.string(len)?;
            tiers.push(TierCursor {
                hour,
                near_file: name,
            });
        }
        let lease_count: usize = cursor.u32()? as usize;
        if lease_count > MAX_LEASES {
            return Err(corrupt("manifest has too many leases"));
        }
        let mut leases: Vec<(ChannelId, u8, u32, u64)> =
            Vec::with_capacity(lease_count);
        for _ in 0..lease_count {
            let id: ChannelId = ChannelId(cursor.u128()?);
            let tier: u8 = cursor.u8()?;
            let deadline: u32 = cursor.u32()?;
            let token: u64 = cursor.u64()?;
            leases.push((id, tier, deadline, token));
        }
        let next_lease_token: u64 = cursor.u64()?;
        let wal_start: u64 = cursor.u64()?;
        let sched_lsn: u64 = cursor.u64()?;
        let imported_at: Option<u32> = match cursor.u8()? {
            0 => {
                let _ = cursor.u32()?;
                None
            }
            1 => Some(cursor.u32()?),
            flag => {
                return Err(corrupt(format!(
                    "manifest imported_at flag {flag} is not 0 or 1"
                )));
            }
        };
        let due: TierCursor = if version >= 2 {
            let hour: u32 = cursor.u32()?;
            let len: usize = usize::from(cursor.u16()?);
            TierCursor {
                hour,
                near_file: cursor.string(len)?,
            }
        } else {
            TierCursor::default()
        };
        if !cursor.done() {
            return Err(corrupt("manifest has trailing bytes"));
        }
        Ok(Manifest {
            partitions: refs,
            tiers,
            due,
            leases,
            next_lease_token,
            wal_start,
            sched_lsn,
            imported_at,
        })
    }
}

/// Write `m` to `<dir>/MANIFEST` atomically and durably.
pub fn write(dir: &Path, m: &Manifest) -> io::Result<()> {
    if m.partitions.len() != PARTITIONS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "a manifest must name {PARTITIONS} partitions, not {}",
                m.partitions.len()
            ),
        ));
    }
    if m.tiers.len() > MAX_TIERS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a manifest cannot name more than 256 tiers",
        ));
    }
    fs::create_dir_all(dir)?;
    write_atomic(&dir.join("MANIFEST"), &m.encode())
}

/// Read `<dir>/MANIFEST`. `Ok(None)` means the file does not exist (a
/// new store); anything unreadable or inconsistent is an error.
pub fn read(dir: &Path) -> io::Result<Option<Manifest>> {
    let path = dir.join("MANIFEST");
    match fs::read(&path) {
        Ok(bytes) => Manifest::decode(&bytes).map(Some),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn corrupt(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

/// A bounds-checked reader over the manifest body.
struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Cursor<'a> {
        Cursor { bytes, pos: 0 }
    }

    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        let end: usize = self
            .pos
            .checked_add(n)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| corrupt("the manifest is truncated"))?;
        let slice: &'a [u8] = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> io::Result<u16> {
        let bytes: [u8; 2] =
            self.take(2)?.try_into().expect("take(2) returns two bytes");
        Ok(u16::from_le_bytes(bytes))
    }

    fn u32(&mut self) -> io::Result<u32> {
        let bytes: [u8; 4] = self
            .take(4)?
            .try_into()
            .expect("take(4) returns four bytes");
        Ok(u32::from_le_bytes(bytes))
    }

    fn u64(&mut self) -> io::Result<u64> {
        let bytes: [u8; 8] = self
            .take(8)?
            .try_into()
            .expect("take(8) returns eight bytes");
        Ok(u64::from_le_bytes(bytes))
    }

    fn u128(&mut self) -> io::Result<u128> {
        let bytes: [u8; 16] = self
            .take(16)?
            .try_into()
            .expect("take(16) returns sixteen bytes");
        Ok(u128::from_le_bytes(bytes))
    }

    fn string(&mut self, len: usize) -> io::Result<String> {
        let bytes: &[u8] = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| corrupt("the manifest has an invalid file name"))
    }

    fn done(&self) -> bool {
        self.pos == self.bytes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        Manifest {
            partitions: (0..PARTITIONS)
                .map(|p| PartitionRef {
                    generation: p as u64,
                    wal_cut: p as u64 * 2,
                })
                .collect(),
            due: TierCursor {
                hour: 7,
                near_file: "due/0/near.0000000007".to_string(),
            },
            tiers: vec![
                TierCursor {
                    hour: 45,
                    near_file: "sched/0/near.00000002".to_string(),
                },
                TierCursor::default(),
            ],
            leases: vec![
                (ChannelId(9), 1, 1_234, 77),
                (ChannelId(123_456), 0, 0, 78),
            ],
            next_lease_token: 79,
            wal_start: 42,
            sched_lsn: 41,
            imported_at: Some(1_700_000_000),
        }
    }

    #[test]
    fn manifest_roundtrip_with_leases() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        assert_eq!(read(d.path()).unwrap(), None);

        let manifest: Manifest = sample();
        write(d.path(), &manifest).unwrap();
        let read_back: Manifest = read(d.path()).unwrap().expect("present");
        assert_eq!(read_back, manifest);
        assert_eq!(read_back.partitions.len(), PARTITIONS);
        assert_eq!(read_back.leases, manifest.leases);
        assert_eq!(read_back.next_lease_token, 79);
        assert_eq!(read_back.imported_at, Some(1_700_000_000));

        // Encoding is deterministic.
        let again: Manifest = Manifest::decode(&manifest.encode()).unwrap();
        assert_eq!(again.encode(), manifest.encode());
    }

    #[test]
    fn manifest_without_import_roundtrips() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let manifest: Manifest = Manifest::empty(3);
        assert_eq!(manifest.tiers.len(), 3);
        write(d.path(), &manifest).unwrap();
        assert_eq!(read(d.path()).unwrap().unwrap(), manifest);
    }

    #[test]
    fn manifest_corrupt_is_error() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        write(d.path(), &sample()).unwrap();
        let path: std::path::PathBuf = d.path().join("MANIFEST");
        let mut bytes: Vec<u8> = fs::read(&path).unwrap();

        // A flipped body byte breaks the checksum.
        bytes[10] ^= 0x01;
        fs::write(&path, &bytes).unwrap();
        let err: io::Error =
            read(d.path()).expect_err("corrupt manifest accepted");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("checksum"), "{err}");

        // A truncated file is an error, not an empty store.
        fs::write(&path, &bytes[..bytes.len() / 2]).unwrap();
        assert!(read(d.path()).is_err());

        // An unknown format byte is an error.
        fs::write(&path, [9u8, 0, 0, 0, 0]).unwrap();
        assert!(read(d.path()).is_err());

        // An empty file is an error.
        fs::write(&path, b"").unwrap();
        assert!(read(d.path()).is_err());
    }
}
