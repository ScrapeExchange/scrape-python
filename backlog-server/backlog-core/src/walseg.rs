//! WAL segment framing: `wal/<first_lsn:020>.log` files, each after a
//! [`Header`] whose `wal_cut` field holds the segment's first LSN.
//!
//! The record payload is owned by the crate that uses the WAL; this
//! module only knows how a segment is named, created and validated.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::fileformat::{FileKind, Header};
use crate::fsutil::{fsync_dir, tmp_path};

pub fn segment_path(dir: &Path, first_lsn: u64) -> PathBuf {
    dir.join(format!("{first_lsn:020}.log"))
}

/// First LSNs of all segments, ascending.
pub fn segment_firsts(dir: &Path) -> io::Result<Vec<u64>> {
    let mut out: Vec<u64> = Vec::new();
    if !dir.exists() {
        return Ok(out);
    }
    for entry in fs::read_dir(dir)? {
        let name: String = entry?.file_name().to_string_lossy().into_owned();
        if let Some(n) = name.strip_suffix(".log")
            && let Ok(v) = n.parse::<u64>()
        {
            out.push(v);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// The header a segment whose first LSN is *first* carries.
pub fn segment_header(first: u64) -> Header {
    Header {
        wal_cut: first,
        ..Header::new(FileKind::Wal)
    }
}

/// Decode *bytes* and check that it is the header of segment *first*.
/// The error text includes the segment number, as the old WAL reader's
/// error did.
pub fn check_segment_header(
    bytes: &[u8],
    first: u64,
) -> Result<Header, String> {
    let header: Header =
        Header::decode(bytes).map_err(|e| format!("segment {first}: {e}"))?;
    if header.kind != FileKind::Wal || header.wal_cut != first {
        return Err(format!("segment {first}: header"));
    }
    Ok(header)
}

/// Delete the segments in *dir* whose records all lie below *lsn*; the
/// newest segment is never deleted.
///
/// Only touches sealed segments, so it may run on another thread while
/// the owner keeps appending to (and rotating) the current one.
pub fn truncate_dir_before(dir: &Path, lsn: u64) -> io::Result<()> {
    let firsts: Vec<u64> = segment_firsts(dir)?;
    for (i, first) in firsts.iter().enumerate() {
        let Some(next) = firsts.get(i + 1) else { break };
        if *next <= lsn {
            fs::remove_file(segment_path(dir, *first))?;
        }
    }
    fsync_dir(dir)
}

/// Create segment *first* atomically (temp file, header, fsync,
/// rename), replacing any partial file a failed attempt left, and
/// return it opened for appending.
pub fn create_segment(dir: &Path, first: u64) -> io::Result<File> {
    let path: PathBuf = segment_path(dir, first);
    let tmp: PathBuf = tmp_path(&path);
    {
        let mut f: File = File::create(&tmp)?;
        let h: Header = segment_header(first);
        f.write_all(&h.encode())?;
        f.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    fsync_dir(dir)?;
    let mut f: File = OpenOptions::new().write(true).open(&path)?;
    f.seek(SeekFrom::End(0))?;
    Ok(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fileformat::HEADER_LEN;

    #[test]
    fn segment_paths_are_zero_padded() {
        let p: PathBuf = segment_path(Path::new("/x"), 42);
        assert_eq!(p, PathBuf::from("/x/00000000000000000042.log"));
    }

    #[test]
    fn create_and_scan_segments() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        assert!(segment_firsts(d.path()).unwrap().is_empty());
        create_segment(d.path(), 0).unwrap();
        create_segment(d.path(), 4).unwrap();
        assert_eq!(segment_firsts(d.path()).unwrap(), vec![0, 4]);
        let bytes: Vec<u8> = fs::read(segment_path(d.path(), 0)).unwrap();
        assert_eq!(bytes.len(), HEADER_LEN);
        let h: Header = check_segment_header(&bytes, 0).unwrap();
        assert_eq!(h.kind, FileKind::Wal);
        assert!(check_segment_header(&bytes, 4).is_err());
        truncate_dir_before(d.path(), 0).unwrap();
        assert_eq!(segment_firsts(d.path()).unwrap(), vec![0, 4]);
        truncate_dir_before(d.path(), 4).unwrap();
        assert_eq!(segment_firsts(d.path()).unwrap(), vec![4]);
    }
}
