//! Hard-link snapshots of the channel store.
//!
//! [`handle`] answers `CHANNEL.SNAPSHOT`: the owner first `sync_pending`s
//! a deferred group commit, then checkpoints (which rewrites `MANIFEST`
//! and truncates the WAL tail), then [`link`]s the files that checkpoint
//! refers to into `<data>/snapshots/<utc_stamp>`. The reply is the
//! absolute path of the new directory; starting a server with that
//! directory as `--data-dir` restores the store.
//!
//! ## Two halves: link, then seal
//!
//! Making a snapshot is split so the owner task can stay responsive.
//! [`link_staged`] runs on the owner right after a checkpoint published:
//! it hard-links the checkpoint's files into
//! `<data>/snapshots.staging/<stamp>-<unique>` and fsyncs nothing.
//! [`seal`] runs off the owner: it fsyncs every directory the link pass
//! created, renames the staging directory under `snapshots/` (resolving
//! a same-second collision with `-<n>` and never over an existing
//! directory) and fsyncs both parents. [`link`] is the two halves back
//! to back, which is what the synchronous [`handle`] path uses.
//!
//! `snapshots.staging/` is never counted by [`count`] and is never a
//! restore source: only a sealed directory under `snapshots/` is. It is
//! removed on cold start only, by [`remove_staging`] from `server::start`;
//! `Store::open` must not remove it, because `Owner::reopen` also runs
//! that after an import.
//!
//! ## Why hard links are enough
//!
//! A snapshot hard-links the checkpoint's `MANIFEST`, every partition's
//! current generation files, every file under `sched/<tier>/` and every
//! WAL segment under `wal/`.
//!
//! - Generation files are immutable once renamed into place and are
//!   later unlinked by a merge publish; unlinking the original leaves
//!   the snapshot's link untouched.
//! - The near segment is replaced by an atomic rename, never rewritten
//!   in place, so a link pins exactly the version the checkpoint wrote.
//! - Hour files and WAL segments are append-only and later unlinked.
//!   Appends made after the snapshot become a hard link seen by both
//!   paths, but those are entries committed after the snapshot: WAL
//!   replay applies them for a partition whose `wal_cut` predates them,
//!   and the schedule's `live` predicate validates every entry against
//!   the record it replayed. The restored store is therefore the
//!   snapshot at a consistent later-or-equal state, never a torn one.
//!
//! Because a snapshot's links survive every unlink the store performs,
//! [`Store::publish`](crate::store::Store::publish) unlinks the old
//! generation unconditionally; no in-RAM pin set is needed.
//!
//! ## Merges while a snapshot exists
//!
//! [`BackupMergeBudget`] bounds how many distinct partitions the merge
//! scheduler may rewrite while at least one snapshot directory exists:
//! `ceil(backup_merge_fraction * 256)`. The count is RAM-only, grows
//! from the moment the oldest snapshot appeared and resets when the
//! directory is empty again and no snapshot is in flight (a restart
//! resets it too). This keeps the pinned-by-backup disk to roughly that
//! fraction of the store.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use backlog_core::fsutil::fsync_dir;
use backlog_core::resp::Value;
use backlog_core::snapshot::utc_stamp;
use tracing::warn;

use crate::commands::{bulk, error_reply};
use crate::manifest::{self, Manifest};
use crate::owner::Owner;
use crate::store::GENERATION_FILES;

/// The snapshot parent directory under a data directory.
pub const SNAPSHOTS_DIR: &str = "snapshots";

/// The staging parent directory under a data directory: where a
/// snapshot's links are collected before the seal publishes them. It
/// is never counted, never a restore source, and is removed on cold
/// start only.
pub const STAGING_DIR: &str = "snapshots.staging";

/// How many snapshot directories exist under *data_dir*.
pub fn count(data_dir: &Path) -> u64 {
    let dir: PathBuf = data_dir.join(SNAPSHOTS_DIR);
    let Ok(entries) = fs::read_dir(&dir) else {
        return 0;
    };
    let mut count: u64 = 0;
    for entry in entries.flatten() {
        if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
            count += 1;
        }
    }
    count
}

/// The cheap checks `CHANNEL.SNAPSHOT` makes before it is admitted: no
/// import is running and the disk reserve is met. [`crate::commands::Owner`]
/// calls this at admission so a refused request never claims the
/// snapshot slot; [`handle`] calls it too, for callers that skip
/// dispatch.
pub(crate) fn admit(owner: &Owner) -> Result<(), Value> {
    if owner.import_in_progress() {
        return Err(error_reply("import in progress"));
    }
    let free: u64 = owner.free_space_bytes(owner.store.dir());
    if free < owner.disk_reserve_bytes() {
        return Err(error_reply("disk reserve"));
    }
    Ok(())
}

/// Answer `CHANNEL.SNAPSHOT` on the owner task.
pub(crate) fn handle(owner: &mut Owner) -> Value {
    if let Err(err) = admit(owner) {
        return err;
    }
    // A failed group-commit fsync is fatal here exactly as in the
    // owner loop: RAM must never run ahead of disk.
    if let Err(err) = owner.store.sync_pending() {
        crate::app::fatal_sync(&err);
    }
    if let Err(err) = owner.checkpoint() {
        return error_reply(err);
    }
    match link(owner.store.dir()) {
        Ok(path) => {
            let absolute: PathBuf = fs::canonicalize(&path).unwrap_or(path);
            bulk(&absolute.to_string_lossy())
        }
        Err(err) => error_reply(format!("snapshot failed: {err}")),
    }
}

/// A snapshot's links collected under [`STAGING_DIR`], not yet
/// fsynced or renamed under [`SNAPSHOTS_DIR`].
#[derive(Debug)]
pub struct Staged {
    /// The staging directory holding every hard link.
    pub staging: PathBuf,
    /// The stamp the sealed directory is named for.
    pub stamp: String,
    /// Every directory the link pass created, deepest first, for the
    /// seal to fsync.
    dirs: Vec<PathBuf>,
}

/// Link the store's checkpointed files into a fresh directory under
/// `<data_dir>/snapshots/` and return its path.
pub fn link(data_dir: &Path) -> io::Result<PathBuf> {
    let secs: u64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let staged: Staged = link_staged(data_dir, secs, 0)?;
    seal(data_dir, staged)
}

/// Link the store's checkpointed files into
/// `<data_dir>/snapshots.staging/<stamp>-<unique>` without fsyncing.
/// The owner calls this right after a checkpoint published; [`seal`]
/// turns the result into a snapshot directory on the blocking pool.
///
/// On any error the staging directory is removed before the error is
/// returned.
pub fn link_staged(
    data_dir: &Path,
    now_secs: u64,
    unique: u64,
) -> io::Result<Staged> {
    let manifest: Manifest = manifest::read(data_dir)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "the store has no MANIFEST to snapshot",
        )
    })?;
    let root: PathBuf = data_dir.join(STAGING_DIR);
    fs::create_dir_all(&root)?;
    let stamp: String = utc_stamp(now_secs);
    let staging: PathBuf = root.join(format!("{stamp}-{unique}"));
    fs::create_dir_all(&staging)?;
    let mut dirs: Vec<PathBuf> = vec![staging.clone()];
    if let Err(err) = link_into(data_dir, &manifest, &staging, &mut dirs) {
        let _ = fs::remove_dir_all(&staging);
        return Err(err);
    }
    dirs.reverse();
    Ok(Staged {
        staging,
        stamp,
        dirs,
    })
}

/// fsync a staged snapshot's directories, rename it under
/// `<data_dir>/snapshots/` and return the canonical path.
///
/// A failure before the rename removes the staging directory; a
/// failure after it removes the published directory, so no directory
/// is left behind that no one will receive.
pub fn seal(data_dir: &Path, staged: Staged) -> io::Result<PathBuf> {
    seal_inner(data_dir, staged, false)
}

/// [`seal`] with a failure injected after the rename, so a test can
/// prove the published directory is removed.
#[cfg(test)]
fn seal_with(
    data_dir: &Path,
    staged: Staged,
    fail_after_rename: bool,
) -> io::Result<PathBuf> {
    seal_inner(data_dir, staged, fail_after_rename)
}

fn seal_inner(
    data_dir: &Path,
    staged: Staged,
    fail_after_rename: bool,
) -> io::Result<PathBuf> {
    let root: PathBuf = data_dir.join(SNAPSHOTS_DIR);
    if let Err(err) = fsync_all(&staged.dirs) {
        let _ = fs::remove_dir_all(&staged.staging);
        return Err(err);
    }
    if let Err(err) = fs::create_dir_all(&root) {
        let _ = fs::remove_dir_all(&staged.staging);
        return Err(err);
    }
    let dest: PathBuf = unique_name(&root, &staged.stamp);
    if let Err(err) = fs::rename(&staged.staging, &dest) {
        let _ = fs::remove_dir_all(&staged.staging);
        return Err(err);
    }
    if let Err(err) = finish_seal(data_dir, &root, fail_after_rename) {
        let _ = fs::remove_dir_all(&dest);
        return Err(err);
    }
    match fs::canonicalize(&dest) {
        Ok(path) => Ok(path),
        Err(err) => {
            let _ = fs::remove_dir_all(&dest);
            Err(err)
        }
    }
}

/// fsync the sealed snapshot's parents; the injected failure stands
/// in for an error after the rename.
fn finish_seal(
    data_dir: &Path,
    root: &Path,
    fail_after_rename: bool,
) -> io::Result<()> {
    if fail_after_rename {
        return Err(io::Error::other("injected seal failure"));
    }
    fsync_dir(root)?;
    fsync_dir(&data_dir.join(STAGING_DIR))
}

/// Remove `snapshots.staging/` if present. Called on cold start only,
/// never from `Store::open`, which `Owner::reopen` also runs.
pub fn remove_staging(data_dir: &Path) -> io::Result<()> {
    let dir: PathBuf = data_dir.join(STAGING_DIR);
    match fs::remove_dir_all(&dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Parse a snapshot directory name back to unix seconds: a
/// `utc_stamp`, optionally followed by `-<decimal>` from a same-second
/// collision. The inverse of [`utc_stamp`].
pub fn parse_stamp(name: &str) -> Option<u64> {
    let stamp: &str = strip_collision(name)?;
    let bytes: &[u8] = stamp.as_bytes();
    if bytes.len() != 16 || bytes[8] != b'T' || bytes[15] != b'Z' {
        return None;
    }
    let year: i64 = i64::from(digits(&bytes[0..4])?);
    let month: i64 = i64::from(digits(&bytes[4..6])?);
    let day: i64 = i64::from(digits(&bytes[6..8])?);
    let hour: u64 = u64::from(digits(&bytes[9..11])?);
    let minute: u64 = u64::from(digits(&bytes[11..13])?);
    let second: u64 = u64::from(digits(&bytes[13..15])?);
    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || hour >= 24
        || minute >= 60
        || second >= 60
    {
        return None;
    }
    let days: i64 = days_from_civil(year, month, day);
    let days: u64 = u64::try_from(days).ok()?;
    let secs: u64 = days * 86_400 + hour * 3_600 + minute * 60 + second;
    // Rejects dates a range check alone lets through, such as 31
    // February, so this stays the exact inverse of `utc_stamp`.
    if utc_stamp(secs) != stamp {
        return None;
    }
    Some(secs)
}

/// Strip the `-<n>` collision suffix from a snapshot name.
fn strip_collision(name: &str) -> Option<&str> {
    match name.split_once('-') {
        Some((stamp, suffix)) => {
            if suffix.is_empty()
                || !suffix.bytes().all(|byte| byte.is_ascii_digit())
            {
                return None;
            }
            Some(stamp)
        }
        None => Some(name),
    }
}

/// A run of ASCII decimal digits as a number.
fn digits(bytes: &[u8]) -> Option<u32> {
    if bytes.is_empty() {
        return None;
    }
    let mut value: u32 = 0;
    for byte in bytes {
        if !byte.is_ascii_digit() {
            return None;
        }
        let digit: u32 = u32::from(byte - b'0');
        value = value.checked_mul(10)?.checked_add(digit)?;
    }
    Some(value)
}

/// Days since 1970-01-01 for a civil date, after Howard Hinnant's
/// `days_from_civil`.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year: i64 = if month <= 2 { year - 1 } else { year };
    let era: i64 = if year >= 0 { year } else { year - 399 } / 400;
    let yoe: i64 = year - era * 400;
    let mp: i64 = if month > 2 { month - 3 } else { month + 9 };
    let doy: i64 = (153 * mp + 2) / 5 + day - 1;
    let doe: i64 = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// A snapshot directory's age in seconds: from its name when that
/// parses, else from its mtime. `None` when the age would be negative
/// (a clock that stepped back is left alone until it catches up).
pub fn snapshot_age(path: &Path, now_secs: u64) -> Option<u64> {
    let stamp: u64 = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(parse_stamp)
        .or_else(|| mtime_secs(path))?;
    now_secs.checked_sub(stamp)
}

/// A path's modification time in unix seconds.
fn mtime_secs(path: &Path) -> Option<u64> {
    let modified: SystemTime = fs::metadata(path).ok()?.modified().ok()?;
    Some(modified.duration_since(UNIX_EPOCH).ok()?.as_secs())
}

/// The age of the oldest directory under `<data_dir>/snapshots/`, or 0
/// when there is none.
pub fn oldest_age(data_dir: &Path, now_secs: u64) -> u64 {
    let mut oldest: u64 = 0;
    let Ok(entries) = fs::read_dir(data_dir.join(SNAPSHOTS_DIR)) else {
        return 0;
    };
    for entry in entries.flatten() {
        let is_dir: bool = entry
            .file_type()
            .map(|kind| kind.is_dir())
            .unwrap_or(false);
        if !is_dir {
            continue;
        }
        if let Some(age) = snapshot_age(&entry.path(), now_secs) {
            oldest = oldest.max(age);
        }
    }
    oldest
}

/// Remove every directory under `<data_dir>/snapshots/` whose age is at
/// least *max_age*, returning `(path, age)` for each removal. Never
/// looks at `snapshots.staging/`.
pub fn reclaim(
    data_dir: &Path,
    now_secs: u64,
    max_age: Duration,
) -> Vec<(PathBuf, u64)> {
    let mut removed: Vec<(PathBuf, u64)> = Vec::new();
    let Ok(entries) = fs::read_dir(data_dir.join(SNAPSHOTS_DIR)) else {
        return removed;
    };
    for entry in entries.flatten() {
        let is_dir: bool = entry
            .file_type()
            .map(|kind| kind.is_dir())
            .unwrap_or(false);
        if !is_dir {
            continue;
        }
        let path: PathBuf = entry.path();
        let Some(age) = snapshot_age(&path, now_secs) else {
            continue;
        };
        if age < max_age.as_secs() {
            continue;
        }
        match fs::remove_dir_all(&path) {
            Ok(()) => {
                warn!(
                    path = %path.display(),
                    age,
                    "reclaimed a stale channel snapshot"
                );
                removed.push((path, age));
            }
            Err(err) => {
                warn!(
                    path = %path.display(),
                    age,
                    error = %err,
                    "failed to reclaim a stale channel snapshot"
                );
            }
        }
    }
    removed
}

/// `root/<stamp>`, or `root/<stamp>-<n>` for the first `n` whose name
/// does not exist: a seal never renames over an existing directory.
fn unique_name(root: &Path, stamp: &str) -> PathBuf {
    let mut dest: PathBuf = root.join(stamp);
    let mut n: u32 = 1;
    while dest.exists() {
        dest = root.join(format!("{stamp}-{n}"));
        n += 1;
    }
    dest
}

fn fsync_all(dirs: &[PathBuf]) -> io::Result<()> {
    for dir in dirs {
        fsync_dir(dir)?;
    }
    Ok(())
}

/// Hard-link *manifest*'s file set from *data_dir* into *dest*,
/// recording every directory it creates in *dirs*.
fn link_into(
    data_dir: &Path,
    manifest: &Manifest,
    dest: &Path,
    dirs: &mut Vec<PathBuf>,
) -> io::Result<()> {
    fs::hard_link(data_dir.join("MANIFEST"), dest.join("MANIFEST"))?;
    for (partition, reference) in manifest.partitions.iter().enumerate() {
        if reference.generation == 0 {
            continue;
        }
        let name: String = format!("p{partition:02x}");
        let src: PathBuf = data_dir.join(&name);
        let dst: PathBuf = dest.join(&name);
        fs::create_dir(&dst)?;
        dirs.push(dst.clone());
        for stem in GENERATION_FILES {
            let file: String = format!("{stem}.{:08}", reference.generation);
            fs::hard_link(src.join(&file), dst.join(&file))?;
        }
    }
    link_schedule_into(data_dir, dest, "sched", dirs)?;
    link_schedule_into(data_dir, dest, "due", dirs)?;
    link_files_into(&data_dir.join("wal"), &dest.join("wal"), "log", dirs)
}

/// Link all near and hour segments under `<dir_name>/<tier>/`, the
/// schedule's `sched/` and the due index's `due/`, without fsyncing.
/// Unlike the video lanes there is no single extension: near segments
/// are named `near.<hour>`.
fn link_schedule_into(
    data_dir: &Path,
    dest: &Path,
    dir_name: &str,
    dirs: &mut Vec<PathBuf>,
) -> io::Result<()> {
    let src: PathBuf = data_dir.join(dir_name);
    if !src.exists() {
        return Ok(());
    }
    let dst: PathBuf = dest.join(dir_name);
    fs::create_dir_all(&dst)?;
    dirs.push(dst.clone());
    for tier in fs::read_dir(&src)?.flatten() {
        if !tier.file_type()?.is_dir() {
            continue;
        }
        let tier_dst: PathBuf = dst.join(tier.file_name());
        fs::create_dir_all(&tier_dst)?;
        dirs.push(tier_dst.clone());
        for file in fs::read_dir(tier.path())?.flatten() {
            if file.file_type()?.is_file() {
                fs::hard_link(file.path(), tier_dst.join(file.file_name()))?;
            }
        }
    }
    Ok(())
}

/// Link every *ext* file of *src* into *dst* (created if needed)
/// without fsyncing. A missing *src* is an empty directory.
fn link_files_into(
    src: &Path,
    dst: &Path,
    ext: &str,
    dirs: &mut Vec<PathBuf>,
) -> io::Result<()> {
    fs::create_dir_all(dst)?;
    dirs.push(dst.to_path_buf());
    if src.exists() {
        for entry in fs::read_dir(src)?.flatten() {
            let path: PathBuf = entry.path();
            if path.extension().is_some_and(|x| x == ext) {
                fs::hard_link(&path, dst.join(entry.file_name()))?;
            }
        }
    }
    Ok(())
}

/// The RAM-only cap on merges that rewrite partitions while a snapshot
/// pins the current generations.
#[derive(Debug, Clone)]
pub struct BackupMergeBudget {
    fraction: f64,
    partitions: BTreeSet<u8>,
}

impl BackupMergeBudget {
    /// A budget for *fraction* of the 256 partitions.
    pub fn new(fraction: f64) -> BackupMergeBudget {
        BackupMergeBudget {
            fraction,
            partitions: BTreeSet::new(),
        }
    }

    /// The number of distinct partitions allowed while a snapshot
    /// exists: `ceil(fraction * 256)`, at least zero.
    pub fn limit(&self) -> usize {
        let scaled: f64 = (self.fraction.max(0.0) * 256.0).ceil();
        usize::try_from(scaled as u64).unwrap_or(usize::MAX)
    }

    /// Whether partition *p* may be merged now. With no snapshot and
    /// none in flight the budget resets; otherwise it admits at most
    /// [`Self::limit`] distinct partitions, counting an in-flight
    /// snapshot as if it were already a directory.
    pub fn allow(&mut self, data_dir: &Path, p: u8, in_flight: bool) -> bool {
        if count(data_dir) == 0 && !in_flight {
            self.partitions.clear();
            return true;
        }
        if self.partitions.contains(&p) {
            return true;
        }
        if self.partitions.len() < self.limit() {
            self.partitions.insert(p);
            return true;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use crate::backpressure::Caps;
    use crate::commands::Request;
    use crate::owner::{Owner, OwnerConfig};
    use crate::record::State;
    use crate::store::StoreConfig;
    use backlog_core::resp::Value;

    const NOW: u32 = 1_700_000_000;

    fn store_config(tiers: u8) -> StoreConfig {
        StoreConfig {
            tiers: usize::from(tiers),
            ..StoreConfig::default()
        }
    }

    fn open(dir: &Path) -> Owner {
        let mut owner: Owner = Owner::open(
            dir,
            &store_config(2),
            OwnerConfig {
                tiers: 2,
                lease_seconds: 60,
                caps: Caps::default(),
            },
            NOW,
        )
        .unwrap();
        owner.set_snapshot_limits(Arc::new(|_: &Path| u64::MAX), 0);
        owner
    }

    fn enqueue(owner: &mut Owner, id: u128, tier: u8) {
        let request: Request = Request::Enqueue {
            id: crate::id::ChannelId(id),
            mode: crate::commands::EnqueueMode::Scheduled,
            source: crate::commands::SourceSpec::Label("test".to_string()),
            priority: false,
            tier,
        };
        let reply: Value = owner.handle(request, NOW);
        assert_eq!(reply, Value::Int(1), "{reply:?}");
    }

    fn snapshot(owner: &mut Owner) -> PathBuf {
        match owner.handle(Request::Snapshot, NOW) {
            Value::Bulk(Some(path)) => {
                PathBuf::from(String::from_utf8(path).unwrap())
            }
            other => panic!("snapshot reply: {other:?}"),
        }
    }

    fn merge_all(owner: &mut Owner) {
        let pacer: Arc<backlog_core::pacing::Pacer> =
            backlog_core::pacing::Pacer::new(
                backlog_core::pacing::WritePacing::default(),
            );
        for p in owner.store.dirty_partitions() {
            let job: crate::store::MergeJob = owner.store.freeze(p).unwrap();
            let done: crate::store::MergeDone =
                crate::merge::run(job, &pacer).unwrap();
            owner.store.publish(done).unwrap();
        }
    }

    fn recount(owner: &Owner) -> crate::counts::Counts {
        let view = owner.store.scan_view();
        let mut counts = crate::counts::Counts::default();
        for partition in 0..view.partitions() {
            view.for_each_in_partition(partition, None, |_, rec, _| {
                counts.add(rec);
                true
            });
        }
        counts
    }

    #[test]
    fn snapshot_restore_then_pop() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        for id in 1u128..=20 {
            enqueue(&mut owner, id, (id % 2) as u8);
        }
        let popped: Value = owner.handle(
            Request::Pop {
                n: 1,
                tiers: vec![0, 1],
            },
            NOW,
        );
        let Value::Array(Some(batch)) = popped else {
            panic!("pop reply: {popped:?}");
        };
        let Value::Array(Some(items)) = &batch[1] else {
            panic!("pop batch: {batch:?}");
        };
        assert_eq!(items.len(), 1);
        let leased: Vec<_> = owner.leases.snapshot();
        let snap: PathBuf = snapshot(&mut owner);

        // Keep writing, merge and checkpoint after the snapshot.
        for id in 100u128..=120 {
            enqueue(&mut owner, id, (id % 2) as u8);
        }
        for p in owner.store.dirty_partitions() {
            let job = owner.store.freeze(p).unwrap();
            let pacer = backlog_core::pacing::Pacer::new(
                backlog_core::pacing::WritePacing::default(),
            );
            let done = crate::merge::run(job, &pacer).unwrap();
            owner.store.publish(done).unwrap();
        }
        owner.checkpoint().unwrap();

        let mut restored: Owner = open(&snap);
        // Later writes are absent or, when they reached a linked WAL
        // segment, present and consistent. Either way the counts are
        // the records the store actually holds.
        assert_eq!(*restored.store.counts(), recount(&restored));
        for raw in 1u128..=20 {
            assert!(
                restored.store.get(crate::id::ChannelId(raw)).is_some(),
                "{raw} was lost from the snapshot"
            );
        }
        for (id, tier, deadline, token) in &leased {
            assert_eq!(restored.leases.holder(*id), Some(*token));
            assert_eq!(restored.leases.tier(*id), Some(*tier));
            assert!(restored.leases.is_leased(*id));
            assert!(*deadline > 0);
        }
        let after: Value = restored.handle(
            Request::Pop {
                n: 2,
                tiers: vec![0, 1],
            },
            NOW,
        );
        let Value::Array(Some(batch)) = after else {
            panic!("restored pop: {after:?}");
        };
        let Value::Array(Some(items)) = &batch[1] else {
            panic!("restored batch: {batch:?}");
        };
        assert_eq!(items.len(), 2);
    }

    #[test]
    fn snapshot_refused_below_reserve() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let free: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
        let mut owner: Owner = open(d.path());
        let hook = Arc::clone(&free);
        owner.set_snapshot_limits(
            Arc::new(move |_: &Path| hook.load(Ordering::Relaxed)),
            1_000,
        );
        let reply: Value = owner.handle(Request::Snapshot, NOW);
        assert!(
            matches!(&reply, Value::Error(text)
                if text.contains("disk reserve")),
            "{reply:?}"
        );
        free.store(10_000, Ordering::Relaxed);
        let _: PathBuf = snapshot(&mut owner);
    }

    #[test]
    fn snapshot_survives_merge_unlink() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        for id in 1u128..=20 {
            enqueue(&mut owner, id, 0);
        }
        let pacer = backlog_core::pacing::Pacer::new(
            backlog_core::pacing::WritePacing::default(),
        );
        for p in owner.store.dirty_partitions() {
            let job = owner.store.freeze(p).unwrap();
            let done = crate::merge::run(job, &pacer).unwrap();
            owner.store.publish(done).unwrap();
        }
        let snap: PathBuf = snapshot(&mut owner);
        // A later merge publishes generation 2 and unlinks generation 1.
        for id in 30u128..=40 {
            enqueue(&mut owner, id, 0);
        }
        for p in owner.store.dirty_partitions() {
            let job = owner.store.freeze(p).unwrap();
            let done = crate::merge::run(job, &pacer).unwrap();
            owner.store.publish(done).unwrap();
        }
        let restored: Owner = open(&snap);
        for id in 1u128..=20 {
            assert!(
                restored.store.get(crate::id::ChannelId(id)).is_some(),
                "{id} was lost from the snapshot"
            );
        }
        assert_eq!(
            restored.store.counts().by_state[State::Scheduled as usize],
            recount(&restored).by_state[State::Scheduled as usize]
        );
        assert!(
            restored.store.counts().by_state[State::Scheduled as usize] >= 20,
            "the snapshot lost records"
        );
    }

    #[test]
    fn backup_limits_merges() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        // A fraction that ceil()s to exactly one partition.
        let mut budget: BackupMergeBudget = BackupMergeBudget::new(0.001);
        assert_eq!(budget.limit(), 1);
        assert!(budget.allow(d.path(), 3, false));
        assert!(
            budget.allow(d.path(), 3, false),
            "an already counted partition"
        );
        // With a snapshot present, a second distinct partition is
        // skipped.
        fs::create_dir_all(d.path().join(SNAPSHOTS_DIR).join("s1")).unwrap();
        assert!(budget.allow(d.path(), 3, false));
        assert!(!budget.allow(d.path(), 9, false));
        // Removing the snapshot resets the budget.
        fs::remove_dir_all(d.path().join(SNAPSHOTS_DIR)).unwrap();
        assert!(budget.allow(d.path(), 9, false));
        // A fraction of zero allows no merge while a snapshot exists.
        let mut none: BackupMergeBudget = BackupMergeBudget::new(0.0);
        fs::create_dir_all(d.path().join(SNAPSHOTS_DIR).join("s2")).unwrap();
        assert!(!none.allow(d.path(), 1, false));
        assert_eq!(count(d.path()), 1);
    }

    fn checkpointed(dir: &Path) -> Owner {
        let mut owner: Owner = open(dir);
        enqueue(&mut owner, 1, 0);
        owner.checkpoint().unwrap();
        owner
    }

    #[test]
    fn staged_link_is_not_counted() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let _owner: Owner = checkpointed(d.path());
        let staged: Staged = link_staged(d.path(), u64::from(NOW), 0).unwrap();
        assert_eq!(count(d.path()), 0);
        assert!(staged.staging.exists());
        assert_eq!(
            fs::read_dir(d.path().join(STAGING_DIR)).unwrap().count(),
            1
        );
        remove_staging(d.path()).unwrap();
        assert!(!d.path().join(STAGING_DIR).exists());
    }

    #[test]
    fn seal_publishes_and_empties_staging() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let _owner: Owner = checkpointed(d.path());
        let staged: Staged = link_staged(d.path(), u64::from(NOW), 0).unwrap();
        let published: PathBuf = seal(d.path(), staged).unwrap();
        assert_eq!(count(d.path()), 1);
        let root: PathBuf =
            fs::canonicalize(d.path().join(SNAPSHOTS_DIR)).unwrap();
        assert!(published.starts_with(&root), "{published:?}");
        let stamp: String = utc_stamp(u64::from(NOW));
        assert_eq!(published, root.join(&stamp));
        let staging: PathBuf = d.path().join(STAGING_DIR);
        assert_eq!(fs::read_dir(&staging).unwrap().count(), 0);
    }

    #[test]
    fn seal_failure_after_rename_removes_published() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let _owner: Owner = checkpointed(d.path());
        let staged: Staged = link_staged(d.path(), u64::from(NOW), 0).unwrap();
        assert!(seal_with(d.path(), staged, true).is_err());
        assert_eq!(count(d.path()), 0);
        let staging: PathBuf = d.path().join(STAGING_DIR);
        assert_eq!(fs::read_dir(&staging).unwrap().count(), 0);
    }

    #[test]
    fn seal_never_overwrites() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let _owner: Owner = checkpointed(d.path());
        let stamp: String = utc_stamp(u64::from(NOW));
        let existing: PathBuf = d.path().join(SNAPSHOTS_DIR).join(&stamp);
        fs::create_dir_all(&existing).unwrap();
        fs::write(existing.join("keep"), b"x").unwrap();
        let staged: Staged = link_staged(d.path(), u64::from(NOW), 0).unwrap();
        let published: PathBuf = seal(d.path(), staged).unwrap();
        let name: &str = published.file_name().unwrap().to_str().unwrap();
        assert_eq!(name, format!("{stamp}-1"));
        assert_eq!(fs::read(existing.join("keep")).unwrap(), b"x");
        assert_eq!(count(d.path()), 2);
    }

    #[test]
    fn failure_after_staging_created_leaves_nothing() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        let mut id: u128 = 1;
        while crate::id::ChannelId(id).partition() != 0 {
            id += 1;
        }
        enqueue(&mut owner, id, 0);
        merge_all(&mut owner);
        let stamp: String = utc_stamp(u64::from(NOW));
        let staging: PathBuf =
            d.path().join(STAGING_DIR).join(format!("{stamp}-0"));
        fs::create_dir_all(&staging).unwrap();
        fs::write(staging.join("p00"), b"x").unwrap();
        assert!(link_staged(d.path(), u64::from(NOW), 0).is_err());
        assert_eq!(count(d.path()), 0);
        let entries: fs::ReadDir =
            fs::read_dir(d.path().join(STAGING_DIR)).unwrap();
        assert_eq!(entries.count(), 0);
    }

    #[test]
    fn parse_stamp_round_trips() {
        let secs: u64 = 1_700_000_000;
        let stamp: String = utc_stamp(secs);
        assert_eq!(parse_stamp(&stamp), Some(secs));
        assert_eq!(parse_stamp(&format!("{stamp}-3")), Some(secs));
        assert_eq!(parse_stamp("nope"), None);
    }

    #[test]
    fn reclaim_dates_collision_and_stray_names() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let root: PathBuf = d.path().join(SNAPSHOTS_DIR);
        fs::create_dir_all(&root).unwrap();
        let old: u64 = u64::from(NOW) - 7_200;
        let stamp: String = utc_stamp(old);
        fs::create_dir_all(root.join(&stamp)).unwrap();
        fs::create_dir_all(root.join(format!("{stamp}-1"))).unwrap();
        let manual: PathBuf = root.join("manual");
        fs::create_dir_all(&manual).unwrap();
        let mtime: SystemTime =
            UNIX_EPOCH + std::time::Duration::from_secs(old);
        fs::File::open(&manual)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
        let removed: Vec<(PathBuf, u64)> = reclaim(
            d.path(),
            u64::from(NOW),
            std::time::Duration::from_secs(3_600),
        );
        assert_eq!(removed.len(), 3, "{removed:?}");
        for (_, age) in &removed {
            assert!(age >= &7_200, "{age}");
        }
        assert_eq!(count(d.path()), 0);
    }

    #[test]
    fn reclaim_keeps_fresh_and_future() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let root: PathBuf = d.path().join(SNAPSHOTS_DIR);
        fs::create_dir_all(&root).unwrap();
        let fresh: String = utc_stamp(u64::from(NOW) - 60);
        let future: String = utc_stamp(u64::from(NOW) + 600);
        fs::create_dir_all(root.join(&fresh)).unwrap();
        fs::create_dir_all(root.join(&future)).unwrap();
        let removed: Vec<(PathBuf, u64)> = reclaim(
            d.path(),
            u64::from(NOW),
            std::time::Duration::from_secs(3_600),
        );
        assert!(removed.is_empty(), "{removed:?}");
        assert_eq!(count(d.path()), 2);
    }

    #[test]
    fn budget_holds_while_in_flight() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut budget: BackupMergeBudget = BackupMergeBudget::new(0.1);
        assert_eq!(budget.limit(), 26);
        for p in 0u8..26 {
            assert!(budget.allow(d.path(), p, true), "{p}");
        }
        assert!(!budget.allow(d.path(), 26, true));
        assert!(budget.allow(d.path(), 26, false));
    }

    #[test]
    fn oldest_age_reports_zero_and_max() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        assert_eq!(oldest_age(d.path(), u64::from(NOW)), 0);
        let root: PathBuf = d.path().join(SNAPSHOTS_DIR);
        fs::create_dir_all(&root).unwrap();
        let young: String = utc_stamp(u64::from(NOW) - 100);
        let old: String = utc_stamp(u64::from(NOW) - 7_000);
        fs::create_dir_all(root.join(&young)).unwrap();
        fs::create_dir_all(root.join(&old)).unwrap();
        assert_eq!(oldest_age(d.path(), u64::from(NOW)), 7_000);
    }

    #[test]
    fn sealed_snapshot_restores() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        for id in 1u128..=20 {
            enqueue(&mut owner, id, (id % 2) as u8);
        }
        owner.checkpoint().unwrap();
        let staged: Staged = link_staged(d.path(), u64::from(NOW), 0).unwrap();
        let snap: PathBuf = seal(d.path(), staged).unwrap();
        let mut restored: Owner = open(&snap);
        let popped: Value = restored.handle(
            Request::Pop {
                n: 1,
                tiers: vec![0, 1],
            },
            NOW,
        );
        let Value::Array(Some(batch)) = popped else {
            panic!("pop reply: {popped:?}");
        };
        let Value::Array(Some(items)) = &batch[1] else {
            panic!("pop batch: {batch:?}");
        };
        assert_eq!(items.len(), 1);
    }

    /// The owner-side link pass on a production-sized store must stay
    /// within 500 ms. Run against a hard-linked copy of a real data
    /// directory on the same filesystem:
    ///
    /// `CHANNEL_SNAPSHOT_BENCH_DIR=<copy> cargo test -p channel_server
    /// --release -- --ignored link_pass_timing --nocapture`
    #[test]
    #[ignore]
    fn link_pass_timing() {
        let dir: PathBuf = std::env::var_os("CHANNEL_SNAPSHOT_BENCH_DIR")
            .map(PathBuf::from)
            .expect("CHANNEL_SNAPSHOT_BENCH_DIR names a data directory");
        let now: u64 = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let started: std::time::Instant = std::time::Instant::now();
        let staged: Staged = link_staged(&dir, now, u64::MAX).unwrap();
        let elapsed: Duration = started.elapsed();
        let links: usize = walk_files(&staged.staging);
        fs::remove_dir_all(&staged.staging).unwrap();
        println!(
            "link pass: {links} files in {} ms",
            elapsed.as_millis()
        );
        assert!(
            elapsed <= Duration::from_millis(500),
            "link pass took {} ms, over the 500 ms bound",
            elapsed.as_millis()
        );
    }

    /// Count the regular files under *dir*.
    fn walk_files(dir: &Path) -> usize {
        let mut files: usize = 0;
        for entry in fs::read_dir(dir).unwrap().flatten() {
            let kind: fs::FileType = entry.file_type().unwrap();
            if kind.is_dir() {
                files += walk_files(&entry.path());
            } else if kind.is_file() {
                files += 1;
            }
        }
        files
    }
}
