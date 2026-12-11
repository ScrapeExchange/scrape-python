//! Hard-link snapshots of the channel store.
//!
//! [`handle`] answers `CHANNEL.SNAPSHOT`: the owner first `sync_pending`s
//! a deferred group commit, then checkpoints (which rewrites `MANIFEST`
//! and truncates the WAL tail), then [`link`]s the files that checkpoint
//! refers to into `<data>/snapshots/<utc_stamp>`. The reply is the
//! absolute path of the new directory; starting a server with that
//! directory as `--data-dir` restores the store.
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
//! directory is empty again (a restart resets it too). This keeps the
//! pinned-by-backup disk to roughly that fraction of the store.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use backlog_core::fsutil::fsync_dir;
use backlog_core::resp::Value;
use backlog_core::snapshot::{link_files, utc_stamp};

use crate::commands::{bulk, error_reply};
use crate::manifest::{self, Manifest};
use crate::owner::Owner;
use crate::store::GENERATION_FILES;

/// The snapshot parent directory under a data directory.
pub const SNAPSHOTS_DIR: &str = "snapshots";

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

/// Answer `CHANNEL.SNAPSHOT` on the owner task.
pub(crate) fn handle(owner: &mut Owner) -> Value {
    if owner.import_in_progress() {
        return error_reply("import in progress");
    }
    let free: u64 = owner.free_space_bytes(owner.store.dir());
    if free < owner.disk_reserve_bytes() {
        return error_reply("disk reserve");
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

/// Link the store's checkpointed files into a fresh directory under
/// `<data_dir>/snapshots/` and return its path.
pub fn link(data_dir: &Path) -> io::Result<PathBuf> {
    let manifest: Manifest = manifest::read(data_dir)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "the store has no MANIFEST to snapshot",
        )
    })?;
    let root: PathBuf = data_dir.join(SNAPSHOTS_DIR);
    fs::create_dir_all(&root)?;
    let secs: u64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let stamp: String = utc_stamp(secs);
    let mut dest: PathBuf = root.join(&stamp);
    let mut n: u32 = 1;
    while dest.exists() {
        dest = root.join(format!("{stamp}-{n}"));
        n += 1;
    }
    fs::create_dir(&dest)?;
    fs::hard_link(data_dir.join("MANIFEST"), dest.join("MANIFEST"))?;
    for (partition, reference) in manifest.partitions.iter().enumerate() {
        if reference.generation == 0 {
            continue;
        }
        let name: String = format!("p{partition:02x}");
        let src: PathBuf = data_dir.join(&name);
        let dst: PathBuf = dest.join(&name);
        fs::create_dir(&dst)?;
        for stem in GENERATION_FILES {
            let file: String = format!("{stem}.{:08}", reference.generation);
            fs::hard_link(src.join(&file), dst.join(&file))?;
        }
        fsync_dir(&dst)?;
    }
    link_schedule(data_dir, &dest, "sched")?;
    link_schedule(data_dir, &dest, "due")?;
    link_files(&data_dir.join("wal"), &dest.join("wal"), "log")?;
    fsync_dir(&dest)?;
    fsync_dir(&root)?;
    Ok(dest)
}

/// Link all near and hour segments under `<dir_name>/<tier>/`, the
/// schedule's `sched/` and the due index's `due/`. Unlike the video
/// lanes there is no single extension: near segments are named
/// `near.<hour>`.
fn link_schedule(
    data_dir: &Path,
    dest: &Path,
    dir_name: &str,
) -> io::Result<()> {
    let src: PathBuf = data_dir.join(dir_name);
    if !src.exists() {
        return Ok(());
    }
    let dst: PathBuf = dest.join(dir_name);
    fs::create_dir_all(&dst)?;
    for tier in fs::read_dir(&src)?.flatten() {
        if !tier.file_type()?.is_dir() {
            continue;
        }
        let tier_name: std::ffi::OsString = tier.file_name();
        let tier_dst: PathBuf = dst.join(&tier_name);
        fs::create_dir_all(&tier_dst)?;
        for file in fs::read_dir(tier.path())?.flatten() {
            if file.file_type()?.is_file() {
                fs::hard_link(file.path(), tier_dst.join(file.file_name()))?;
            }
        }
        fsync_dir(&tier_dst)?;
    }
    fsync_dir(&dst)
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

    /// Whether partition *p* may be merged now. With no snapshot the
    /// budget resets; with one it admits at most [`Self::limit`]
    /// distinct partitions.
    pub fn allow(&mut self, data_dir: &Path, p: u8) -> bool {
        if count(data_dir) == 0 {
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
        assert!(budget.allow(d.path(), 3));
        assert!(budget.allow(d.path(), 3), "an already counted partition");
        // With a snapshot present, a second distinct partition is
        // skipped.
        fs::create_dir_all(d.path().join(SNAPSHOTS_DIR).join("s1")).unwrap();
        assert!(budget.allow(d.path(), 3));
        assert!(!budget.allow(d.path(), 9));
        // Removing the snapshot resets the budget.
        fs::remove_dir_all(d.path().join(SNAPSHOTS_DIR)).unwrap();
        assert!(budget.allow(d.path(), 9));
        // A fraction of zero allows no merge while a snapshot exists.
        let mut none: BackupMergeBudget = BackupMergeBudget::new(0.0);
        fs::create_dir_all(d.path().join(SNAPSHOTS_DIR).join("s2")).unwrap();
        assert!(!none.allow(d.path(), 1));
        assert_eq!(count(d.path()), 1);
    }
}
