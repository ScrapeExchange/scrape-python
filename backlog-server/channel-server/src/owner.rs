//! The channel-server owner state: store, schedule, leases and the
//! configuration that ties them together.
//!
//! [`Owner::open`] wires the three layers exactly as the server does at
//! startup: open the store (which replays the WAL and rebuilds the
//! lease table), open the schedule from the manifest's tier cursors,
//! add the replayed `Sched` entries and take the leases. The command
//! layer ([`crate::commands`]) drives it.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use crate::backpressure::Caps;
use crate::id::ChannelId;
use crate::import::ImportState;
use crate::leases::{self, Leases};
use crate::manifest::{self, Manifest, TierCursor};
use crate::record::{Flags, State};
use crate::schedule::{
    Schedule, ScheduleCheckpoint, ScheduleCheckpointDone, ScheduleConfig,
};
use crate::store::{ScanView, Store, StoreConfig, StoreError};
use crate::wal::Entry;

/// Default lease timeout in seconds.
pub const DEFAULT_LEASE_SECONDS: u32 = 1_800;

/// How the owner learns the data directory's free space. The server
/// passes a `statvfs` reader; tests inject a value.
pub type FreeSpace = Arc<dyn Fn(&Path) -> u64 + Send + Sync>;

/// Owner configuration.
#[derive(Debug, Clone, Copy)]
pub struct OwnerConfig {
    /// Number of schedule tiers.
    pub tiers: u8,
    /// Lease timeout in seconds.
    pub lease_seconds: u32,
    /// Back-pressure caps and the reserved quota.
    pub caps: Caps,
}

impl Default for OwnerConfig {
    fn default() -> OwnerConfig {
        OwnerConfig {
            tiers: 0,
            lease_seconds: DEFAULT_LEASE_SECONDS,
            caps: Caps::default(),
        }
    }
}

/// The owner task's state: the store, the schedule and the leases.
pub struct Owner {
    pub(crate) store: Store,
    pub(crate) schedule: Schedule,
    /// The soft-unavailable due index: one tier of `Schedule` keyed by
    /// `next_retry`, so `REAPSOFT` never walks the whole store.
    pub(crate) due: Schedule,
    pub(crate) leases: Leases,
    config: OwnerConfig,
    /// When the store was imported, cached from the manifest at open.
    imported_at: Option<u32>,
    /// Commands refused for back-pressure (Task 17 exports this as
    /// `channel_busy_replies_total`).
    pub(crate) busy_replies: u64,
    /// Free-space reader used by `SNAPSHOT`.
    free_space: FreeSpace,
    /// Free space below which `SNAPSHOT` is refused.
    disk_reserve_bytes: u64,
    /// The store configuration, kept for the reopen after an import.
    pub(crate) store_config: StoreConfig,
    /// An import in progress, if any.
    pub(crate) import: Option<ImportState>,
    /// Set when a command changed state the cached INFO/metrics must
    /// pick up before their next periodic refresh.
    pub(crate) views_dirty: bool,
    /// Whether a `CHANNEL.SNAPSHOT` request holds the one snapshot
    /// slot. Claimed by [`crate::commands::Owner::dispatch`] when it
    /// admits the request, released by the owner loop when the
    /// snapshot is done. While it is set an import is refused, and
    /// while an import runs a snapshot is refused.
    snapshot_slot: bool,
    /// Bumped by every finished checkpoint and every reopen; a
    /// checkpoint job only publishes when it is unchanged since its
    /// begin.
    checkpoint_generation: u64,
    /// Test-only: how long a checkpoint job keeps running, and keeps
    /// its store view, after writing its files. Zero by default; the
    /// server sets it from `CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS`.
    #[cfg(feature = "test-hooks")]
    pub checkpoint_hold: std::time::Duration,
}

impl Owner {
    /// Open (or create) the owner in *dir*, wiring the store,
    /// schedule and leases as the server's startup does.
    pub fn open(
        dir: &Path,
        store_config: &StoreConfig,
        config: OwnerConfig,
        now: u32,
    ) -> Result<Owner, StoreError> {
        let mut store: Store = Store::open(dir, store_config)?;
        let manifest: Manifest = manifest::read(dir)?
            .unwrap_or_else(|| Manifest::empty(usize::from(config.tiers)));
        let imported_at: Option<u32> = manifest.imported_at;
        let mut schedule: Schedule = Schedule::open(
            dir,
            &manifest.tiers,
            ScheduleConfig {
                tiers: config.tiers,
                ..ScheduleConfig::default()
            },
            now,
        )
        .map_err(StoreError::Io)?;
        let mut due: Schedule = Schedule::open(
            dir,
            std::slice::from_ref(&manifest.due),
            ScheduleConfig {
                tiers: 1,
                near_prefix: "due",
                ..ScheduleConfig::default()
            },
            now,
        )
        .map_err(StoreError::Io)?;
        let leases: Leases = store.take_leases();
        for (_, entry) in store.take_replayed_schedule() {
            match entry {
                Entry::Sched { tier, id, due, seq } => {
                    // A tier the schedule has no queue for (the tier
                    // count was lowered) maps to tier 0, as the
                    // commands do.
                    let tier: u8 = if tier >= config.tiers { 0 } else { tier };
                    schedule
                        .add(tier, id, due, seq, now)
                        .map_err(StoreError::Io)?;
                }
                Entry::Due { id, due: when } => {
                    if when == 0 {
                        due.cancel(0, id);
                    } else {
                        due.add(0, id, when, 0, now).map_err(StoreError::Io)?;
                    }
                }
                _ => {}
            }
        }
        Ok(Owner {
            store,
            schedule,
            due,
            leases,
            config,
            imported_at,
            busy_replies: 0,
            free_space: Arc::new(|_: &Path| u64::MAX),
            disk_reserve_bytes: 0,
            store_config: *store_config,
            import: None,
            views_dirty: false,
            snapshot_slot: false,
            checkpoint_generation: 0,
            #[cfg(feature = "test-hooks")]
            checkpoint_hold: std::time::Duration::ZERO,
        })
    }

    /// When the store was imported, from the manifest (`None` when it
    /// never was).
    pub fn imported_at(&self) -> Option<u32> {
        self.imported_at
    }

    /// The owner configuration.
    pub fn config(&self) -> OwnerConfig {
        self.config
    }

    /// How many commands have been refused for back-pressure.
    pub fn busy_replies(&self) -> u64 {
        self.busy_replies
    }

    /// Install the snapshot disk settings and the free-space reader.
    pub fn set_snapshot_limits(
        &mut self,
        free_space: FreeSpace,
        disk_reserve_bytes: u64,
    ) {
        self.free_space = free_space;
        self.disk_reserve_bytes = disk_reserve_bytes;
    }

    /// Free space on *path*'s file system, as the snapshot command sees
    /// it.
    pub fn free_space_bytes(&self, path: &Path) -> u64 {
        (self.free_space)(path)
    }

    /// Free space below which a snapshot is refused.
    pub fn disk_reserve_bytes(&self) -> u64 {
        self.disk_reserve_bytes
    }

    /// Whether an import is open.
    pub fn import_in_progress(&self) -> bool {
        self.import.is_some()
    }

    /// Whether a `CHANNEL.SNAPSHOT` request holds the one snapshot
    /// slot. While it is taken an import is refused.
    pub fn snapshot_slot_taken(&self) -> bool {
        self.snapshot_slot
    }

    /// Claim the snapshot slot at admission.
    pub(crate) fn claim_snapshot_slot(&mut self) {
        self.snapshot_slot = true;
    }

    /// Release the snapshot slot once the snapshot is done.
    pub fn release_snapshot_slot(&mut self) {
        self.snapshot_slot = false;
    }

    /// The import state, for appending a batch.
    pub(crate) fn import_mut(&mut self) -> Option<&mut ImportState> {
        self.import.as_mut()
    }

    /// Open an import.
    pub(crate) fn set_import(&mut self, state: ImportState) {
        self.import = Some(state);
    }

    /// Take the import state, closing its spool files.
    pub(crate) fn take_import(&mut self) -> Option<ImportState> {
        self.import.take()
    }

    /// Whether an import may start or finish on this store: no record,
    /// no published generation, no schedule entry and no lease.
    pub(crate) fn import_ready(&self) -> bool {
        self.store.is_empty()
            && self.schedule.is_empty()
            && self.due.is_empty()
            && self.leases.snapshot().is_empty()
    }

    /// Reopen the owner from disk after an import published its files,
    /// so RAM and disk follow the same code path. Runtime settings
    /// survive; the cached INFO/metrics are marked stale.
    pub(crate) fn reopen(&mut self, now: u32) -> Result<(), StoreError> {
        let dir: std::path::PathBuf = self.store.dir().to_path_buf();
        let mut fresh: Owner =
            Owner::open(&dir, &self.store_config, self.config, now)?;
        fresh.free_space = Arc::clone(&self.free_space);
        fresh.disk_reserve_bytes = self.disk_reserve_bytes;
        fresh.busy_replies = self.busy_replies;
        // With the import/snapshot exclusion this is always false
        // here; copying it keeps the invariant if that ever changes.
        fresh.snapshot_slot = self.snapshot_slot;
        #[cfg(feature = "test-hooks")]
        {
            fresh.checkpoint_hold = self.checkpoint_hold;
        }
        // A fresh store opens in `Immediate`; keep the server's
        // group-commit mode.
        fresh.store.set_sync_mode(self.store.sync_mode());
        fresh.views_dirty = true;
        fresh.checkpoint_generation =
            self.checkpoint_generation.wrapping_add(1);
        *self = fresh;
        Ok(())
    }

    /// Whether the cached INFO/metrics must be rebuilt now.
    pub fn take_views_dirty(&mut self) -> bool {
        std::mem::take(&mut self.views_dirty)
    }

    /// Persist the schedule cursors, the due index, the lease table and
    /// the store manifest in one checkpoint: schedule first, then the
    /// store with the lease snapshot and token counter.
    ///
    /// This runs [`Owner::begin_checkpoint`], [`CheckpointJob::run`]
    /// and [`Owner::finish_checkpoint`] back to back on the caller's
    /// thread. The server's periodic checkpoints run the middle step
    /// on a blocking thread instead.
    pub fn checkpoint(&mut self) -> Result<(), StoreError> {
        let job: CheckpointJob = self.begin_checkpoint()?;
        let done: CheckpointDone = job.run().map_err(StoreError::Io)?;
        self.finish_checkpoint(done).map(|_| ())
    }

    /// Capture a checkpoint at the current LSN: the schedule and due
    /// index files to rewrite, the lease table and a read-only view of
    /// the store to test entries against. Cheap: no schedule file is
    /// read or written here.
    pub fn begin_checkpoint(&mut self) -> Result<CheckpointJob, StoreError> {
        let lsn: u64 = self.store.checkpoint_lsn()?;
        let schedule: ScheduleCheckpoint =
            self.schedule.begin_checkpoint().map_err(StoreError::Io)?;
        let due: ScheduleCheckpoint =
            self.due.begin_checkpoint().map_err(StoreError::Io)?;
        Ok(CheckpointJob {
            generation: self.checkpoint_generation,
            lsn,
            leases: self.leases.snapshot(),
            next_lease_token: self.leases.next_token(),
            schedule,
            due,
            view: self.store.scan_view(),
            #[cfg(feature = "test-hooks")]
            hold: self.checkpoint_hold,
        })
    }

    /// Publish a checkpoint whose job ran: the rewritten schedule
    /// files, then the manifest at the job's LSN. Returns `false`, and
    /// publishes nothing, when another checkpoint finished or the
    /// owner was reopened after the job began: its files no longer
    /// describe the live ones.
    pub fn finish_checkpoint(
        &mut self,
        done: CheckpointDone,
    ) -> Result<bool, StoreError> {
        if done.generation != self.checkpoint_generation {
            done.schedule.discard();
            done.due.discard();
            return Ok(false);
        }
        self.checkpoint_generation = self.checkpoint_generation.wrapping_add(1);
        let cursors: Vec<TierCursor> =
            match self.schedule.finish_checkpoint(done.schedule) {
                Ok(cursors) => cursors,
                Err(err) => {
                    done.due.discard();
                    return Err(StoreError::Io(err));
                }
            };
        let due_cursor: TierCursor = self
            .due
            .finish_checkpoint(done.due)
            .map_err(StoreError::Io)?
            .into_iter()
            .next()
            .unwrap_or_default();
        self.store.checkpoint_at(
            done.lsn,
            cursors,
            due_cursor,
            done.leases,
            done.next_lease_token,
        )?;
        Ok(true)
    }

    /// Expire every lease due at or before *now*, requeueing the
    /// channels whose record still warrants their entry.
    pub fn expire_leases(
        &mut self,
        now: u32,
    ) -> Result<Vec<ChannelId>, StoreError> {
        leases::requeue_expired(
            &mut self.store,
            &mut self.schedule,
            &mut self.leases,
            now,
        )
    }
}

/// The schedule's liveness rule for a committed record: state
/// `scheduled`, `HAS_NEXT_DUE`, and the entry's due and sequence match
/// the record's.
pub(crate) fn record_is_live(
    store: &Store,
    id: ChannelId,
    due: u32,
    seq: u32,
) -> bool {
    match store.get(id) {
        Some(channel) => {
            channel.rec.state == State::Scheduled
                && channel.rec.flags.contains(Flags::HAS_NEXT_DUE)
                && channel.rec.next_due == due
                && channel.rec.sched_seq == seq
        }
        None => false,
    }
}

/// The part of a checkpoint that runs off the owner task, built by
/// [`Owner::begin_checkpoint`].
pub struct CheckpointJob {
    generation: u64,
    lsn: u64,
    leases: Vec<(ChannelId, u8, u32, u64)>,
    next_lease_token: u64,
    schedule: ScheduleCheckpoint,
    due: ScheduleCheckpoint,
    /// The store as of the begin. Holding it makes the owner copy a
    /// partition's live delta on its next write, as a scan does.
    view: ScanView,
    /// Test-only: time to keep running, and holding `view`, after
    /// the files are written.
    #[cfg(feature = "test-hooks")]
    hold: std::time::Duration,
}

impl CheckpointJob {
    /// Rewrite the schedule and due-index files, testing each entry
    /// against the store and lease table as they were at the begin.
    pub fn run(self) -> std::io::Result<CheckpointDone> {
        let CheckpointJob {
            generation,
            lsn,
            leases,
            next_lease_token,
            schedule,
            due,
            view,
            #[cfg(feature = "test-hooks")]
            hold,
        } = self;
        let leased: HashSet<ChannelId> =
            leases.iter().map(|lease| lease.0).collect();
        let mut live = |id: ChannelId, _tier: u8, due: u32, seq: u32| {
            view.is_live(id, due, seq)
        };
        let schedule: ScheduleCheckpointDone =
            schedule.run(&mut live, &|id| leased.contains(&id))?;
        let mut due_live = |id: ChannelId, _tier: u8, when: u32, _seq: u32| {
            view.is_due(id, when)
        };
        let due: ScheduleCheckpointDone =
            match due.run(&mut due_live, &|_| false) {
                Ok(due) => due,
                Err(err) => {
                    schedule.discard();
                    return Err(err);
                }
            };
        #[cfg(feature = "test-hooks")]
        if !hold.is_zero() {
            std::thread::sleep(hold);
        }
        drop(view);
        Ok(CheckpointDone {
            generation,
            lsn,
            leases,
            next_lease_token,
            schedule,
            due,
        })
    }
}

/// A checkpoint job's result, for [`Owner::finish_checkpoint`].
pub struct CheckpointDone {
    generation: u64,
    lsn: u64,
    leases: Vec<(ChannelId, u8, u32, u64)>,
    next_lease_token: u64,
    schedule: ScheduleCheckpointDone,
    due: ScheduleCheckpointDone,
}

impl CheckpointDone {
    /// Delete the files of a checkpoint that will not be published.
    pub fn discard(self) {
        self.schedule.discard();
        self.due.discard();
    }
}
