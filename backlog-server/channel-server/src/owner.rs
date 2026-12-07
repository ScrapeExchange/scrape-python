//! The channel-server owner state: store, schedule, leases and the
//! configuration that ties them together.
//!
//! [`Owner::open`] wires the three layers exactly as the server does at
//! startup: open the store (which replays the WAL and rebuilds the
//! lease table), open the schedule from the manifest's tier cursors,
//! add the replayed `Sched` entries and take the leases. The command
//! layer ([`crate::commands`]) drives it.

use std::path::Path;
use std::sync::Arc;

use crate::backpressure::Caps;
use crate::id::ChannelId;
use crate::import::ImportState;
use crate::leases::{self, Leases};
use crate::manifest::{self, Manifest};
use crate::record::{Flags, State};
use crate::schedule::{Schedule, ScheduleConfig};
use crate::store::{Store, StoreConfig, StoreError};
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
        let leases: Leases = store.take_leases();
        for (_, entry) in store.take_replayed_schedule() {
            if let Entry::Sched { tier, id, due, seq } = entry {
                // A tier the schedule has no queue for (the tier count
                // was lowered) maps to tier 0, as the commands do.
                let tier: u8 = if tier >= config.tiers { 0 } else { tier };
                schedule
                    .add(tier, id, due, seq, now)
                    .map_err(StoreError::Io)?;
            }
        }
        Ok(Owner {
            store,
            schedule,
            leases,
            config,
            imported_at,
            busy_replies: 0,
            free_space: Arc::new(|_: &Path| u64::MAX),
            disk_reserve_bytes: 0,
            store_config: *store_config,
            import: None,
            views_dirty: false,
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
        // A fresh store opens in `Immediate`; keep the server's
        // group-commit mode.
        fresh.store.set_sync_mode(self.store.sync_mode());
        fresh.views_dirty = true;
        *self = fresh;
        Ok(())
    }

    /// Whether the cached INFO/metrics must be rebuilt now.
    pub fn take_views_dirty(&mut self) -> bool {
        std::mem::take(&mut self.views_dirty)
    }

    /// Persist the schedule cursors, the lease table and the store
    /// manifest in one checkpoint: schedule first, then the store with
    /// the lease snapshot and token counter.
    pub fn checkpoint(&mut self) -> Result<(), StoreError> {
        let Owner {
            store,
            schedule,
            leases,
            ..
        } = self;
        let mut live = |id: ChannelId, _tier: u8, due: u32, seq: u32| {
            record_is_live(store, id, due, seq)
        };
        let cursors = schedule
            .checkpoint(&mut live, &|id| leases.is_leased(id))
            .map_err(StoreError::Io)?;
        store.checkpoint(cursors, leases.snapshot(), leases.next_token())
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
