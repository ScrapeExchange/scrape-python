//! The channel-server owner state: store, schedule, leases and the
//! configuration that ties them together.
//!
//! [`Owner::open`] wires the three layers exactly as the server does at
//! startup: open the store (which replays the WAL and rebuilds the
//! lease table), open the schedule from the manifest's tier cursors,
//! add the replayed `Sched` entries and take the leases. The command
//! layer ([`crate::commands`]) drives it.

use std::path::Path;

use crate::backpressure::Caps;
use crate::id::ChannelId;
use crate::leases::{self, Leases};
use crate::manifest::{self, Manifest};
use crate::record::{Flags, State};
use crate::schedule::{Schedule, ScheduleConfig};
use crate::store::{Store, StoreConfig, StoreError};
use crate::wal::Entry;

/// Default lease timeout in seconds.
pub const DEFAULT_LEASE_SECONDS: u32 = 1_800;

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
