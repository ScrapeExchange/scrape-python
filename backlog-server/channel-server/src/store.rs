//! The channel store: partitions, base generations, the in-RAM delta,
//! the WAL and the manifest, as one owner-task object.
//!
//! ## State
//!
//! For each of the [`PARTITIONS`] partitions the store keeps:
//!
//! - a [`PartitionBase`], the mmap'd published generation;
//! - a live delta, a [`DeltaMap`] (`imbl::OrdMap<ChannelId, Channel>`),
//!   holding the channels changed since that generation;
//! - optionally a frozen delta, the live delta of a merge in flight.
//!
//! A lookup checks the live delta, then the frozen delta, then the
//! base. A delta entry is a whole [`Channel`]: when a channel is first
//! touched its record and blobs start from whatever the lookup would
//! have returned (live, frozen or base), so a `Blob` entry changes one
//! field and a `Put` replaces the record but keeps the blobs.
//!
//! The delta is a persistent ordered map with structural sharing, so a
//! background scan or checkpoint clones every partition's map in O(1).
//! A write while such a view is held copies only the tree nodes on the
//! path to the changed entry (at most [`depth_bound`] nodes of
//! [`NODE_ENTRIES`] entries), never the whole partition, and never a
//! blob payload: [`Blobs`] values are shared. The view keeps the old
//! nodes alive until it is dropped.
//!
//! ## WAL and merge
//!
//! [`Store::commit`] appends one command's entries as one WAL group,
//! fsyncs, and only then applies them. A merge of partition `p` starts
//! with [`Store::freeze`], which moves the live delta to the frozen
//! slot and records the current last LSN `L`. [`merge::run`] writes
//! generation `current + 1` from the base plus the frozen delta on
//! another thread, with `wal_cut = L`. [`Store::publish`] rewrites the
//! manifest, swaps in the new base and drops the frozen delta. A merge
//! that never publishes leaves unpublished generation files that
//! [`Store::open`] deletes, so the old generation and the WAL still
//! describe the store exactly.
//!
//! ## Startup
//!
//! [`Store::open`] reads the manifest (absent: a new store, all
//! partitions at generation 0), deletes generation files newer than
//! the published ones and every `.tmp` file, opens each partition,
//! sums the header counts and replays the WAL from `wal_start`:
//! `Put`/`Blob` entries at or below their partition's `wal_cut` are
//! skipped because the base already has them, while `Sched` entries are
//! kept for the schedule (Task 10) and `LeaseGrant`/`LeaseEnd` entries
//! are applied to the durable lease table (Task 11). The schedule reads
//! its entries through [`Store::take_replayed_schedule`], the lease
//! table through [`Store::take_leases`].

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use backlog_core::fsutil::remove_tmp_files;

use crate::base::PartitionBase;
use crate::blobs::{BlobError, BlobField, Blobs, validate};
use crate::counts::Counts;
use crate::id::{ChannelId, PARTITIONS};
use crate::leases::Leases;
use crate::manifest::{self, Manifest, PartitionRef, TierCursor};
use crate::record::{Flags, RECORD_LEN, Record, State};
use crate::wal::{self, Entry, Wal, WalError};

/// One partition's delta: the channels changed since its base
/// generation, as a persistent ordered map whose clones share nodes.
#[doc(hidden)]
pub type DeltaMap = imbl::OrdMap<ChannelId, Channel>;

/// An in-order iterator over a [`DeltaMap`].
pub(crate) type DeltaIter<'a> = imbl::ordmap::Iter<
    'a,
    ChannelId,
    Channel,
    imbl::shared_ptr::DefaultSharedPtr,
>;

/// Bytes of a channel ID key in a delta map.
const KEY_LEN: u64 = 16;
/// Per-entry cost of the map node share and the `Channel` header, on
/// top of the record, key and encoded blob bytes. Measured with
/// `tests/delta_cost.rs` (`entry_overhead`) on imbl 7.0.2: an entry
/// without blobs holds 267 bytes against 161 estimated with the old
/// value of 32.
const ENTRY_OVERHEAD: u64 = 140;
/// Per-field cost of a channel's blob field map and its `Arc<str>`
/// values (map node share, `Arc` headers, allocator rounding). Measured
/// by the same test: 2-4 short fields cost ~94 bytes each beyond their
/// encoded length.
const BLOB_FIELD_OVERHEAD: u64 = 100;
/// The three generation files of a partition.
pub const GENERATION_FILES: [&str; 3] = ["ids", "recs", "blobs"];

/// How [`Store::commit`] makes a group durable.
///
/// `Immediate` fsyncs before applying the group, one group at a time;
/// it is what the command tests and `Owner::handle` use.
/// `Deferred` appends and applies the group but leaves the fsync to
/// [`Store::sync_pending`], so the server's owner loop can fsync one
/// batch of commands with a single fsync (group commit).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncMode {
    /// fsync before applying.
    #[default]
    Immediate,
    /// Append and apply now, fsync at [`Store::sync_pending`].
    Deferred,
}

/// Store configuration. Later tasks add fields.
#[derive(Debug, Clone, Copy)]
pub struct StoreConfig {
    /// Rollover threshold of one WAL segment file.
    pub wal_segment_bytes: u64,
    /// Number of schedule tiers; sizes the initial manifest cursors.
    pub tiers: usize,
}

impl Default for StoreConfig {
    fn default() -> StoreConfig {
        StoreConfig {
            wal_segment_bytes: wal::DEFAULT_SEGMENT_BYTES,
            tiers: 0,
        }
    }
}

/// One channel as the store sees it: its fixed record and blobs.
#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(not(test), derive(Clone))]
pub struct Channel {
    pub rec: Record,
    pub blobs: Blobs,
}

/// Entries per `imbl::OrdMap` node in the pinned `imbl` 7.0.2:
/// `ORD_CHUNK_SIZE` in `imbl-7.0.2/src/config.rs:22` (the
/// `small-chunks` feature, which would make it 6, stays off).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const NODE_ENTRIES: usize = 16;

/// An upper bound on the depth of an `OrdMap` of *n* entries: nodes are
/// at least half full, so each level multiplies the reach by
/// `NODE_ENTRIES / 2`; one more level for the leaves.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn depth_bound(n: usize) -> usize {
    let fanout: f64 = (NODE_ENTRIES / 2) as f64;
    (n.max(2) as f64).log(fanout).ceil() as usize + 1
}

#[cfg(test)]
thread_local! {
    static CHANNEL_CLONES: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

/// Test-only: `Channel` clones made on this thread since the last
/// [`reset_channel_clones`].
#[cfg(test)]
pub(crate) fn channel_clones() -> u64 {
    CHANNEL_CLONES.with(|count| count.get())
}

/// Test-only: zero this thread's `Channel` clone count.
#[cfg(test)]
pub(crate) fn reset_channel_clones() {
    CHANNEL_CLONES.with(|count| count.set(0));
}

#[cfg(test)]
impl Clone for Channel {
    fn clone(&self) -> Channel {
        CHANNEL_CLONES.with(|count| count.set(count.get() + 1));
        Channel {
            rec: self.rec,
            blobs: self.blobs.clone(),
        }
    }
}

/// Why a store operation failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error("blob entry rejected: {0}")]
    Blob(#[from] BlobError),
    #[error("partition {0} is already being merged")]
    AlreadyFrozen(u8),
    #[error("no merge of partition {0} is in flight")]
    NotFrozen(u8),
    #[error(
        "merge of partition {0} produced generation {1}, which does not \
         follow the published generation"
    )]
    StaleMerge(u8, u64),
}

type StoreResult<T> = std::result::Result<T, StoreError>;

/// What [`Store::freeze`] hands to a merge thread.
///
/// It owns everything [`merge::run`] needs, so the merge runs without
/// the store: the data directory, the partition and its current
/// generation (the base files are reopened from there), the frozen
/// delta and the LSN `L` that becomes the new generation's `wal_cut`.
#[derive(Debug)]
pub struct MergeJob {
    pub(crate) dir: PathBuf,
    pub(crate) partition: u8,
    pub(crate) generation: u64,
    pub(crate) wal_cut: u64,
    pub(crate) delta: DeltaMap,
}

/// What [`merge::run`] hands back to [`Store::publish`].
pub struct MergeDone {
    pub(crate) partition: u8,
    pub(crate) generation: u64,
    pub(crate) wal_cut: u64,
    pub(crate) base: PartitionBase,
}

/// The frozen delta of one partition while its merge is in flight.
struct FrozenDelta {
    delta: DeltaMap,
}

/// A point-in-time, read-only view of the store for a background scan.
///
/// Every partition is captured as an `Arc` clone of its base generation
/// and O(1) clones of its frozen delta (a merge in flight) and its live
/// delta. The owner keeps writing; a write copies only the tree path it
/// changes in a map the view still shares, so a commit is never blocked
/// by a scan and the scan keeps reading the state it captured.
pub struct ScanView {
    bases: Vec<Arc<PartitionBase>>,
    frozen: Vec<Option<DeltaMap>>,
    live: Vec<DeltaMap>,
}

impl ScanView {
    /// One channel with live > frozen > base precedence.
    pub fn get(&self, id: ChannelId) -> Option<Channel> {
        let p: usize = usize::from(id.partition());
        if let Some(channel) = self.live[p].get(&id) {
            return Some(channel.clone());
        }
        if let Some(frozen) = &self.frozen[p]
            && let Some(channel) = frozen.get(&id)
        {
            return Some(channel.clone());
        }
        let (rec, blobs) = self.bases[p].get(id)?;
        Some(Channel {
            rec,
            blobs: blobs.unwrap_or_default(),
        })
    }

    /// *id*'s record with live > frozen > base precedence, without
    /// cloning or decoding its blobs.
    fn record(&self, id: ChannelId) -> Option<Record> {
        let p: usize = usize::from(id.partition());
        if let Some(channel) = self.live[p].get(&id) {
            return Some(channel.rec);
        }
        if let Some(frozen) = &self.frozen[p]
            && let Some(channel) = frozen.get(&id)
        {
            return Some(channel.rec);
        }
        self.bases[p].record(id)
    }

    /// Whether *id*'s record still warrants an entry `(due, seq)`.
    pub fn is_live(&self, id: ChannelId, due: u32, seq: u32) -> bool {
        match self.record(id) {
            Some(rec) => {
                rec.state == State::Scheduled
                    && rec.flags.contains(Flags::HAS_NEXT_DUE)
                    && rec.next_due == due
                    && rec.sched_seq == seq
            }
            None => false,
        }
    }

    /// The due index's liveness rule: the record is still
    /// soft-unavailable and still waiting for exactly *when*.
    pub fn is_due(&self, id: ChannelId, when: u32) -> bool {
        match self.record(id) {
            Some(rec) => {
                rec.state == State::SoftUnavailable
                    && rec.next_retry == when
            }
            None => false,
        }
    }

    /// The number of partitions in the view.
    pub fn partitions(&self) -> usize {
        self.bases.len()
    }

    /// Visit one partition's channels in ascending ID order, live over
    /// frozen over base, each exactly once. With `after` set, only IDs
    /// greater than it are visited. The visitor returns `false` to stop
    /// the walk.
    pub fn for_each_in_partition(
        &self,
        partition: usize,
        after: Option<ChannelId>,
        mut visit: impl FnMut(ChannelId, &Record, Option<&Blobs>) -> bool,
    ) {
        let Some(base) = self.bases.get(partition) else {
            return;
        };
        let live: &DeltaMap = &self.live[partition];
        let frozen: Option<&DeltaMap> = self.frozen[partition].as_ref();
        let mut base_iter = base.iter().peekable();
        let mut live_iter = live.iter().peekable();
        let mut frozen_iter = frozen.map(|delta| delta.iter().peekable());
        loop {
            let base_next: Option<ChannelId> =
                base_iter.peek().map(|(id, _)| *id);
            let live_next: Option<ChannelId> =
                live_iter.peek().map(|(id, _)| **id);
            let frozen_next: Option<ChannelId> = frozen_iter
                .as_mut()
                .and_then(|iter| iter.peek().map(|(id, _)| **id));
            let mut next: Option<ChannelId> = None;
            for candidate in
                [base_next, live_next, frozen_next].into_iter().flatten()
            {
                next = Some(match next {
                    Some(current) => current.min(candidate),
                    None => candidate,
                });
            }
            let Some(id) = next else {
                return;
            };
            let base_record: Option<Record> = if base_next == Some(id) {
                base_iter.next().map(|(_, rec)| rec)
            } else {
                None
            };
            let live_channel: Option<&Channel> = if live_next == Some(id) {
                live_iter.next().map(|(_, channel)| channel)
            } else {
                None
            };
            let frozen_channel: Option<&Channel> = if frozen_next == Some(id) {
                frozen_iter
                    .as_mut()
                    .and_then(|iter| iter.next())
                    .map(|(_, channel)| channel)
            } else {
                None
            };
            if after.is_some_and(|after| id <= after) {
                continue;
            }
            let keep_going: bool = if let Some(channel) = live_channel {
                visit(id, &channel.rec, channel_blobs(channel))
            } else if let Some(channel) = frozen_channel {
                visit(id, &channel.rec, channel_blobs(channel))
            } else {
                let rec: Record =
                    base_record.expect("the base iterator yields readable IDs");
                if rec.flags.contains(Flags::HAS_BLOBS) {
                    let (_, blobs) = base
                        .get(id)
                        .expect("the base iterator yields readable IDs");
                    visit(id, &rec, blobs.as_ref())
                } else {
                    visit(id, &rec, None)
                }
            };
            if !keep_going {
                return;
            }
        }
    }
}

/// The blob entry to expose for a delta channel, or `None` when empty.
fn channel_blobs(channel: &Channel) -> Option<&Blobs> {
    (!channel.blobs.is_empty()).then_some(&channel.blobs)
}

/// The channel store. One owner task owns it; nothing else writes.
pub struct Store {
    dir: PathBuf,
    wal: Wal,
    manifest: Manifest,
    bases: Vec<Arc<PartitionBase>>,
    live: Vec<DeltaMap>,
    frozen: Vec<Option<FrozenDelta>>,
    /// Estimated bytes of each partition's live delta, kept up to date
    /// on every change so [`Store::delta_bytes`] (read before every
    /// command for back-pressure) never walks the delta.
    live_bytes: Vec<u64>,
    /// Estimated bytes of each partition's frozen delta.
    frozen_bytes: Vec<u64>,
    counts: Counts,
    replayed: Vec<(u64, Entry)>,
    /// The durable lease table rebuilt at open, until the owner takes
    /// it with [`Store::take_leases`].
    leases: Leases,
    next_lease_token: u64,
    /// Whether [`Store::commit`] fsyncs before applying.
    sync_mode: SyncMode,
    /// True when a `Deferred` commit is applied but not yet fsynced.
    wal_dirty: bool,
    /// Number of fsyncs [`Store::sync_pending`] actually issued. Only
    /// the group-commit test reads it.
    #[cfg(test)]
    syncs: u64,
}

impl Store {
    /// Open the store in `dir`, creating it when it is new.
    pub fn open(dir: &Path, cfg: &StoreConfig) -> StoreResult<Store> {
        fs::create_dir_all(dir)?;
        let manifest: Manifest = match manifest::read(dir)? {
            Some(manifest) => manifest,
            None => Manifest::empty(cfg.tiers),
        };
        remove_import_dir(dir)?;
        remove_unpublished(dir, &manifest)?;

        let mut bases: Vec<Arc<PartitionBase>> = Vec::with_capacity(PARTITIONS);
        for p in 0..PARTITIONS {
            let partition: u8 =
                u8::try_from(p).expect("a partition number fits in u8");
            let generation: u64 = manifest.partitions[p].generation;
            bases.push(Arc::new(PartitionBase::open(
                dir, partition, generation,
            )?));
        }
        let mut counts: Counts = Counts::default();
        for base in &bases {
            counts.merge(base.header_counts());
        }

        let wal: Wal = Wal::open_with(&dir.join("wal"), cfg.wal_segment_bytes)?;
        let leases: Leases =
            Leases::restore(&manifest.leases, manifest.next_lease_token);
        let mut store: Store = Store {
            dir: dir.to_path_buf(),
            wal,
            manifest,
            bases,
            live: (0..PARTITIONS).map(|_| DeltaMap::new()).collect(),
            frozen: (0..PARTITIONS).map(|_| None).collect(),
            live_bytes: vec![0; PARTITIONS],
            frozen_bytes: vec![0; PARTITIONS],
            counts,
            replayed: Vec::new(),
            leases,
            next_lease_token: 0,
            sync_mode: SyncMode::Immediate,
            wal_dirty: false,
            #[cfg(test)]
            syncs: 0,
        };
        store.replay()?;
        Ok(store)
    }

    /// Set how [`Store::commit`] makes a group durable. The server
    /// switches to [`SyncMode::Deferred`] for group commit; every
    /// other caller keeps the immediate default.
    pub fn set_sync_mode(&mut self, mode: SyncMode) {
        self.sync_mode = mode;
    }

    /// The current sync mode.
    pub fn sync_mode(&self) -> SyncMode {
        self.sync_mode
    }

    /// fsync the WAL once if a `Deferred` commit left it dirty. A
    /// no-op in [`SyncMode::Immediate`] and when nothing was written.
    pub fn sync_pending(&mut self) -> StoreResult<()> {
        if !self.wal_dirty {
            return Ok(());
        }
        self.wal.sync()?;
        self.wal_dirty = false;
        #[cfg(test)]
        {
            self.syncs += 1;
        }
        Ok(())
    }

    /// The number of fsyncs [`Store::sync_pending`] issued so far.
    #[cfg(test)]
    pub fn sync_count(&self) -> u64 {
        self.syncs
    }

    /// Replay the WAL from the manifest's `wal_start` into the delta
    /// and the replayed-schedule list.
    fn replay(&mut self) -> StoreResult<()> {
        let cuts: Vec<u64> = self
            .manifest
            .partitions
            .iter()
            .map(|partition| partition.wal_cut)
            .collect();
        let from: u64 = self.manifest.wal_start;
        let sched_lsn: u64 = self.manifest.sched_lsn;
        let wal_dir: PathBuf = self.dir.join("wal");
        let mut replayed: Vec<(u64, Entry)> = Vec::new();
        wal::replay(&wal_dir, from, |lsn, entry| match entry {
            Entry::Sched { .. } | Entry::Due { .. } => {
                // The last checkpoint's schedule files already hold
                // everything up to `sched_lsn`.
                if lsn <= sched_lsn {
                    return;
                }
                replayed.push((lsn, entry));
            }
            Entry::LeaseGrant { .. } | Entry::LeaseEnd { .. } => {
                // Same watermark: the manifest lease list already
                // holds the effect of everything at or below it.
                if lsn <= sched_lsn {
                    return;
                }
                self.leases.apply(&entry);
            }
            Entry::Put { id, .. } | Entry::Blob { id, .. } => {
                if lsn > cuts[usize::from(id.partition())] {
                    self.apply(entry);
                }
            }
        })?;
        self.replayed = replayed;
        self.next_lease_token = self.leases.next_token();
        Ok(())
    }

    /// One channel, from the live delta, the frozen delta or the base.
    pub fn get(&self, id: ChannelId) -> Option<Channel> {
        self.current(id)
    }

    /// The same lookup as [`Store::get`], used internally to start a
    /// newly touched channel from its current state.
    fn current(&self, id: ChannelId) -> Option<Channel> {
        let p: usize = usize::from(id.partition());
        if let Some(channel) = self.live[p].get(&id) {
            return Some(channel.clone());
        }
        if let Some(frozen) = &self.frozen[p]
            && let Some(channel) = frozen.delta.get(&id)
        {
            return Some(channel.clone());
        }
        let (rec, blobs) = self.bases[p].get(id)?;
        Some(Channel {
            rec,
            blobs: blobs.unwrap_or_default(),
        })
    }

    /// Append `entries` as one WAL group, fsync it, then apply it and
    /// return the group's LSN. On a WAL error nothing is applied.
    pub fn commit(&mut self, entries: Vec<Entry>) -> StoreResult<u64> {
        for entry in &entries {
            if let Entry::Blob {
                field,
                value: Some(value),
                ..
            } = entry
            {
                // Reject a bad blob before it reaches the WAL, so the
                // apply below cannot fail half-way through the group.
                validate(*field, value)?;
            }
        }
        let lsn: u64 = self.wal.append(&entries)?;
        // Immediate mode fsyncs before applying, as it always has; the
        // server's Deferred mode applies first and leaves the fsync to
        // `sync_pending`, so one batch of commands costs one fsync.
        if self.sync_mode == SyncMode::Immediate {
            self.wal.sync()?;
        }
        for entry in entries {
            self.apply(entry);
        }
        if self.sync_mode == SyncMode::Deferred {
            self.wal_dirty = true;
        }
        Ok(lsn)
    }

    /// Apply one committed entry to the delta and the counts.
    fn apply(&mut self, entry: Entry) {
        match entry {
            Entry::Put { id, rec } => self.apply_put(id, rec),
            Entry::Blob { id, field, value } => {
                self.apply_blob(id, field, value);
            }
            Entry::Sched { .. }
            | Entry::Due { .. }
            | Entry::LeaseGrant { .. }
            | Entry::LeaseEnd { .. } => {}
        }
    }

    /// Replace a channel's record, keeping its blobs.
    fn apply_put(&mut self, id: ChannelId, mut rec: Record) {
        let p: usize = usize::from(id.partition());
        let current: Option<Channel> = self.current(id);
        if let Some(old) = &current {
            self.counts.sub(&old.rec);
        }
        let blobs: Blobs =
            current.map(|channel| channel.blobs).unwrap_or_default();
        if blobs.is_empty() {
            rec.flags.remove(Flags::HAS_BLOBS);
        } else {
            rec.flags.insert(Flags::HAS_BLOBS);
        }
        self.counts.add(&rec);
        let delta: &mut DeltaMap = &mut self.live[p];
        match delta.get_mut(&id) {
            // Same blobs, same-size record: the estimate is unchanged.
            Some(channel) => channel.rec = rec,
            None => {
                let channel: Channel = Channel { rec, blobs };
                self.live_bytes[p] += channel_bytes(&channel);
                delta.insert(id, channel);
            }
        }
    }

    /// Change one blob field of a channel, creating its record from the
    /// defaults when the channel is wholly unknown.
    fn apply_blob(
        &mut self,
        id: ChannelId,
        field: BlobField,
        value: Option<String>,
    ) {
        let p: usize = usize::from(id.partition());
        let mut channel: Channel = match self.current(id) {
            Some(channel) => channel,
            None => {
                let channel: Channel = Channel {
                    rec: Record::default(),
                    blobs: Blobs::new(),
                };
                self.counts.add(&channel.rec);
                channel
            }
        };
        match value {
            // Pre-validated by `commit`; a replay of an already
            // validated entry cannot fail either.
            Some(text) => {
                channel.blobs.set(field, &text).ok();
            }
            None => channel.blobs.remove(field),
        }
        if channel.blobs.is_empty() {
            channel.rec.flags.remove(Flags::HAS_BLOBS);
        } else {
            channel.rec.flags.insert(Flags::HAS_BLOBS);
        }
        let added: u64 = channel_bytes(&channel);
        let replaced: Option<Channel> = self.live[p].insert(id, channel);
        let removed: u64 = replaced.as_ref().map_or(0, channel_bytes);
        self.live_bytes[p] = self.live_bytes[p] + added - removed;
    }

    /// A point-in-time view for a background scan: `Arc` and O(1) map
    /// clones only, so it is cheap and the owner keeps accepting commits
    /// while the scan runs.
    ///
    /// A partition being merged is read as base plus frozen delta plus
    /// live delta; a later [`Store::publish`] swaps the store's base
    /// but leaves this view on the generation it captured (the old mmap
    /// stays readable after the files are unlinked).
    pub fn scan_view(&self) -> ScanView {
        ScanView {
            bases: self.bases.clone(),
            frozen: self
                .frozen
                .iter()
                .map(|delta| delta.as_ref().map(|frozen| frozen.delta.clone()))
                .collect(),
            live: self.live.clone(),
        }
    }

    /// The store-wide counts: base headers plus every applied change.
    pub fn counts(&self) -> &Counts {
        &self.counts
    }

    /// The data directory this store lives in.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Whether the store holds nothing an import may overwrite: no
    /// record, no published generation, no live delta.
    pub fn is_empty(&self) -> bool {
        self.counts.by_state.iter().all(|count| *count == 0)
            && self
                .manifest
                .partitions
                .iter()
                .all(|partition| partition.generation == 0)
            && self.live.iter().all(|delta| delta.is_empty())
            && self.frozen.iter().all(|frozen| frozen.is_none())
    }

    /// The LSN the store's next WAL group will get. Tests use it to
    /// count how many groups a scan committed.
    pub fn next_lsn(&self) -> u64 {
        self.wal.next_lsn()
    }

    /// Partitions whose live delta holds at least one change.
    pub fn dirty_partitions(&self) -> Vec<u8> {
        let mut dirty: Vec<u8> = Vec::new();
        for (p, delta) in self.live.iter().enumerate() {
            if !delta.is_empty() {
                dirty.push(u8::try_from(p).expect("a partition number fits"));
            }
        }
        dirty
    }

    /// Freeze partition `p` for a merge and return the job to run.
    /// Freezing a partition whose previous merge has not been published
    /// is an error.
    pub fn freeze(&mut self, p: u8) -> StoreResult<MergeJob> {
        let slot: usize = usize::from(p);
        if self.frozen[slot].is_some() {
            return Err(StoreError::AlreadyFrozen(p));
        }
        let wal_cut: u64 = self.wal.next_lsn().saturating_sub(1);
        let delta: DeltaMap = std::mem::take(&mut self.live[slot]);
        self.frozen[slot] = Some(FrozenDelta {
            delta: delta.clone(),
        });
        self.frozen_bytes[slot] = std::mem::take(&mut self.live_bytes[slot]);
        Ok(MergeJob {
            dir: self.dir.clone(),
            partition: p,
            generation: self.manifest.partitions[slot].generation,
            wal_cut,
            delta,
        })
    }

    /// Undo a [`Store::freeze`] whose merge failed: move the frozen
    /// delta back into the live one, keeping every change committed
    /// after the freeze (the live delta wins on an equal ID). The
    /// partition then looks exactly as it did before the freeze, so
    /// the merge can be retried on the next tick.
    pub fn unfreeze(&mut self, p: u8) -> StoreResult<()> {
        let slot: usize = usize::from(p);
        let Some(frozen) = self.frozen[slot].take() else {
            return Err(StoreError::NotFrozen(p));
        };
        let live: &mut DeltaMap = &mut self.live[slot];
        for (id, channel) in frozen.delta.iter() {
            // A channel committed after the freeze is newer than the
            // frozen one and must not be replaced.
            if !live.contains_key(id) {
                live.insert(*id, channel.clone());
            }
        }
        self.live_bytes[slot] = delta_map_bytes(live);
        self.frozen_bytes[slot] = 0;
        Ok(())
    }

    /// Publish a finished merge: rewrite the manifest, swap in the new
    /// base, drop the frozen delta and unlink the old generation.
    pub fn publish(&mut self, done: MergeDone) -> StoreResult<()> {
        let slot: usize = usize::from(done.partition);
        let old: u64 = self.manifest.partitions[slot].generation;
        if done.generation != old + 1 {
            return Err(StoreError::StaleMerge(
                done.partition,
                done.generation,
            ));
        }
        if self.frozen[slot].is_none() {
            return Err(StoreError::NotFrozen(done.partition));
        }
        self.manifest.partitions[slot] = PartitionRef {
            generation: done.generation,
            wal_cut: done.wal_cut,
        };
        manifest::write(&self.dir, &self.manifest)?;
        self.bases[slot] = Arc::new(done.base);
        self.frozen[slot] = None;
        self.frozen_bytes[slot] = 0;
        if old != 0 {
            remove_generation(&self.dir, done.partition, old)?;
        }
        Ok(())
    }

    /// Persist the manifest: schedule cursors, leases and the lease
    /// token counter, then compute and truncate the WAL tail.
    ///
    /// `wal_start` is one past the smaller of the lowest partition
    /// `wal_cut` and the last LSN: every entry below it is either
    /// merged into some base or older than the last group, so no
    /// partition needs it.
    pub fn checkpoint(
        &mut self,
        tiers: Vec<TierCursor>,
        due: TierCursor,
        leases: Vec<(ChannelId, u8, u32, u64)>,
        next_lease_token: u64,
    ) -> StoreResult<()> {
        let last_lsn: u64 = self.checkpoint_lsn()?;
        self.checkpoint_at(last_lsn, tiers, due, leases, next_lease_token)
    }

    /// Make every commit durable and return the last LSN: the point a
    /// checkpoint captured now describes.
    pub fn checkpoint_lsn(&mut self) -> StoreResult<u64> {
        // A Deferred commit may still be in the kernel's page cache;
        // checkpointing computes cuts from its LSN, so make it durable
        // before the manifest refers to it.
        self.sync_pending()?;
        Ok(self.wal.next_lsn().saturating_sub(1))
    }

    /// [`Store::checkpoint`] for schedule cursors and leases captured
    /// at *last_lsn* (from [`Store::checkpoint_lsn`]), possibly with
    /// later commits since. The manifest's `sched_lsn` is *last_lsn*
    /// and the WAL is kept from at most `last_lsn + 1`, so a restart
    /// replays every schedule and lease change made after the capture.
    pub fn checkpoint_at(
        &mut self,
        last_lsn: u64,
        tiers: Vec<TierCursor>,
        due: TierCursor,
        leases: Vec<(ChannelId, u8, u32, u64)>,
        next_lease_token: u64,
    ) -> StoreResult<()> {
        self.sync_pending()?;
        // A partition with no live or frozen changes has every one of
        // its entries in its base, so its cut moves up to the last LSN.
        // Without this a partition that never changes (and so is never
        // merged) would hold `wal_start` at its old cut for ever and
        // the WAL could never be truncated.
        for (slot, partition) in self.manifest.partitions.iter_mut().enumerate()
        {
            if self.live[slot].is_empty() && self.frozen[slot].is_none() {
                partition.wal_cut = partition.wal_cut.max(last_lsn);
            }
        }
        let min_cut: u64 = self
            .manifest
            .partitions
            .iter()
            .map(|partition| partition.wal_cut)
            .min()
            .unwrap_or(0);
        let wal_start: u64 = min_cut.min(last_lsn) + 1;
        self.manifest.tiers = tiers;
        self.manifest.due = due;
        self.manifest.leases = leases;
        self.manifest.next_lease_token = next_lease_token;
        self.manifest.wal_start = wal_start;
        self.manifest.sched_lsn = last_lsn;
        self.next_lease_token = self.next_lease_token.max(next_lease_token);
        manifest::write(&self.dir, &self.manifest)?;
        self.wal.truncate_before(wal_start)?;
        Ok(())
    }

    /// The first LSN the WAL must still hold, as last checkpointed.
    pub fn wal_start(&self) -> u64 {
        self.manifest.wal_start
    }

    /// The next lease token, after `max(manifest, highest replayed + 1)`.
    pub fn next_lease_token(&self) -> u64 {
        self.next_lease_token
    }

    /// Take the replayed `Sched` entries, for the schedule layer
    /// (Task 10). Empties the list.
    pub fn take_replayed_schedule(&mut self) -> Vec<(u64, Entry)> {
        std::mem::take(&mut self.replayed)
    }

    /// Take the durable lease table rebuilt from the manifest and the
    /// replayed WAL entries (Task 11), leaving an empty table seeded
    /// with the current token counter.
    pub fn take_leases(&mut self) -> Leases {
        std::mem::replace(&mut self.leases, Leases::new(self.next_lease_token))
    }

    /// An estimate of the delta's memory use: for every delta entry, a
    /// key, a record, its encoded blobs and a fixed overhead.
    ///
    /// Kept up to date on every change: O(partitions), not O(delta).
    pub fn delta_bytes(&self) -> u64 {
        self.live_bytes.iter().sum::<u64>()
            + self.frozen_bytes.iter().sum::<u64>()
    }

    /// [`Store::delta_bytes`] recomputed by walking every delta entry.
    #[cfg(test)]
    fn delta_bytes_recount(&self) -> u64 {
        let mut total: u64 = 0;
        for delta in &self.live {
            total += delta_map_bytes(delta);
        }
        for frozen in self.frozen.iter().flatten() {
            total += delta_map_bytes(&frozen.delta);
        }
        total
    }

    /// The WAL's in-memory size: the bytes over every segment file,
    /// tracked as groups are appended and segments truncated.
    pub fn wal_bytes(&self) -> u64 {
        self.wal.size_bytes()
    }
}

/// The estimated bytes of one delta entry: key, record, encoded blobs,
/// a fixed overhead and a per-blob-field overhead.
#[doc(hidden)]
pub fn channel_bytes(channel: &Channel) -> u64 {
    let blobs: u64 = channel.blobs.encoded_len() as u64
        + channel.blobs.len() as u64 * BLOB_FIELD_OVERHEAD;
    KEY_LEN + RECORD_LEN as u64 + blobs + ENTRY_OVERHEAD
}

/// The estimated bytes of one delta map.
fn delta_map_bytes(delta: &DeltaMap) -> u64 {
    delta.values().map(channel_bytes).sum()
}

/// Delete a leftover import spool: a crash mid-import means the whole
/// import is started again.
fn remove_import_dir(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir.join("import")) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

/// Delete every generation file newer than the manifest's published
/// one and every `.tmp` file, so a merge interrupted before its
/// `publish` is rolled back to the old generation.
fn remove_unpublished(dir: &Path, manifest: &Manifest) -> io::Result<()> {
    remove_tmp_files(dir)?;
    for entry in fs::read_dir(dir)? {
        let entry: fs::DirEntry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name: String = entry.file_name().to_string_lossy().into_owned();
        let Some(hex) = name.strip_prefix('p') else {
            continue;
        };
        let Ok(partition) = u8::from_str_radix(hex, 16) else {
            continue;
        };
        let published: u64 =
            manifest.partitions[usize::from(partition)].generation;
        for file in fs::read_dir(entry.path())? {
            let file: fs::DirEntry = file?;
            let file_name: String =
                file.file_name().to_string_lossy().into_owned();
            // A half-written generation from an interrupted merge.
            if file_name.ends_with(".tmp") {
                fs::remove_file(file.path())?;
                continue;
            }
            let Some((stem, generation)) = file_name.split_once('.') else {
                continue;
            };
            if !GENERATION_FILES.contains(&stem) {
                continue;
            }
            let Ok(generation) = generation.parse::<u64>() else {
                continue;
            };
            // Newer: never published. Older: a crash between the
            // manifest rewrite and the unlink in `publish`. Snapshots
            // hold their own hard links, so neither is needed.
            if generation != published {
                fs::remove_file(file.path())?;
            }
        }
    }
    Ok(())
}

/// Unlink the three generation files of partition `p`. A missing file
/// is not an error.
fn remove_generation(dir: &Path, p: u8, generation: u64) -> io::Result<()> {
    let part: PathBuf = dir.join(format!("p{p:02x}"));
    for name in GENERATION_FILES {
        let path: PathBuf = part.join(format!("{name}.{generation:08}"));
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::base::write_generation;
    use crate::manifest;
    use crate::record::State;
    use backlog_core::fileformat::HEADER_LEN;
    use backlog_core::pacing::{Pacer, WritePacing};
    use backlog_core::walseg::segment_firsts;

    fn pacer() -> Arc<Pacer> {
        Pacer::new(WritePacing::default())
    }

    fn cfg() -> StoreConfig {
        StoreConfig::default()
    }

    fn record(tier: u8, due: u32) -> Record {
        let mut flags: Flags = Flags::default();
        flags.insert(Flags::HAS_NEXT_DUE);
        Record {
            state: State::Scheduled,
            tier,
            next_due: due,
            flags,
            ..Record::default()
        }
    }

    fn put(id: ChannelId, tier: u8, due: u32) -> Entry {
        Entry::Put {
            id,
            rec: record(tier, due),
        }
    }

    fn recount(store: &Store, ids: &[ChannelId]) -> Counts {
        let mut counts: Counts = Counts::default();
        for id in ids {
            let channel: Channel = store.get(*id).expect("channel is present");
            counts.add(&channel.rec);
        }
        counts
    }

    #[test]
    fn commit_get_after_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = (1u128..=200).map(ChannelId).collect();
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            assert_eq!(*store.counts(), Counts::default());
            let entries: Vec<Entry> =
                ids.iter().map(|id| put(*id, 1, 1_000)).collect();
            store.commit(entries).unwrap();
            assert_eq!(store.commit(vec![put(ids[0], 2, 2_000)]).unwrap(), 2);
            assert_eq!(store.get(ids[0]).unwrap().rec.tier, 2);
            assert_eq!(store.get(ids[1]).unwrap().rec.tier, 1);
            store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
        }
        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(store.get(ids[0]).unwrap().rec.tier, 2);
        assert_eq!(store.get(ids[0]).unwrap().rec.next_due, 2_000);
        assert_eq!(store.get(ids[1]).unwrap().rec.tier, 1);
        assert!(store.get(ChannelId(999_999)).is_none());
        assert_eq!(*store.counts(), recount(&store, &ids));
    }

    #[test]
    fn merge_then_restart_counts_exact() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = (1u128..=50_000).map(ChannelId).collect();
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            for (index, chunk) in ids.chunks(100).enumerate() {
                let entries: Vec<Entry> = chunk
                    .iter()
                    .map(|id| put(*id, (index % 5) as u8, 1_000))
                    .collect();
                store.commit(entries).unwrap();
            }
            let dirty: Vec<u8> = store.dirty_partitions();
            assert!(!dirty.is_empty());
            for &p in &dirty[..dirty.len() / 2] {
                let job: MergeJob = store.freeze(p).unwrap();
                let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
                store.publish(done).unwrap();
            }
            assert_eq!(*store.counts(), recount(&store, &ids));
            store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
        }
        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        for id in &ids {
            assert!(store.get(*id).is_some(), "{id} was lost");
        }
        assert_eq!(*store.counts(), recount(&store, &ids));
    }

    #[test]
    fn kill_during_merge_recovers() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = (1u128..=300).map(ChannelId).collect();
        let p: u8 = ids[0].partition();
        let in_partition: Vec<ChannelId> = ids
            .iter()
            .copied()
            .filter(|id| id.partition() == p)
            .collect();
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            let entries: Vec<Entry> =
                in_partition.iter().map(|id| put(*id, 3, 5_000)).collect();
            assert!(!entries.is_empty());
            store.commit(entries).unwrap();
            let job: MergeJob = store.freeze(p).unwrap();
            // Write the new generation, but "crash" before publish.
            let _done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        }
        let unpublished: PathBuf =
            d.path().join(format!("p{p:02x}")).join("ids.00000001");
        assert!(unpublished.exists(), "the merge wrote no generation");

        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert!(
            !unpublished.exists(),
            "an unpublished generation survived a restart"
        );
        for id in &in_partition {
            let channel: Channel = store.get(*id).expect("channel is present");
            assert_eq!(channel.rec.tier, 3);
        }
        assert_eq!(*store.counts(), recount(&store, &in_partition));
    }

    /// Two distinct IDs in the same partition, and that partition.
    fn same_partition_pair() -> (ChannelId, ChannelId, u8) {
        let first: ChannelId = ChannelId(1);
        let p: u8 = first.partition();
        let second: ChannelId = (2u128..)
            .map(ChannelId)
            .find(|id| id.partition() == p)
            .expect("one id of 256 shares the partition");
        (first, second, p)
    }

    #[test]
    fn get_reads_frozen_delta_during_merge() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let (frozen_id, touched_id, p) = same_partition_pair();
        store.commit(vec![put(frozen_id, 1, 10)]).unwrap();
        store.commit(vec![put(touched_id, 2, 20)]).unwrap();

        let job: MergeJob = store.freeze(p).unwrap();
        assert_eq!(store.get(frozen_id).unwrap().rec.tier, 1);
        assert_eq!(store.get(touched_id).unwrap().rec.tier, 2);

        // New commits go to a fresh live delta and win over the frozen
        // one, while untouched channels keep reading from the frozen
        // delta.
        store.commit(vec![put(touched_id, 4, 40)]).unwrap();
        assert_eq!(store.get(touched_id).unwrap().rec.tier, 4);
        assert_eq!(store.get(frozen_id).unwrap().rec.tier, 1);

        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        assert_eq!(store.get(touched_id).unwrap().rec.tier, 4);
        assert_eq!(store.get(frozen_id).unwrap().rec.tier, 1);
        assert_eq!(store.dirty_partitions(), vec![p]);
    }

    #[test]
    fn blob_entry_updates_one_field() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let id: ChannelId = ChannelId(7);
        store.commit(vec![put(id, 1, 10)]).unwrap();
        store
            .commit(vec![
                Entry::Blob {
                    id,
                    field: BlobField::Note,
                    value: Some("hello".to_string()),
                },
                Entry::Blob {
                    id,
                    field: BlobField::Handle,
                    value: Some("someone".to_string()),
                },
            ])
            .unwrap();
        let channel: Channel = store.get(id).unwrap();
        assert_eq!(channel.blobs.get(BlobField::Note), Some("hello"));
        assert_eq!(channel.blobs.get(BlobField::Handle), Some("someone"));
        assert!(channel.rec.flags.contains(Flags::HAS_BLOBS));

        // Clearing one field keeps the other and the flag.
        store
            .commit(vec![Entry::Blob {
                id,
                field: BlobField::Note,
                value: None,
            }])
            .unwrap();
        let channel: Channel = store.get(id).unwrap();
        assert_eq!(channel.blobs.get(BlobField::Note), None);
        assert_eq!(channel.blobs.get(BlobField::Handle), Some("someone"));
        assert!(channel.rec.flags.contains(Flags::HAS_BLOBS));

        // A Put replaces the record but keeps the blobs.
        store.commit(vec![put(id, 3, 30)]).unwrap();
        let channel: Channel = store.get(id).unwrap();
        assert_eq!(channel.rec.tier, 3);
        assert_eq!(channel.blobs.get(BlobField::Handle), Some("someone"));
        assert!(channel.rec.flags.contains(Flags::HAS_BLOBS));

        // Clearing the last field clears the flag.
        store
            .commit(vec![Entry::Blob {
                id,
                field: BlobField::Handle,
                value: None,
            }])
            .unwrap();
        let channel: Channel = store.get(id).unwrap();
        assert!(channel.blobs.is_empty());
        assert!(!channel.rec.flags.contains(Flags::HAS_BLOBS));
    }

    #[test]
    fn freeze_twice_is_error() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let id: ChannelId = ChannelId(5);
        let p: u8 = id.partition();
        store.commit(vec![put(id, 1, 10)]).unwrap();

        let job: MergeJob = store.freeze(p).unwrap();
        let err: StoreError = store
            .freeze(p)
            .expect_err("a frozen partition was frozen again");
        assert!(matches!(err, StoreError::AlreadyFrozen(_)), "{err:?}");

        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        assert!(store.freeze(p).is_ok(), "freeze after publish failed");
    }

    #[test]
    fn replay_skips_merged_entries() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let id: ChannelId = ChannelId(31);
        let p: u8 = id.partition();

        // A published generation holding tier 2, with wal_cut 5.
        write_generation(
            d.path(),
            p,
            1,
            5,
            std::iter::once((id, record(2, 20), None)),
            &pacer(),
        )
        .unwrap();
        // A WAL group at LSN 1 that would set tier 9. It is at or below
        // the partition's wal_cut, so opening must skip it.
        {
            let mut wal: Wal =
                Wal::open_with(&d.path().join("wal"), u64::MAX).unwrap();
            wal.append(&[put(id, 9, 90)]).unwrap();
            wal.sync().unwrap();
        }
        let mut manifest: Manifest = Manifest::empty(0);
        manifest.partitions[usize::from(p)] = PartitionRef {
            generation: 1,
            wal_cut: 5,
        };
        manifest.wal_start = 0;
        manifest::write(d.path(), &manifest).unwrap();

        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        let channel: Channel = store.get(id).unwrap();
        assert_eq!(
            channel.rec.tier, 2,
            "a merged WAL entry was replayed on top of the base"
        );
        assert_eq!(store.counts().by_state[State::Scheduled as usize], 1);
    }

    #[test]
    fn checkpoint_truncates_wal() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let wal_dir: PathBuf = d.path().join("wal");
        {
            // One segment per group, so truncation is observable.
            let mut wal: Wal =
                Wal::open_with(&wal_dir, HEADER_LEN as u64 + 1).unwrap();
            for index in 0..5u128 {
                wal.append(&[put(ChannelId(index + 1), 1, 10)]).unwrap();
            }
            wal.sync().unwrap();
        }
        // Pretend every partition was merged at LSN 5.
        let mut manifest: Manifest = Manifest::empty(0);
        for partition in &mut manifest.partitions {
            partition.wal_cut = 5;
        }
        manifest.wal_start = 0;
        manifest::write(d.path(), &manifest).unwrap();

        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(segment_firsts(&wal_dir).unwrap(), vec![1, 2, 3, 4, 5]);
        store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
        assert_eq!(store.wal_start(), 6);
        assert_eq!(
            segment_firsts(&wal_dir).unwrap(),
            vec![5],
            "segments below wal_start survived the checkpoint"
        );
    }

    #[test]
    fn checkpoint_advances_clean_partitions() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let wal_dir: PathBuf = d.path().join("wal");
        let small: StoreConfig = StoreConfig {
            wal_segment_bytes: HEADER_LEN as u64 + 1,
            ..cfg()
        };
        let (a, b, p) = same_partition_pair();
        let mut store: Store = Store::open(d.path(), &small).unwrap();
        for _ in 0..3 {
            store.commit(vec![put(a, 1, 10), put(b, 1, 10)]).unwrap();
        }
        // Only partition `p` ever changed; merge it, then checkpoint.
        // Every other partition is clean and must not pin wal_start.
        let job: MergeJob = store.freeze(p).unwrap();
        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
        assert_eq!(store.wal_start(), 4);
        assert_eq!(segment_firsts(&wal_dir).unwrap(), vec![3]);
        // A dirty partition still holds wal_start at its own cut.
        store.commit(vec![put(a, 2, 20)]).unwrap();
        store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
        assert_eq!(store.wal_start(), 4);
        drop(store);
        let store: Store = Store::open(d.path(), &small).unwrap();
        assert_eq!(store.get(a).unwrap().rec.tier, 2);
        assert_eq!(store.get(b).unwrap().rec.tier, 1);
    }

    #[test]
    fn open_removes_stale_generations_and_tmp_files() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let (a, _, p) = same_partition_pair();
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            for tier in 1..=2u8 {
                store.commit(vec![put(a, tier, 10)]).unwrap();
                let job: MergeJob = store.freeze(p).unwrap();
                let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
                store.publish(done).unwrap();
            }
        }
        let part: PathBuf = d.path().join(format!("p{p:02x}"));
        // A crash between the manifest rewrite and the unlink leaves the
        // old generation; an interrupted merge leaves a temp file.
        let stale: PathBuf = part.join("ids.00000001");
        std::fs::write(&stale, b"stale").unwrap();
        let tmp: PathBuf = part.join("recs.00000003.tmp");
        std::fs::write(&tmp, b"partial").unwrap();
        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert!(!stale.exists(), "an old generation survived open");
        assert!(!tmp.exists(), "a temp file survived open");
        assert!(part.join("ids.00000002").exists());
        assert_eq!(store.get(a).unwrap().rec.tier, 2);
    }

    #[test]
    fn checkpointed_schedule_entries_are_not_replayed() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let sched = |id: u128, seq: u32| Entry::Sched {
            tier: 0,
            id: ChannelId(id),
            due: 100,
            seq,
        };
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            // A dirty partition keeps wal_start low, so the WAL still
            // holds the first entry after the checkpoint.
            store.commit(vec![put(ChannelId(5), 1, 10)]).unwrap();
            store.commit(vec![sched(1, 1)]).unwrap();
            store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
            store.commit(vec![sched(2, 1)]).unwrap();
        }
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let replayed: Vec<(u64, Entry)> = store.take_replayed_schedule();
        assert_eq!(replayed.len(), 1, "{replayed:?}");
        assert!(matches!(
            replayed[0].1,
            Entry::Sched {
                id: ChannelId(2),
                ..
            }
        ));
    }

    #[test]
    fn replayed_schedule_entries_are_exposed() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let id: ChannelId = ChannelId(77);
        let sched = Entry::Sched {
            tier: 1,
            id,
            due: 100,
            seq: 3,
        };
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            store
                .commit(vec![
                    sched.clone(),
                    Entry::LeaseGrant {
                        id,
                        tier: 1,
                        deadline: 200,
                        token: 9,
                    },
                    Entry::LeaseEnd { id },
                ])
                .unwrap();
        }
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        // Only schedule entries are handed to the schedule layer.
        let replayed: Vec<(u64, Entry)> = store.take_replayed_schedule();
        assert_eq!(replayed.len(), 1, "{replayed:?}");
        assert_eq!(replayed[0].1, sched);
        assert!(replayed.iter().all(|(lsn, _)| *lsn == 1));
        assert!(
            store.take_replayed_schedule().is_empty(),
            "the replay list was not emptied"
        );
        // The grant and end were folded into the lease table instead.
        let leases: Leases = store.take_leases();
        assert!(!leases.is_leased(id));
        assert!(leases.snapshot().is_empty());
        assert_eq!(leases.next_token(), 10, "the token counter did not move");
        assert_eq!(store.next_lease_token(), 10);
    }

    #[test]
    fn replayed_leases_are_restored() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let id: ChannelId = ChannelId(78);
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            // An old checkpoint holds one lease; a later grant touches
            // the other and bumps the counter past the manifest.
            store.checkpoint(vec![], Default::default(), vec![(id, 0, 500, 3)], 4).unwrap();
            store
                .commit(vec![Entry::LeaseGrant {
                    id: ChannelId(79),
                    tier: 2,
                    deadline: 900,
                    token: 12,
                }])
                .unwrap();
            // Keep the partition dirty so the WAL entry survives.
            store.commit(vec![put(ChannelId(5), 1, 10)]).unwrap();
        }
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let leases: Leases = store.take_leases();
        assert_eq!(leases.holder(id), Some(3));
        assert_eq!(
            leases.holder(ChannelId(79)),
            Some(12),
            "a WAL grant was not replayed"
        );
        assert_eq!(leases.next_token(), 13);
        assert_eq!(store.next_lease_token(), 13);
    }

    #[test]
    fn next_lease_token_survives_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let id: ChannelId = ChannelId(88);
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            store.checkpoint(vec![], Default::default(), vec![], 3).unwrap();
            // A grant after the last checkpoint: the manifest lags the
            // WAL, so the highest replayed token wins.
            store
                .commit(vec![Entry::LeaseGrant {
                    id,
                    tier: 0,
                    deadline: 300,
                    token: 7,
                }])
                .unwrap();
        }
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(store.next_lease_token(), 8);

        store
            .commit(vec![Entry::LeaseGrant {
                id,
                tier: 0,
                deadline: 400,
                token: 12,
            }])
            .unwrap();
        store
            .checkpoint(vec![], Default::default(), vec![(id, 0, 400, 12)], 13)
            .unwrap();
        drop(store);

        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(store.next_lease_token(), 13);
    }

    #[test]
    fn delta_bytes_grows_and_clears_on_merge() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(store.delta_bytes(), 0);
        let id: ChannelId = ChannelId(3);
        store.commit(vec![put(id, 1, 10)]).unwrap();
        let before: u64 = store.delta_bytes();
        assert!(before >= RECORD_LEN as u64 + KEY_LEN);
        let job: MergeJob = store.freeze(id.partition()).unwrap();
        // The frozen delta still counts while the merge is in flight.
        assert_eq!(store.delta_bytes(), before);
        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        assert_eq!(store.delta_bytes(), 0);
    }

    /// The running per-partition estimate always equals a full recount,
    /// through puts, blob sets and removals, a freeze, a publish and a
    /// reopen (WAL replay).
    #[test]
    fn delta_bytes_matches_recount() {
        use crate::blobs::BlobField;

        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut rng: fastrand::Rng = fastrand::Rng::with_seed(7);
        let note = |id: ChannelId, text: Option<String>| Entry::Blob {
            id,
            field: BlobField::Note,
            value: text,
        };
        let mut frozen_job: Option<MergeJob> = None;
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            for step in 0..2_000u32 {
                let id: ChannelId = ChannelId(u128::from(rng.u32(0..300)));
                let entry: Entry = match rng.u8(0..3) {
                    0 => put(id, 1, step),
                    1 => note(id, Some("n".repeat(rng.usize(1..200)))),
                    _ => note(id, None),
                };
                store.commit(vec![entry]).unwrap();
                if step == 1_000 {
                    frozen_job = Some(store.freeze(id.partition()).unwrap());
                }
                // A failed merge: freeze, change the partition, unfreeze.
                if step % 300 == 150 {
                    let q: u8 = id.partition();
                    if let Ok(job) = store.freeze(q) {
                        store.commit(vec![put(id, 3, step)]).unwrap();
                        store.unfreeze(q).unwrap();
                        drop(job);
                    }
                }
                assert_eq!(
                    store.delta_bytes(),
                    store.delta_bytes_recount(),
                    "step {step}"
                );
            }
            let job: MergeJob = frozen_job.take().unwrap();
            let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
            store.publish(done).unwrap();
            assert_eq!(store.delta_bytes(), store.delta_bytes_recount());
        }
        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert!(store.delta_bytes() > 0);
        assert_eq!(store.delta_bytes(), store.delta_bytes_recount());
    }

    #[test]
    fn scan_view_sees_frozen_delta() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let (frozen_id, other_id, p) = same_partition_pair();
        store.commit(vec![put(frozen_id, 1, 10)]).unwrap();
        store.commit(vec![put(other_id, 2, 20)]).unwrap();

        let job: MergeJob = store.freeze(p).unwrap();
        let view: ScanView = store.scan_view();
        assert_eq!(view.get(frozen_id).unwrap().rec.tier, 1);
        assert_eq!(view.get(other_id).unwrap().rec.tier, 2);

        // A commit after the view was taken updates the store but not
        // this view, which still reads the frozen generation.
        store.commit(vec![put(frozen_id, 7, 70)]).unwrap();
        assert_eq!(view.get(frozen_id).unwrap().rec.tier, 1);
        assert_eq!(store.get(frozen_id).unwrap().rec.tier, 7);

        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        assert_eq!(view.get(frozen_id).unwrap().rec.tier, 1);
    }

    #[test]
    fn scan_view_iterates_in_id_order() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        // Three IDs in one partition, split across a frozen delta and
        // a live delta after the freeze.
        let p: u8 = ChannelId(10).partition();
        let mut members: Vec<ChannelId> = (0u128..)
            .map(ChannelId)
            .filter(|id| id.partition() == p)
            .take(3)
            .collect();
        members.sort();
        let base_id: ChannelId = members[0];
        let frozen_id: ChannelId = members[1];
        let live_id: ChannelId = members[2];
        store.commit(vec![put(base_id, 1, 10)]).unwrap();
        store.commit(vec![put(frozen_id, 2, 20)]).unwrap();
        let job: MergeJob = store.freeze(p).unwrap();
        store.commit(vec![put(live_id, 3, 30)]).unwrap();
        let view: ScanView = store.scan_view();

        let mut ids: Vec<ChannelId> = Vec::new();
        view.for_each_in_partition(usize::from(p), None, |id, _rec, _| {
            ids.push(id);
            true
        });
        let mut expected: Vec<ChannelId> = vec![base_id, frozen_id, live_id];
        expected.sort();
        assert_eq!(ids, expected);
        // The frozen view still sees the pre-freeze record.
        assert_eq!(view.get(frozen_id).unwrap().rec.tier, 2);
        drop(job);
    }

    /// `n` distinct IDs in partition `p`, ascending.
    fn ids_in_partition(p: u8, n: usize) -> Vec<ChannelId> {
        (1u128..)
            .map(ChannelId)
            .filter(|id| id.partition() == p)
            .take(n)
            .collect()
    }

    fn resume(id: ChannelId, len: usize) -> Entry {
        Entry::Blob {
            id,
            field: BlobField::ListingResume,
            value: Some("r".repeat(len)),
        }
    }

    /// A deferred-sync store with `ids` committed (tier 1), every
    /// `blob_every`-th one with a 100 KiB listing_resume.
    fn store_with(
        dir: &Path,
        ids: &[ChannelId],
        blob_every: usize,
    ) -> Store {
        let mut store: Store = Store::open(dir, &cfg()).unwrap();
        store.set_sync_mode(SyncMode::Deferred);
        for chunk in ids.chunks(1_000) {
            let entries: Vec<Entry> =
                chunk.iter().map(|id| put(*id, 1, 10)).collect();
            store.commit(entries).unwrap();
        }
        for id in ids.iter().step_by(blob_every) {
            store.commit(vec![resume(*id, 100 * 1024)]).unwrap();
        }
        store
    }

    #[test]
    fn liveness_checks_read_no_blobs() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = ids_in_partition(3, 2_000);
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        store.set_sync_mode(SyncMode::Deferred);
        let entries: Vec<Entry> =
            ids.iter().map(|id| put(*id, 1, 10)).collect();
        store.commit(entries).unwrap();
        for id in &ids {
            store.commit(vec![resume(*id, 64)]).unwrap();
        }
        let job: MergeJob = store.freeze(3).unwrap();
        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        let view: ScanView = store.scan_view();
        for id in ids.iter().step_by(97) {
            let rec: Record = view.get(*id).expect("merged into the base").rec;
            assert!(!view.get(*id).unwrap().blobs.is_empty());
            crate::base::reset_lookup_probes();
            assert!(view.is_live(*id, rec.next_due, rec.sched_seq));
            assert!(!view.is_due(*id, rec.next_retry));
            let (_, steps) = crate::base::lookup_probes();
            assert_eq!(steps, 0, "blob entries stepped for {id}");
        }
    }

    #[test]
    fn taking_a_view_clones_nothing() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = (1u128..=10_000).map(ChannelId).collect();
        let store: Store = store_with(d.path(), &ids, 500);
        reset_channel_clones();
        let view: ScanView = store.scan_view();
        assert_eq!(channel_clones(), 0);
        drop(view);
    }

    #[test]
    fn put_without_a_view_clones_once() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = ids_in_partition(3, 5_000);
        let mut store: Store = store_with(d.path(), &ids, 500);
        reset_channel_clones();
        store.commit(vec![put(ids[2_500], 2, 20)]).unwrap();
        assert!(channel_clones() <= 1, "{}", channel_clones());
    }

    /// Average `Channel` clones per `Put` while a view is held across
    /// each write, over `rounds` writes to random existing IDs.
    fn clones_per_held_write(n: usize, rounds: usize) -> f64 {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let ids: Vec<ChannelId> = ids_in_partition(7, n);
        let mut store: Store = store_with(d.path(), &ids, 500);
        let mut rng: fastrand::Rng = fastrand::Rng::with_seed(11);
        let mut views: Vec<ScanView> = Vec::new();
        let blob_id: ChannelId = ids[0];
        let first: ScanView = store.scan_view();
        reset_channel_clones();
        for round in 0..rounds {
            views.push(store.scan_view());
            let id: ChannelId = if round == 0 {
                blob_id
            } else {
                ids[rng.usize(0..ids.len())]
            };
            store.commit(vec![put(id, 2, 20 + round as u32)]).unwrap();
        }
        let per_write: f64 = channel_clones() as f64 / rounds as f64;
        // The rewritten channel still shares its 100 KiB payload.
        let held: Channel = first.get(blob_id).unwrap();
        let now: Channel = store.get(blob_id).unwrap();
        assert_eq!(now.rec.tier, 2);
        assert_eq!(held.rec.tier, 1);
        assert_eq!(
            held.blobs.get(BlobField::ListingResume).unwrap().as_ptr(),
            now.blobs.get(BlobField::ListingResume).unwrap().as_ptr(),
        );
        per_write
    }

    #[test]
    fn retention_per_entry_is_bounded_and_independent_of_size() {
        let small: f64 = clones_per_held_write(50_000, 200);
        let large: f64 = clones_per_held_write(200_000, 200);
        for (n, per_write) in [(50_000, small), (200_000, large)] {
            let bound: f64 = (1 + depth_bound(n) * NODE_ENTRIES) as f64;
            assert!(per_write <= bound, "n={n}: {per_write} > {bound}");
        }
        assert!(large <= 2.0 * small.max(1.0), "{small} -> {large}");
    }

    #[test]
    fn scan_does_not_block_commit() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let first: ChannelId = ChannelId(1);
        let p: u8 = first.partition();
        // A large other partition: a write elsewhere must not touch it.
        let mut ids: Vec<ChannelId> =
            ids_in_partition(p.wrapping_add(1), 20_000);
        ids.push(first);
        let mut store: Store = store_with(d.path(), &ids, 1_000);
        let view: ScanView = store.scan_view();
        reset_channel_clones();
        store.commit(vec![put(first, 2, 20)]).unwrap();
        let bound: u64 = (1 + depth_bound(1) * NODE_ENTRIES) as u64;
        assert!(channel_clones() <= bound, "{}", channel_clones());
        assert_eq!(view.get(first).unwrap().rec.tier, 1);
        assert_eq!(store.get(first).unwrap().rec.tier, 2);
    }

    #[test]
    fn views_keep_their_point_in_time_across_writes_to_every_partition() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let ids: Vec<ChannelId> = (0..=255u8)
            .map(|p| ids_in_partition(p, 1)[0])
            .collect();
        let all = |tier: u8| -> Vec<Entry> {
            ids.iter().map(|id| put(*id, tier, 10)).collect()
        };
        store.commit(all(1)).unwrap();
        let v1: ScanView = store.scan_view();
        store.commit(all(2)).unwrap();
        let v2: ScanView = store.scan_view();
        store.commit(all(3)).unwrap();
        for id in &ids {
            assert_eq!(v1.get(*id).unwrap().rec.tier, 1);
            assert_eq!(v2.get(*id).unwrap().rec.tier, 2);
            assert_eq!(store.get(*id).unwrap().rec.tier, 3);
        }
    }

    #[test]
    fn view_does_not_see_an_in_place_record_update() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let ids: Vec<ChannelId> = ids_in_partition(5, 100);
        let entries: Vec<Entry> =
            ids.iter().map(|id| put(*id, 1, 10)).collect();
        store.commit(entries).unwrap();
        let view: ScanView = store.scan_view();
        // The channel is already in the live delta: the record-only
        // update path changes it in place.
        store.commit(vec![put(ids[50], 4, 40)]).unwrap();
        assert_eq!(view.get(ids[50]).unwrap().rec.tier, 1);
        assert_eq!(store.get(ids[50]).unwrap().rec.tier, 4);
    }

    #[test]
    fn unfreeze_under_a_held_view_keeps_live_wins_and_the_view() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let (a, b, p) = same_partition_pair();
        store.commit(vec![put(a, 1, 10), put(b, 1, 10)]).unwrap();
        let job: MergeJob = store.freeze(p).unwrap();
        store.commit(vec![put(a, 2, 20)]).unwrap();
        let view: ScanView = store.scan_view();
        store.unfreeze(p).unwrap();
        store.commit(vec![put(b, 3, 30)]).unwrap();
        assert_eq!(store.get(a).unwrap().rec.tier, 2);
        assert_eq!(store.get(b).unwrap().rec.tier, 3);
        assert_eq!(view.get(a).unwrap().rec.tier, 2);
        assert_eq!(view.get(b).unwrap().rec.tier, 1);
        assert_eq!(store.delta_bytes(), store.delta_bytes_recount());
        drop(job);
    }

    #[test]
    fn views_survive_freeze_and_publish() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let (a, b, p) = same_partition_pair();
        store.commit(vec![put(a, 1, 10), put(b, 1, 10)]).unwrap();
        let view: ScanView = store.scan_view();
        let job: MergeJob = store.freeze(p).unwrap();
        store.commit(vec![put(a, 5, 50)]).unwrap();
        let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
        store.publish(done).unwrap();
        assert_eq!(view.get(a).unwrap().rec.tier, 1);
        assert_eq!(view.get(b).unwrap().rec.tier, 1);
        assert_eq!(store.get(a).unwrap().rec.tier, 5);
    }

    #[test]
    fn merge_writes_exactly_the_frozen_delta_while_live_changes() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let (a, b, p) = same_partition_pair();
        let c: ChannelId = ids_in_partition(p, 3)
            .into_iter()
            .find(|id| *id != a && *id != b)
            .unwrap();
        {
            let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
            store.commit(vec![put(a, 1, 10), put(b, 1, 10)]).unwrap();
            let job: MergeJob = store.freeze(p).unwrap();
            store.commit(vec![put(a, 9, 90), put(c, 2, 20)]).unwrap();
            let done: MergeDone = crate::merge::run(job, &pacer()).unwrap();
            store.publish(done).unwrap();
            // The new generation holds a's frozen value, not the live one.
            let base: PartitionBase =
                PartitionBase::open(d.path(), p, 1).unwrap();
            assert_eq!(base.get(a).unwrap().0.tier, 1);
            assert!(base.get(c).is_none());
            store.checkpoint(vec![], Default::default(), vec![], 0).unwrap();
        }
        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(store.get(a).unwrap().rec.tier, 9);
        assert_eq!(store.get(b).unwrap().rec.tier, 1);
        assert_eq!(store.get(c).unwrap().rec.tier, 2);
    }

    #[test]
    fn deferred_commit_syncs_once_per_batch() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        store.set_sync_mode(SyncMode::Deferred);
        let ids: Vec<ChannelId> = (1u128..=5).map(ChannelId).collect();
        for id in &ids {
            store.commit(vec![put(*id, 1, 10)]).unwrap();
        }
        // Applied but not yet fsynced.
        assert!(store.get(ids[0]).is_some());
        assert_eq!(store.sync_count(), 0);
        store.sync_pending().unwrap();
        assert_eq!(store.sync_count(), 1, "a batch cost more than one fsync");
        // Nothing dirty, so another sync is a no-op.
        store.sync_pending().unwrap();
        assert_eq!(store.sync_count(), 1);

        // A read-only batch (no commit) leaves the WAL clean.
        store.sync_pending().unwrap();
        assert_eq!(store.sync_count(), 1);

        // Restart replays the deferred entries.
        drop(store);
        let store: Store = Store::open(d.path(), &cfg()).unwrap();
        assert_eq!(store.get(ids[0]).unwrap().rec.tier, 1);
        assert_eq!(store.get(ids[4]).unwrap().rec.tier, 1);
    }

    #[test]
    fn unfreeze_restores_live_and_keeps_later_changes() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut store: Store = Store::open(d.path(), &cfg()).unwrap();
        let (a, b, p) = same_partition_pair();
        store.commit(vec![put(a, 1, 10)]).unwrap();
        store.commit(vec![put(b, 1, 10)]).unwrap();
        let job: MergeJob = store.freeze(p).unwrap();
        assert_eq!(store.get(a).unwrap().rec.tier, 1);

        // A change committed while the merge runs is newer.
        store.commit(vec![put(a, 2, 20)]).unwrap();
        store.unfreeze(p).unwrap();

        assert_eq!(store.get(a).unwrap().rec.tier, 2);
        assert_eq!(store.get(b).unwrap().rec.tier, 1);
        assert_eq!(store.delta_bytes(), store.delta_bytes_recount());
        assert_eq!(store.dirty_partitions(), vec![p]);
        // A retry can freeze it again.
        let retry: MergeJob = store.freeze(p).unwrap();
        assert_eq!(retry.generation, job.generation);
    }
}
