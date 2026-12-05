//! One named queue: known set, lanes, leases and change log.
//!
//! A mutation that touches a lane is written to the lane file first,
//! then to the change log, then applied in memory, so a failed write
//! leaves memory unchanged and never strands a queued ID.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::base::{Base, list_generations, read_terminal, remove_generation};
use crate::checkpoint::{self, Checkpoint, LaneCkpt};
use crate::compaction::{CompactionJob, CompactionOutput};
use crate::fileformat::FormatError;
use crate::fsutil::remove_tmp_files;
use crate::known::KnownSet;
use crate::lane::{Lane, LaneId};
use crate::leases::Leases;
use crate::meta::{Meta, Reason, State};
use crate::pacing::WritePacing;
use crate::wal::{Record, Wal, WalError, replay};

#[derive(Debug, Clone, Copy)]
pub struct QueueParams {
    pub lease_default: Duration,
    pub pop_scan_limit: usize,
    pub compaction_interval: Duration,
    pub compaction_delta_entries: usize,
    pub compaction_pacing: WritePacing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForceOutcome {
    Added,
    Revived,
    ForcedPending,
}

impl ForceOutcome {
    pub fn name(&self) -> &'static str {
        match self {
            ForceOutcome::Added => "added",
            ForceOutcome::Revived => "revived",
            ForceOutcome::ForcedPending => "forced_pending",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PopItem {
    pub id: u64,
    pub force: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueueInfo {
    pub counts: [u64; 7],
    pub leased: u64,
    pub lane_main: u64,
    pub lane_priority: u64,
    pub base_entries: u64,
    pub delta_entries: u64,
    pub generation: u64,
}

/// Arguments of one `BACKLOG.REQUEUETOOOLD` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TooOldScanArgs {
    pub cursor: u64,
    pub count: usize,
    pub from_year: u16,
    pub include_unknown: bool,
    pub dry_run: bool,
}

/// What one `BACKLOG.REQUEUETOOOLD` call did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TooOldScan {
    pub next_cursor: u64,
    pub done: bool,
    pub scanned: u64,
    pub by_year: BTreeMap<Option<u16>, u64>,
}

/// Longest a single requeue call may hold the owner task.
pub const TOO_OLD_SCAN_BUDGET: Duration = Duration::from_millis(250);
/// Largest `count` a client may ask for.
pub const TOO_OLD_SCAN_MAX: usize = 1_000_000;
/// IDs scanned and written between budget checks.
const TOO_OLD_SCAN_CHUNK: usize = 1024;

#[derive(Debug, thiserror::Error)]
pub enum QueueError {
    #[error("bad state")]
    BadState,
    #[error(transparent)]
    Wal(#[from] WalError),
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// What is left to do after a compaction was installed. Blocking and
/// slow on a busy disk (it frees tens of GB), so it must not run on the
/// queue owner's task.
pub struct CompactionCleanup {
    /// The superseded generation's mapping; dropped (unmapped) first.
    old_base: Arc<Base>,
    base_dir: PathBuf,
    old_generation: u64,
    wal_dir: PathBuf,
    wal_cut: u64,
}

impl CompactionCleanup {
    /// Unmap and delete the old generation and the WAL segments below
    /// the compaction's cut. Both are attempted; the first error is
    /// returned.
    pub fn run(self) -> Result<(), QueueError> {
        drop(self.old_base);
        let base: Result<(), QueueError> = if self.old_generation != 0 {
            remove_generation(&self.base_dir, self.old_generation)
                .map_err(QueueError::from)
        } else {
            Ok(())
        };
        let wal: Result<(), QueueError> =
            crate::wal::truncate_dir_before(&self.wal_dir, self.wal_cut)
                .map_err(QueueError::from);
        base.and(wal)
    }
}

/// Marker file present while `backlog-server import` builds a queue.
pub const IMPORTING: &str = "IMPORTING";

fn refuse(msg: String) -> QueueError {
    QueueError::Io(io::Error::new(io::ErrorKind::InvalidData, msg))
}

/// Whether any change log segment holds at least one record.
fn has_records(wal_dir: &Path) -> io::Result<bool> {
    for first in crate::wal::segment_firsts(wal_dir)? {
        let p: PathBuf = crate::wal::segment_path(wal_dir, first);
        let len: u64 = std::fs::metadata(&p)?.len();
        if len > crate::fileformat::HEADER_LEN as u64 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Take an exclusive, non-blocking lock on `<dir>/LOCK`; held until
/// the returned file is dropped.
pub fn lock_dir(dir: &Path) -> io::Result<std::fs::File> {
    use std::os::fd::AsRawFd;
    let f: std::fs::File = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join("LOCK"))?;
    // SAFETY: flock on a valid open descriptor has no other effects.
    let rc: i32 =
        unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("queue directory {dir:?} is in use by another process"),
        ));
    }
    Ok(f)
}

/// WAL records per replay chunk whose base pages are prefetched
/// together.
pub(crate) const REPLAY_PREFETCH_CHUNK: usize = 65_536;

/// How often replay logs its progress.
const REPLAY_PROGRESS_EVERY: Duration = Duration::from_secs(10);

/// Ask the kernel for the base pages the records in *chunk* will look
/// up. Only distinct IDs that are not in the active delta can reach
/// the base. The lookup results are thrown away: this is purely a
/// read-ahead hint, so it cannot change what replay produces.
fn prefetch_chunk_pages(known: &KnownSet, chunk: &[(u64, Record)]) {
    let mut seen: std::collections::HashSet<u64> =
        std::collections::HashSet::new();
    let mut ids: Vec<u64> = Vec::new();
    for (_, r) in chunk {
        let id: u64 = match *r {
            Record::Put { id, .. } | Record::PutAppend { id, .. } => id,
            Record::Append { .. } => continue,
        };
        if !known.in_active(id) && seen.insert(id) {
            ids.push(id);
        }
    }
    if !ids.is_empty() {
        let _ = known.base().get_many(&ids);
    }
}

pub struct Queue {
    _lock: std::fs::File,
    dir: PathBuf,
    params: QueueParams,
    known: KnownSet,
    wal: Wal,
    main: Lane,
    priority: Lane,
    leases: Leases,
    replayed: usize,
    /// (generation, wal_cut) of the compaction in flight.
    compacting: Option<(u64, u64)>,
    last_compaction: Instant,
    /// Consecutive failed compactions, and when to try again.
    compaction_failures: u32,
    compaction_retry_at: Option<Instant>,
    /// Terminal pairs a compaction dropped because their ID is
    /// `too_old`; pruned from the live map in bounded steps.
    pending_prune: Vec<(u64, u32)>,
}

/// First wait after a failed compaction; doubles per failure.
const COMPACTION_RETRY_BASE: Duration = Duration::from_secs(60);
const COMPACTION_RETRY_MAX: Duration = Duration::from_secs(1800);

/// `now + lease`, saturating instead of panicking on overflow.
fn deadline(now: Instant, lease: Duration) -> Instant {
    now.checked_add(lease)
        .or_else(|| now.checked_add(Duration::from_secs(10 * 365 * 86_400)))
        .unwrap_or(now)
}

fn queued(force: bool) -> Meta {
    Meta::new(State::Queued, force, Reason::None)
}

impl Queue {
    /// Open (or create) the queue in *dir* and recover it: load the
    /// checkpointed generation, cut lanes back to the checkpoint and
    /// replay the change log.
    pub fn open(dir: &Path, params: QueueParams) -> Result<Queue, QueueError> {
        Queue::open_with(dir, params, Some(REPLAY_PREFETCH_CHUNK))
    }

    /// [`Queue::open`] with the WAL replay chunk size chosen by the
    /// caller. `None` applies records one by one with no prefetch, the
    /// way replay worked before prefetching; tests use it as the
    /// reference.
    pub(crate) fn open_with(
        dir: &Path,
        params: QueueParams,
        prefetch_chunk: Option<usize>,
    ) -> Result<Queue, QueueError> {
        std::fs::create_dir_all(dir)?;
        let lock: std::fs::File = lock_dir(dir)?;
        if dir.join(IMPORTING).exists() {
            return Err(refuse(format!(
                "{dir:?}: an import did not finish; empty the directory \
                 and run the import again"
            )));
        }
        let base_dir: PathBuf = dir.join("base");
        let wal_dir: PathBuf = dir.join("wal");
        let found: Option<Checkpoint> = checkpoint::read(dir)?;
        let generations: Vec<u64> = list_generations(&base_dir)?;
        // Without a checkpoint, a base generation is only legitimate as
        // the leftover of a compaction, which needs logged records. A
        // base with an empty log is an unfinished import or a restore
        // missing its CHECKPOINT: refuse instead of deleting it.
        if found.is_none() && !generations.is_empty() && !has_records(&wal_dir)?
        {
            return Err(refuse(format!(
                "{dir:?} holds base generations {generations:?} but no \
                 CHECKPOINT and no change log; refusing to discard them"
            )));
        }
        remove_tmp_files(dir)?;
        let c: Checkpoint = found.unwrap_or_default();
        for g in generations {
            if g != c.generation {
                tracing::warn!(
                    queue_dir = %dir.display(),
                    generation = g,
                    "removing base generation the checkpoint does not name"
                );
                remove_generation(&base_dir, g)?;
            }
        }
        let base: Arc<Base> = Arc::new(Base::open(&base_dir, c.generation)?);
        let terminal: HashMap<u64, u32> =
            read_terminal(&base_dir, c.generation)?;
        let main: Lane = Lane::open(
            &dir.join("lanes/main"),
            Some(c.main.tail),
            c.main.resume,
        )?;
        let priority: Lane = Lane::open(
            &dir.join("lanes/priority"),
            Some(c.priority.tail),
            c.priority.resume,
        )?;
        let wal: Wal = Wal::open(&wal_dir)?;
        let mut q: Queue = Queue {
            _lock: lock,
            dir: dir.to_path_buf(),
            params,
            known: KnownSet::new(base, terminal),
            wal,
            main,
            priority,
            leases: Leases::default(),
            replayed: 0,
            compacting: None,
            last_compaction: Instant::now(),
            compaction_failures: 0,
            compaction_retry_at: None,
            pending_prune: Vec::new(),
        };
        let records: Vec<(u64, Record)> = replay(&wal_dir, c.replay_from_lsn)?;
        q.replayed = records.len();
        q.apply_records(&records, c.lanes_as_of_lsn, prefetch_chunk)?;
        Ok(q)
    }

    /// Apply replayed WAL records in order. With *prefetch_chunk*, the
    /// base pages that each chunk's records will look up are requested
    /// from the kernel first, so the reads run in parallel instead of
    /// one page fault at a time. The prefetch changes nothing else:
    /// records are applied exactly as without it.
    fn apply_records(
        &mut self,
        records: &[(u64, Record)],
        lanes_as_of_lsn: u64,
        prefetch_chunk: Option<usize>,
    ) -> Result<(), QueueError> {
        let chunk: usize = prefetch_chunk.unwrap_or(records.len()).max(1);
        let started: Instant = Instant::now();
        let mut last_log: Instant = started;
        let mut applied: usize = 0;
        for part in records.chunks(chunk) {
            if prefetch_chunk.is_some() {
                prefetch_chunk_pages(&self.known, part);
            }
            for (lsn, r) in part {
                self.apply_record(*lsn, r, lanes_as_of_lsn)?;
            }
            applied += part.len();
            if last_log.elapsed() >= REPLAY_PROGRESS_EVERY {
                last_log = Instant::now();
                tracing::info!(
                    queue_dir = %self.dir.display(),
                    applied,
                    total = records.len(),
                    elapsed_secs = started.elapsed().as_secs_f64(),
                    "replay progress"
                );
            }
        }
        Ok(())
    }

    fn apply_record(
        &mut self,
        lsn: u64,
        r: &Record,
        lanes_as_of_lsn: u64,
    ) -> Result<(), QueueError> {
        let in_lane: bool = lsn < lanes_as_of_lsn;
        match *r {
            Record::Put { id, meta, ts } => self.known.put(id, meta, ts),
            Record::Append { lane, id } => {
                if !in_lane {
                    self.lane_mut(lane).append(id)?;
                }
            }
            Record::PutAppend { id, meta, ts, lane } => {
                self.known.put(id, meta, ts);
                if !in_lane {
                    self.lane_mut(lane).append(id)?;
                }
            }
        }
        Ok(())
    }

    /// Records replayed by the last [`Queue::open`].
    pub fn replayed(&self) -> usize {
        self.replayed
    }

    /// Make everything durable and record where recovery starts, then
    /// drop lane segments that are wholly consumed.
    pub fn write_checkpoint(&mut self) -> Result<(), QueueError> {
        self.sync()?;
        let main_resume: u64 = self.resume_cursor(LaneId::Main);
        let prio_resume: u64 = self.resume_cursor(LaneId::Priority);
        let c: Checkpoint = Checkpoint {
            generation: self.known.base().info().generation,
            replay_from_lsn: self.known.base().info().wal_cut,
            lanes_as_of_lsn: self.wal.next_lsn(),
            main: LaneCkpt {
                tail: self.main.tail(),
                resume: main_resume,
            },
            priority: LaneCkpt {
                tail: self.priority.tail(),
                resume: prio_resume,
            },
            ..Checkpoint::default()
        };
        checkpoint::write(&self.dir, &c)?;
        self.main.release_before(main_resume)?;
        self.priority.release_before(prio_resume)?;
        Ok(())
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn params(&self) -> &QueueParams {
        &self.params
    }

    fn lane_mut(&mut self, lane: LaneId) -> &mut Lane {
        match lane {
            LaneId::Main => &mut self.main,
            LaneId::Priority => &mut self.priority,
        }
    }

    fn lane(&self, lane: LaneId) -> &Lane {
        match lane {
            LaneId::Main => &self.main,
            LaneId::Priority => &self.priority,
        }
    }

    /// Log and apply a meta change.
    fn put(&mut self, id: u64, meta: Meta, ts: u32) -> Result<(), QueueError> {
        self.wal.append(&Record::Put { id, meta, ts })?;
        self.known.put(id, meta, ts);
        Ok(())
    }

    /// Log and apply a meta change plus a lane append, atomically.
    ///
    /// The lane entry is written first: if the log write then fails,
    /// the entry is a harmless stale one (POP skips IDs that are not
    /// queued). The other order could leave a logged `queued` ID that
    /// no lane holds, which POP would never return.
    fn put_append(
        &mut self,
        id: u64,
        meta: Meta,
        ts: u32,
        lane: LaneId,
    ) -> Result<(), QueueError> {
        self.lane_mut(lane).append(id)?;
        self.wal.append(&Record::PutAppend { id, meta, ts, lane })?;
        self.known.put(id, meta, ts);
        Ok(())
    }

    pub fn meta(&self, id: u64) -> Option<Meta> {
        self.known.get(id)
    }

    pub fn state(&self, id: u64) -> Option<State> {
        self.known.get(id).map(|m| m.state())
    }

    /// [`Queue::state`] for many IDs, looked up as one batch so the
    /// base's disk reads for the batch run in parallel.
    pub fn states(&self, ids: &[u64]) -> Vec<Option<State>> {
        self.known
            .get_many(ids)
            .into_iter()
            .map(|m| m.map(|m| m.state()))
            .collect()
    }

    /// Queue a new ID; false if it is already known in any state.
    pub fn add(&mut self, id: u64, ts: u32) -> Result<bool, QueueError> {
        self.add_to(id, ts, LaneId::Main)
    }

    /// Queue an unknown *id* at the back of *lane*. Known IDs, in any
    /// state, are left where they are.
    ///
    /// :returns: true when *id* was new.
    pub fn add_to(
        &mut self,
        id: u64,
        ts: u32,
        lane: LaneId,
    ) -> Result<bool, QueueError> {
        if self.known.get(id).is_some() {
            return Ok(false);
        }
        self.put_append(id, queued(false), ts, lane)?;
        Ok(true)
    }

    pub fn force(
        &mut self,
        id: u64,
        ts: u32,
    ) -> Result<ForceOutcome, QueueError> {
        let before: Option<State> = self.state(id);
        if self.leases.contains(id) {
            self.put(id, queued(true), ts)?;
        } else {
            self.put_append(id, queued(true), ts, LaneId::Priority)?;
        }
        Ok(match before {
            Some(State::Queued) => ForceOutcome::ForcedPending,
            Some(_) => ForceOutcome::Revived,
            None => ForceOutcome::Added,
        })
    }

    pub fn pop(
        &mut self,
        n: usize,
        lease: Duration,
        now: Instant,
    ) -> Result<Vec<PopItem>, QueueError> {
        let mut out: Vec<PopItem> = Vec::new();
        let mut scanned: usize = 0;
        let deadline: Instant = deadline(now, lease);
        for lane in [LaneId::Priority, LaneId::Main] {
            while out.len() < n && scanned < self.params.pop_scan_limit {
                let Some((pos, id)) = self.lane_mut(lane).next()? else {
                    break;
                };
                scanned += 1;
                if self.leases.contains(id) {
                    continue;
                }
                match self.known.get(id) {
                    Some(m) if m.state() == State::Queued => {
                        self.leases.insert(id, lane, pos, deadline);
                        out.push(PopItem {
                            id,
                            force: m.force(),
                        });
                    }
                    _ => {}
                }
            }
        }
        Ok(out)
    }

    pub fn touch(&mut self, id: u64, lease: Duration, now: Instant) -> bool {
        self.leases.touch(id, deadline(now, lease))
    }

    pub fn complete(&mut self, id: u64, ts: u32) -> Result<(), QueueError> {
        // A video that was uploaded while this scrape was in flight
        // keeps `uploaded`: downgrading it to `scraped` would make the
        // uploader send it again.
        if self.state(id) == Some(State::Uploaded) {
            self.leases.remove(id);
            return Ok(());
        }
        let m: Meta = Meta::new(State::Scraped, false, Reason::None);
        self.put(id, m, ts)?;
        self.leases.remove(id);
        Ok(())
    }

    /// Record an accepted upload. Unknown IDs are inserted so that a
    /// video uploaded without ever being queued is known too. A queued
    /// ID with the force flag keeps its place: a forced re-scrape is
    /// still pending. Every other state becomes `uploaded`.
    ///
    /// :returns: true when the state changed.
    pub fn uploaded(&mut self, id: u64, ts: u32) -> Result<bool, QueueError> {
        match self.known.get(id) {
            Some(m) if m.state() == State::Uploaded => return Ok(false),
            Some(m) if m.state() == State::Queued && m.force() => {
                return Ok(false);
            }
            _ => {}
        }
        let m: Meta = Meta::new(State::Uploaded, false, Reason::None);
        self.put(id, m, ts)?;
        self.leases.remove(id);
        Ok(true)
    }

    pub fn mark(
        &mut self,
        id: u64,
        state: State,
        reason: Reason,
        year: Option<u16>,
        ts: u32,
    ) -> Result<(), QueueError> {
        if !state.is_terminal() {
            return Err(QueueError::BadState);
        }
        let m: Meta = match state {
            State::TooOld => Meta::too_old(year),
            _ => {
                if year.is_some() {
                    return Err(QueueError::BadState);
                }
                Meta::new(state, false, reason)
            }
        };
        self.put(id, m, ts)?;
        self.leases.remove(id);
        Ok(())
    }

    /// Queue a scraped, terminal or unknown ID again. False if it is
    /// already queued (a queued ID is always leased or in a lane).
    pub fn requeue(
        &mut self,
        id: u64,
        lane: LaneId,
        ts: u32,
    ) -> Result<bool, QueueError> {
        if self.state(id) == Some(State::Queued) {
            return Ok(false);
        }
        self.put_append(id, queued(false), ts, lane)?;
        Ok(true)
    }

    /// Requeue `too_old` IDs selected by publication year.
    ///
    /// One ascending-ID pass over the union of the base and the delta's
    /// `too_old` index. Each chunk is scanned and its selected IDs are
    /// queued (unless `dry_run`) before the count and *budget* are
    /// checked, so a call never holds the owner task much past the
    /// budget.
    pub fn requeue_too_old(
        &mut self,
        a: &TooOldScanArgs,
        ts: u32,
        budget: Duration,
    ) -> Result<TooOldScan, QueueError> {
        let started: Instant = Instant::now();
        let mut next: u64 = a.cursor;
        let mut pos: usize = self.known.base().lower_bound(next);
        self.known.base().will_need_range(pos, a.count);
        let mut scanned: u64 = 0;
        let mut by_year: BTreeMap<Option<u16>, u64> = BTreeMap::new();
        let done: bool;
        loop {
            let remaining: u64 = (a.count as u64).saturating_sub(scanned);
            if remaining == 0 {
                done = false;
                break;
            }
            let limit: usize =
                remaining.min(TOO_OLD_SCAN_CHUNK as u64) as usize;
            let (batch, last): (Vec<u64>, Option<u64>) = {
                let base: Arc<Base> = self.known.base().clone();
                let base_len: usize = base.len() as usize;
                let mut batch: Vec<u64> = Vec::new();
                let mut last: Option<u64> = None;
                let mut delta = self.known.delta_too_old_from(next);
                let mut d: Option<u64> = delta.next();
                let mut n: usize = 0;
                while n < limit {
                    let b: Option<(u64, Meta)> =
                        (pos < base_len).then(|| base.entry_at(pos));
                    let (id, mut m): (u64, Option<Meta>) = match (b, d) {
                        (None, None) => break,
                        (Some((bid, bm)), Some(did)) => {
                            if bid < did {
                                pos += 1;
                                (bid, Some(bm))
                            } else if bid == did {
                                pos += 1;
                                d = delta.next();
                                (bid, Some(bm))
                            } else {
                                d = delta.next();
                                (did, None)
                            }
                        }
                        (Some((bid, bm)), None) => {
                            pos += 1;
                            (bid, Some(bm))
                        }
                        (None, Some(did)) => {
                            d = delta.next();
                            (did, None)
                        }
                    };
                    // The delta wins; the base is only read at the
                    // scanned position and never looked up again.
                    if let Some(dm) = self.known.delta_get(id) {
                        m = Some(dm);
                    }
                    let meta: Meta = m.expect("every candidate has a meta");
                    n += 1;
                    scanned += 1;
                    last = Some(id);
                    if meta.state() == State::TooOld {
                        let year: Option<u16> = meta.year();
                        let take: bool = match year {
                            Some(y) => y >= a.from_year,
                            None => a.include_unknown,
                        };
                        if take {
                            *by_year.entry(year).or_insert(0) += 1;
                            if !a.dry_run {
                                batch.push(id);
                            }
                        }
                    }
                    if id == u64::MAX {
                        break;
                    }
                }
                (batch, last)
            };
            for id in batch {
                self.put_append(id, queued(false), ts, LaneId::Main)?;
            }
            let Some(last) = last else {
                done = true;
                break;
            };
            if last == u64::MAX {
                done = true;
                next = last;
                break;
            }
            next = last + 1;
            // `pos` is already the first base entry >= `next`: every
            // base entry below it was consumed, and the base cannot
            // change within one call. The read-ahead advice given at
            // the start covers the whole call.
            debug_assert_eq!(pos, self.known.base().lower_bound(next));
            let more: bool = pos < self.known.base().len() as usize
                || self.known.delta_too_old_from(next).next().is_some();
            if !more {
                done = true;
                break;
            }
            if scanned >= a.count as u64 || started.elapsed() >= budget {
                done = false;
                break;
            }
        }
        Ok(TooOldScan {
            next_cursor: next,
            done,
            scanned,
            by_year,
        })
    }

    pub fn info(&self) -> QueueInfo {
        let b: &Base = self.known.base();
        QueueInfo {
            counts: self.known.counts(),
            leased: self.leases.len() as u64,
            lane_main: self.main.len(),
            lane_priority: self.priority.len(),
            base_entries: b.len(),
            delta_entries: self.known.delta_len() as u64,
            generation: b.info().generation,
        }
    }

    /// Re-queue expired leases at the back of the priority lane. Each
    /// lease is dropped only once its re-queue is in the change log.
    pub fn expire_leases(&mut self, now: Instant) -> Result<usize, QueueError> {
        let expired: Vec<(u64, LaneId)> = self.leases.expired(now);
        for (id, _) in &expired {
            let r: Record = Record::Append {
                lane: LaneId::Priority,
                id: *id,
            };
            // Lane first, as in put_append.
            self.priority.append(*id)?;
            self.wal.append(&r)?;
            self.leases.remove(*id);
        }
        Ok(expired.len())
    }

    pub fn resume_cursor(&self, lane: LaneId) -> u64 {
        self.leases
            .min_pos(lane)
            .unwrap_or_else(|| self.lane(lane).head())
    }

    pub fn sync(&mut self) -> Result<(), QueueError> {
        self.wal.sync()?;
        self.main.sync()?;
        self.priority.sync()?;
        Ok(())
    }

    pub fn should_compact(&self, now: Instant) -> bool {
        let n: usize = self.known.delta_len();
        if self.compaction_retry_at.is_some_and(|at| now < at) {
            return false;
        }
        // After a failure the compaction was already due: retry as soon
        // as the backoff has passed.
        let retry: bool = self.compaction_failures > 0;
        self.compacting.is_none()
            && n > 0
            && (retry
                || n >= self.params.compaction_delta_entries
                || now.duration_since(self.last_compaction)
                    >= self.params.compaction_interval)
    }

    /// Freeze the delta and describe the next generation to build.
    /// None if a compaction is running or there is nothing to merge.
    pub fn start_compaction(&mut self) -> Option<CompactionJob> {
        if self.compacting.is_some() || self.known.delta_len() == 0 {
            return None;
        }
        self.start_base_rewrite()
    }

    /// Start a compaction that rewrites the base even when the delta is
    /// empty: the offline `mark-uploaded` tool builds a fresh
    /// generation from an external input.
    pub fn start_base_rewrite(&mut self) -> Option<CompactionJob> {
        if self.compacting.is_some() {
            return None;
        }
        let wal_cut: u64 = self.wal.next_lsn();
        let generation: u64 = self.known.base().info().generation + 1;
        let frozen: Arc<HashMap<u64, Meta>> = self.known.freeze();
        self.compacting = Some((generation, wal_cut));
        Some(CompactionJob {
            dir: self.dir.join("base"),
            base: self.known.base().clone(),
            frozen,
            terminal: self.known.terminal_ts().clone(),
            generation,
            wal_cut,
            pacing: self.params.compaction_pacing,
        })
    }

    /// Install a generation built by [`crate::compaction::run`] and
    /// checkpoint it.
    ///
    /// Everything slow that does not affect what the queue answers --
    /// unmapping and deleting the superseded generation and deleting
    /// the WAL segments the checkpoint no longer needs -- is returned
    /// as a [`CompactionCleanup`] for the caller to run off the owner
    /// task. Nothing is lost if it never runs: start-up removes base
    /// generations the checkpoint does not name, replay skips WAL below
    /// the checkpoint's cut, and the next compaction truncates it.
    pub fn finish_compaction(
        &mut self,
        out: CompactionOutput,
    ) -> Result<Option<CompactionCleanup>, QueueError> {
        self.finish_install(out, false)
    }

    /// [`Queue::finish_compaction`] for a generation from
    /// [`Queue::start_base_rewrite`] whose states came from outside
    /// input: the per-state counts are recounted from it.
    pub fn finish_base_rewrite(
        &mut self,
        out: CompactionOutput,
    ) -> Result<Option<CompactionCleanup>, QueueError> {
        self.finish_install(out, true)
    }

    fn finish_install(
        &mut self,
        out: CompactionOutput,
        recount: bool,
    ) -> Result<Option<CompactionCleanup>, QueueError> {
        let CompactionOutput { info, dropped } = out;
        let Some((generation, wal_cut)) = self.compacting else {
            return Ok(None);
        };
        let base_dir: PathBuf = self.dir.join("base");
        let old_base: Arc<Base> = self.known.base().clone();
        let old: u64 = old_base.info().generation;
        let base: Arc<Base> = Arc::new(Base::open(&base_dir, info.generation)?);
        debug_assert_eq!(info.generation, generation);
        if recount {
            self.known.install_rewritten_base(base);
        } else {
            self.known.install_base(base);
        }
        self.pending_prune.extend(dropped);
        self.compacting = None;
        self.last_compaction = Instant::now();
        self.compaction_failures = 0;
        self.compaction_retry_at = None;
        self.write_checkpoint()?;
        Ok(Some(CompactionCleanup {
            old_base,
            base_dir,
            old_generation: old,
            wal_dir: self.dir.join("wal"),
            wal_cut,
        }))
    }

    /// Prune up to *max* pairs from [`KnownSet::terminal_ts`] and
    /// return how many remain. Drains from the end with `split_off`
    /// so the vector shrinks as it goes.
    pub fn prune_terminal_step(&mut self, max: usize) -> usize {
        let n: usize = self.pending_prune.len();
        if n == 0 || max == 0 {
            return n;
        }
        let chunk: Vec<(u64, u32)> =
            self.pending_prune.split_off(n.saturating_sub(max));
        self.known.prune_terminal(&chunk);
        self.pending_prune.len()
    }

    /// Give the frozen delta back after a failed compaction, remove
    /// what it wrote, and wait before trying again (60 s, doubling per
    /// consecutive failure, at most 30 min).
    pub fn abort_compaction(&mut self, now: Instant) {
        if let Some((generation, _)) = self.compacting.take() {
            self.known.unfreeze();
            let _ = remove_generation(&self.dir.join("base"), generation);
            self.compaction_failures =
                self.compaction_failures.saturating_add(1);
            let shift: u32 = (self.compaction_failures - 1).min(16);
            let wait: Duration = COMPACTION_RETRY_BASE
                .saturating_mul(1 << shift)
                .min(COMPACTION_RETRY_MAX);
            self.compaction_retry_at = Some(now + wait);
        }
    }

    pub fn is_compacting(&self) -> bool {
        self.compacting.is_some()
    }

    /// Hard-link a consistent copy of the queue under *root*.
    pub fn snapshot(&mut self, root: &Path) -> Result<PathBuf, QueueError> {
        self.write_checkpoint()?;
        let g: u64 = self.known.base().info().generation;
        Ok(crate::snapshot::link_snapshot(&self.dir, g, root)?)
    }

    /// Check the base generation's payload checksums.
    pub fn verify_base(&self) -> Result<(), QueueError> {
        Ok(self.known.base().verify()?)
    }

    #[cfg(test)]
    pub fn main_mut(&mut self) -> &mut Lane {
        &mut self.main
    }

    #[cfg(test)]
    pub fn wal_mut(&mut self) -> &mut Wal {
        &mut self.wal
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::base::BaseWriter;
    use crate::checkpoint::{self, Checkpoint};

    const L: Duration = Duration::from_secs(60);

    fn params() -> QueueParams {
        QueueParams {
            lease_default: L,
            pop_scan_limit: 100_000,
            compaction_interval: Duration::from_secs(3600),
            compaction_delta_entries: 10_000_000,
            compaction_pacing: Default::default(),
        }
    }

    fn q(d: &tempfile::TempDir) -> Queue {
        Queue::open(d.path(), params()).unwrap()
    }

    fn ids(items: &[PopItem]) -> Vec<(u64, bool)> {
        items.iter().map(|p| (p.id, p.force)).collect()
    }

    #[test]
    fn states_matches_state() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        q.add(2, 0).unwrap();
        q.complete(2, 0).unwrap();
        let query: [u64; 4] = [1, 2, 3, 2];
        let want: Vec<Option<State>> =
            query.iter().map(|id| q.state(*id)).collect();
        assert_eq!(q.states(&query), want);
        assert_eq!(want[2], None);
    }

    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for e in std::fs::read_dir(from).unwrap() {
            let e: std::fs::DirEntry = e.unwrap();
            let dst: PathBuf = to.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                copy_dir(&e.path(), &dst);
            } else {
                std::fs::copy(e.path(), &dst).unwrap();
            }
        }
    }

    /// A data directory with a base generation of 3000 IDs and a WAL
    /// of more than 3000 records since it, including runs of several
    /// records for the same ID.
    fn replay_fixture(dir: &Path) {
        let mut q: Queue = Queue::open(dir, params()).unwrap();
        for id in 0..3000u64 {
            q.add(id * 7, 0).unwrap();
        }
        let job: crate::compaction::CompactionJob =
            q.start_compaction().unwrap();
        let out: crate::compaction::CompactionOutput =
            crate::compaction::run(job).unwrap();
        if let Some(c) = q.finish_compaction(out).unwrap() {
            c.run().unwrap();
        }
        for id in 3000..6000u64 {
            let lane: LaneId = if id % 3 == 0 {
                LaneId::Priority
            } else {
                LaneId::Main
            };
            q.add_to(id * 7, 1, lane).unwrap();
        }
        // Runs of records for one ID, for base IDs and new IDs alike.
        for id in [14u64, 700, 21_007, 35_000] {
            q.mark(id, State::Failed, Reason::Transient, None, 2)
                .unwrap();
            q.requeue(id, LaneId::Priority, 3).unwrap();
            q.mark(id, State::Unavailable, Reason::Upcoming, None, 4)
                .unwrap();
            q.requeue(id, LaneId::Main, 5).unwrap();
            q.complete(id, 6).unwrap();
        }
        for id in 100..400u64 {
            q.complete(id * 7, 7).unwrap();
        }
        q.sync().unwrap();
    }

    fn snapshot(q: &mut Queue) -> (QueueInfo, Vec<(u64, u32)>, Vec<u64>) {
        let mut ts: Vec<(u64, u32)> = q
            .known
            .terminal_ts()
            .iter()
            .map(|(k, v)| (*k, *v))
            .collect();
        ts.sort_unstable();
        let info: QueueInfo = q.info();
        let popped: Vec<u64> = q
            .pop(100, L, Instant::now())
            .unwrap()
            .iter()
            .map(|p| p.id)
            .collect();
        (info, ts, popped)
    }

    #[test]
    fn replay_with_prefetch_matches_plain_replay() {
        let a: tempfile::TempDir = tempfile::tempdir().unwrap();
        let b: tempfile::TempDir = tempfile::tempdir().unwrap();
        replay_fixture(a.path());
        copy_dir(a.path(), b.path());
        let mut plain: Queue =
            Queue::open_with(a.path(), params(), None).unwrap();
        let mut chunked: Queue =
            Queue::open_with(b.path(), params(), Some(1000)).unwrap();
        assert!(plain.replayed() > 3000, "{}", plain.replayed());
        assert_eq!(plain.replayed(), chunked.replayed());
        assert!(plain.info().base_entries >= 3000);
        assert_eq!(snapshot(&mut plain), snapshot(&mut chunked));
    }

    #[test]
    fn add_to_priority_appends_to_priority_lane() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        assert!(q.add_to(2, 0, LaneId::Priority).unwrap());
        let i: QueueInfo = q.info();
        assert_eq!((i.lane_main, i.lane_priority), (1, 1));
        let got: Vec<PopItem> = q.pop(10, L, Instant::now()).unwrap();
        assert_eq!(ids(&got), vec![(2, false), (1, false)]);
    }

    #[test]
    fn add_to_priority_ignores_known_id() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        q.add(2, 0).unwrap();
        q.complete(2, 0).unwrap();
        assert!(!q.add_to(1, 0, LaneId::Priority).unwrap());
        assert!(!q.add_to(2, 0, LaneId::Priority).unwrap());
        let i: QueueInfo = q.info();
        assert_eq!((i.lane_main, i.lane_priority), (2, 0));
        assert_eq!(q.state(2), Some(State::Scraped));
    }

    #[test]
    fn add_to_priority_survives_reopen() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = q(&d);
            q.add_to(7, 0, LaneId::Priority).unwrap();
            q.sync().unwrap();
        }
        let mut q: Queue = q(&d);
        assert_eq!(q.info().lane_priority, 1);
        let got: Vec<PopItem> = q.pop(10, L, Instant::now()).unwrap();
        assert_eq!(ids(&got), vec![(7, false)]);
    }

    #[test]
    fn add_dedupes_across_states() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert!(q.add(1, 0).unwrap());
        assert!(!q.add(1, 0).unwrap());
        q.complete(1, 0).unwrap();
        assert!(!q.add(1, 0).unwrap());
        q.mark(1, State::Failed, Reason::Other, None, 0).unwrap();
        assert!(!q.add(1, 0).unwrap());
        assert_eq!(q.info().counts, [0, 0, 1, 0, 0, 0, 0]);
    }

    #[test]
    fn pop_is_fifo_and_priority_first() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in [1, 2, 3] {
            q.add(id, 0).unwrap();
        }
        assert_eq!(q.force(4, 0).unwrap(), ForceOutcome::Added);
        let now: Instant = Instant::now();
        let got: Vec<PopItem> = q.pop(10, L, now).unwrap();
        assert_eq!(
            ids(&got),
            vec![(4, true), (1, false), (2, false), (3, false)]
        );
        assert_eq!(q.info().leased, 4);
    }

    #[test]
    fn popped_ids_not_reissued_until_expiry() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        let now: Instant = Instant::now();
        assert_eq!(q.pop(10, L, now).unwrap().len(), 1);
        assert!(q.pop(10, L, now).unwrap().is_empty());
        assert_eq!(q.expire_leases(now).unwrap(), 0);
        let later: Instant = now + L + Duration::from_secs(1);
        assert_eq!(q.expire_leases(later).unwrap(), 1);
        assert_eq!(ids(&q.pop(10, L, later).unwrap()), vec![(1, false)]);
    }

    #[test]
    fn touch_extends_lease() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        let now: Instant = Instant::now();
        q.pop(1, L, now).unwrap();
        assert!(q.touch(1, L * 3, now));
        assert!(!q.touch(2, L, now));
        assert_eq!(q.expire_leases(now + L * 2).unwrap(), 0);
    }

    #[test]
    fn complete_and_mark_clear_force() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        let now: Instant = Instant::now();
        q.force(1, 0).unwrap();
        q.pop(10, L, now).unwrap();
        q.mark(1, State::Failed, Reason::BotDetection, None, 5)
            .unwrap();
        assert_eq!(q.state(1), Some(State::Failed));
        assert_eq!(q.force(1, 0).unwrap(), ForceOutcome::Revived);
        assert_eq!(ids(&q.pop(10, L, now).unwrap()), vec![(1, true)]);
        q.complete(1, 0).unwrap();
        assert_eq!(q.state(1), Some(State::Scraped));
        assert!(!q.meta(1).unwrap().force());
        assert_eq!(q.info().leased, 0);
    }

    #[test]
    fn force_on_leased_is_pending_and_not_duplicated() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        let now: Instant = Instant::now();
        q.add(1, 0).unwrap();
        q.pop(1, L, now).unwrap();
        assert_eq!(q.force(1, 0).unwrap(), ForceOutcome::ForcedPending);
        assert_eq!(q.info().lane_priority, 0);
        assert!(q.meta(1).unwrap().force());
    }

    #[test]
    fn force_on_waiting_jumps_ahead() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        q.add(2, 0).unwrap();
        assert_eq!(q.force(2, 0).unwrap(), ForceOutcome::ForcedPending);
        let got: Vec<PopItem> = q.pop(10, L, Instant::now()).unwrap();
        assert_eq!(ids(&got), vec![(2, true), (1, false)]);
    }

    #[test]
    fn stale_lane_entries_skipped() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        let now: Instant = Instant::now();
        q.add(1, 0).unwrap();
        q.force(1, 0).unwrap();
        assert_eq!(ids(&q.pop(1, L, now).unwrap()), vec![(1, true)]);
        q.complete(1, 0).unwrap();
        assert!(q.pop(10, L, now).unwrap().is_empty());
        assert_eq!(q.info().lane_main, 0);
    }

    #[test]
    fn resume_cursor_tracks_oldest_lease() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        let now: Instant = Instant::now();
        for id in [1, 2, 3] {
            q.add(id, 0).unwrap();
        }
        q.pop(3, L, now).unwrap();
        q.complete(2, 0).unwrap();
        q.complete(3, 0).unwrap();
        assert_eq!(q.resume_cursor(LaneId::Main), 0);
        q.complete(1, 0).unwrap();
        assert_eq!(q.resume_cursor(LaneId::Main), 3);
    }

    #[test]
    fn requeue_rules() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        assert!(!q.requeue(1, LaneId::Main, 0).unwrap());
        q.complete(1, 0).unwrap();
        assert!(q.requeue(1, LaneId::Priority, 0).unwrap());
        assert_eq!(q.state(1), Some(State::Queued));
        assert_eq!(q.info().lane_priority, 1);
    }

    #[test]
    fn pop_bounded_scan_returns_partial() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = Queue::open(
            d.path(),
            QueueParams {
                pop_scan_limit: 1000,
                ..params()
            },
        )
        .unwrap();
        let now: Instant = Instant::now();
        assert!(q.pop(10, L, now).unwrap().is_empty());
        for id in 0..5000 {
            q.add(id, 0).unwrap();
            q.complete(id, 0).unwrap();
        }
        q.add(99_999, 0).unwrap();
        assert!(q.pop(10, L, now).unwrap().is_empty());
        let mut calls: usize = 1;
        let got: Vec<PopItem> = loop {
            calls += 1;
            let got: Vec<PopItem> = q.pop(10, L, now).unwrap();
            if !got.is_empty() || calls > 10 {
                break got;
            }
        };
        assert_eq!(ids(&got), vec![(99_999, false)]);
        assert!(calls <= 6, "took {calls} calls");
    }

    #[test]
    fn mark_rejects_non_terminal() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert!(matches!(
            q.mark(1, State::Scraped, Reason::None, None, 0),
            Err(QueueError::BadState)
        ));
    }

    #[test]
    fn mark_too_old_with_year() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.mark(1, State::TooOld, Reason::TooOld, Some(2019), 5)
            .unwrap();
        assert_eq!(q.meta(1).unwrap().year(), Some(2019));
        assert_eq!(q.meta(1).unwrap().state(), State::TooOld);
    }

    #[test]
    fn mark_too_old_no_year() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.mark(1, State::TooOld, Reason::None, None, 5).unwrap();
        assert_eq!(q.meta(1).unwrap().0, 0xB6);
        assert_eq!(q.meta(1).unwrap().year(), None);
    }

    #[test]
    fn mark_year_other_state_errors() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert!(matches!(
            q.mark(1, State::Failed, Reason::Other, Some(2019), 5),
            Err(QueueError::BadState)
        ));
        assert_eq!(q.meta(1), None);
    }

    #[test]
    fn too_old_survives_checkpoint_and_blocks_enqueue() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut queue: Queue = q(&d);
            queue.add(42, 0).unwrap();
            queue
                .mark(42, State::TooOld, Reason::TooOld, None, 1)
                .unwrap();
            queue.write_checkpoint().unwrap();
        }
        let mut queue: Queue = q(&d);
        assert_eq!(queue.state(42), Some(State::TooOld));
        assert!(!queue.add(42, 2).unwrap());
        assert!(drain(&mut queue).is_empty());
        assert_eq!(queue.info().counts[6], 1);
    }

    #[test]
    fn info_counts_ignore_year_bits() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.known.put(1, Meta::too_old(Some(2010)), 0);
        q.known.put(2, Meta::too_old(None), 0);
        assert_eq!(q.info().counts[State::TooOld as usize], 2);
    }

    fn compact(q: &mut Queue) {
        let job: crate::compaction::CompactionJob =
            q.start_compaction().unwrap();
        let out: crate::compaction::CompactionOutput =
            crate::compaction::run(job).unwrap();
        q.finish_compaction(out).unwrap().unwrap().run().unwrap();
    }

    fn mark_year(q: &mut Queue, id: u64, year: Option<u16>) {
        q.mark(id, State::TooOld, Reason::TooOld, year, 0).unwrap();
    }

    fn scan_args(
        cursor: u64,
        count: usize,
        from_year: u16,
        include_unknown: bool,
        dry_run: bool,
    ) -> TooOldScanArgs {
        TooOldScanArgs {
            cursor,
            count,
            from_year,
            include_unknown,
            dry_run,
        }
    }

    fn by_year(pairs: &[(Option<u16>, u64)]) -> BTreeMap<Option<u16>, u64> {
        pairs.iter().copied().collect()
    }

    /// One call when it fits; otherwise follow `next_cursor` to done.
    fn scan_all(q: &mut Queue, a: &TooOldScanArgs) -> TooOldScan {
        let mut cursor: u64 = a.cursor;
        let mut total: TooOldScan = TooOldScan {
            next_cursor: cursor,
            done: false,
            scanned: 0,
            by_year: BTreeMap::new(),
        };
        loop {
            let step: TooOldScanArgs = TooOldScanArgs {
                cursor,
                ..a.clone()
            };
            let s: TooOldScan = q
                .requeue_too_old(&step, 1, Duration::from_secs(3600))
                .unwrap();
            total.scanned += s.scanned;
            for (y, n) in s.by_year {
                *total.by_year.entry(y).or_insert(0) += n;
            }
            total.next_cursor = s.next_cursor;
            if s.done {
                total.done = true;
                break;
            }
            assert!(s.next_cursor > cursor, "cursor must advance");
            cursor = s.next_cursor;
        }
        total
    }

    #[test]
    fn requeue_by_year() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        let years: [(u64, Option<u16>); 4] =
            [(1, Some(2010)), (2, Some(2015)), (3, Some(2020)), (4, None)];
        for (id, y) in years {
            mark_year(&mut q, id, y);
        }
        compact(&mut q);
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2015, false, false));
        assert_eq!(s.scanned, 4);
        assert!(s.done);
        assert_eq!(s.by_year, by_year(&[(Some(2015), 1), (Some(2020), 1)]));
        assert_eq!(q.state(1), Some(State::TooOld));
        assert_eq!(q.state(2), Some(State::Queued));
        assert_eq!(q.state(3), Some(State::Queued));
        assert_eq!(q.state(4), Some(State::TooOld));
        assert_eq!(q.info().lane_main, 2);
    }

    #[test]
    fn requeue_unknown_flag() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for (id, y) in [(1u64, Some(2010)), (2, Some(2015)), (3, None)] {
            mark_year(&mut q, id, y);
        }
        compact(&mut q);
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2015, true, false));
        assert_eq!(s.scanned, 3);
        assert_eq!(s.by_year, by_year(&[(Some(2015), 1), (None, 1)]));
        assert_eq!(q.state(1), Some(State::TooOld));
        assert_eq!(q.state(2), Some(State::Queued));
        assert_eq!(q.state(3), Some(State::Queued));
    }

    #[test]
    fn dry_run_writes_nothing() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for (id, y) in [(1u64, Some(2010)), (2, Some(2015)), (3, None)] {
            mark_year(&mut q, id, y);
        }
        compact(&mut q);
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2015, true, true));
        assert_eq!(s.scanned, 3);
        assert_eq!(s.by_year, by_year(&[(Some(2015), 1), (None, 1)]));
        for id in 1..=3 {
            assert_eq!(q.state(id), Some(State::TooOld), "{id}");
        }
        assert_eq!(q.info().lane_main, 0);
    }

    #[test]
    fn single_call_done_when_small() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in 1..=4 {
            mark_year(&mut q, id, Some(2015));
        }
        let s: TooOldScan = q
            .requeue_too_old(
                &scan_args(0, 1000, 2015, false, false),
                1,
                Duration::from_secs(3600),
            )
            .unwrap();
        assert!(s.done);
        assert_eq!(s.scanned, 4);
    }

    #[test]
    fn cursor_resume() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for (id, y) in [
            (1u64, Some(2010)),
            (2, Some(2015)),
            (3, Some(2020)),
            (4, None),
        ] {
            mark_year(&mut q, id, y);
        }
        let one: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2015, false, true));
        let two: TooOldScan =
            scan_all(&mut q, &scan_args(0, 2, 2015, false, true));
        assert_eq!(one.scanned, two.scanned);
        assert_eq!(one.by_year, two.by_year);
        assert!(two.done);
    }

    #[test]
    fn compaction_between_calls_skips_nothing() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in [10, 20, 30] {
            mark_year(&mut q, id, Some(2010));
        }
        let first: TooOldScan = q
            .requeue_too_old(
                &scan_args(0, 1, 2010, false, false),
                1,
                Duration::from_secs(3600),
            )
            .unwrap();
        assert!(!first.done);
        assert_eq!(first.scanned, 1);
        assert_eq!(first.next_cursor, 11);
        assert_eq!(q.state(10), Some(State::Queued));
        compact(&mut q);
        let rest: TooOldScan = scan_all(
            &mut q,
            &scan_args(first.next_cursor, 1_000_000, 2010, false, false),
        );
        assert!(rest.done);
        assert_eq!(rest.scanned, 2);
        assert_eq!(q.state(20), Some(State::Queued));
        assert_eq!(q.state(30), Some(State::Queued));
        assert_eq!(q.info().lane_main, 3);
    }

    #[test]
    fn delta_only_ids_requeued() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        mark_year(&mut q, 2, Some(2010));
        let _frozen = q.known.freeze();
        mark_year(&mut q, 1, Some(2010));
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2005, false, false));
        assert_eq!(s.scanned, 2);
        assert_eq!(q.state(1), Some(State::Queued));
        assert_eq!(q.state(2), Some(State::Queued));
        assert_eq!(q.info().lane_main, 2);
    }

    #[test]
    fn empty_base_delta_only() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        mark_year(&mut q, 7, None);
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 0, true, false));
        assert_eq!(s.scanned, 1);
        assert_eq!(s.by_year, by_year(&[(None, 1)]));
        assert_eq!(q.state(7), Some(State::Queued));
    }

    #[test]
    fn base_and_delta_overlap_counted_once() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        mark_year(&mut q, 5, Some(2010));
        compact(&mut q);
        mark_year(&mut q, 5, Some(2020));
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2005, false, true));
        assert_eq!(s.scanned, 1);
        assert_eq!(s.by_year, by_year(&[(Some(2020), 1)]));
    }

    #[test]
    fn delta_override_not_requeued() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        mark_year(&mut q, 5, Some(2010));
        compact(&mut q);
        q.known.put(5, queued(false), 0);
        let before: u64 = q.main_mut().len();
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2005, false, false));
        assert_eq!(s.scanned, 1);
        assert!(s.by_year.is_empty());
        assert_eq!(q.main_mut().len(), before);
        assert_eq!(q.state(5), Some(State::Queued));
    }

    #[test]
    fn cursor_at_u64_max() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        mark_year(&mut q, u64::MAX, Some(2010));
        compact(&mut q);
        let s: TooOldScan = q
            .requeue_too_old(
                &scan_args(0, 1000, 2005, false, false),
                1,
                Duration::from_secs(3600),
            )
            .unwrap();
        assert!(s.done);
        assert_eq!(s.scanned, 1);
        assert_eq!(q.state(u64::MAX), Some(State::Queued));
    }

    #[test]
    fn cursor_past_last_id() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in 1..=3 {
            mark_year(&mut q, id, Some(2010));
        }
        compact(&mut q);
        let s: TooOldScan = q
            .requeue_too_old(
                &scan_args(100, 1000, 2005, false, false),
                1,
                Duration::from_secs(3600),
            )
            .unwrap();
        assert!(s.done);
        assert_eq!(s.scanned, 0);
        assert_eq!(q.state(1), Some(State::TooOld));
    }

    #[test]
    fn budget_stops_early() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in 0..10_000u64 {
            mark_year(&mut q, id, Some(2010));
        }
        compact(&mut q);
        let s: TooOldScan = q
            .requeue_too_old(
                &scan_args(0, 1_000_000, 2005, false, true),
                1,
                Duration::ZERO,
            )
            .unwrap();
        assert!(!s.done);
        assert!(s.scanned > 0);
        assert!(
            s.scanned <= TOO_OLD_SCAN_CHUNK as u64,
            "scanned {}",
            s.scanned
        );
    }

    #[test]
    fn budget_bounds_writes() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in 0..10_000u64 {
            mark_year(&mut q, id, Some(2010));
        }
        let s: TooOldScan = q
            .requeue_too_old(
                &scan_args(0, 1_000_000, 2005, false, false),
                1,
                Duration::ZERO,
            )
            .unwrap();
        assert!(!s.done);
        assert!(s.scanned <= TOO_OLD_SCAN_CHUNK as u64);
        let written: u64 = s.by_year.values().sum();
        assert!(written <= TOO_OLD_SCAN_CHUNK as u64);
        assert_eq!(q.info().lane_main, written);
    }

    #[test]
    fn no_base_lookup_per_entry() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        for id in 0..1_000u64 {
            mark_year(&mut q, id, Some(2010));
        }
        compact(&mut q);
        crate::base::BASE_LOOKUPS.with(|c| c.set(0));
        let s: TooOldScan =
            scan_all(&mut q, &scan_args(0, 1_000_000, 2005, false, true));
        assert_eq!(s.scanned, 1_000);
        assert_eq!(crate::base::BASE_LOOKUPS.with(|c| c.get()), 0);
    }

    #[test]
    fn delta_index_tracks_compaction() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        mark_year(&mut q, 5, Some(2010));
        assert_eq!(q.known.delta_too_old_from(0).count(), 1);
        compact(&mut q);
        assert_eq!(q.known.delta_too_old_from(0).count(), 0);
        assert_eq!(q.meta(5).unwrap().year(), Some(2010));
        assert_eq!(q.state(5), Some(State::TooOld));
    }

    #[test]
    fn wal_failure_leaves_memory_unchanged() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        q.wal_mut().fail_next_write();
        assert!(q.add(2, 0).is_err());
        assert_eq!(q.state(2), None);
        assert_eq!(q.info().counts, [1, 0, 0, 0, 0, 0, 0]);
        // The lane entry written before the failed log write is stale
        // and harmless: 2 is still unknown and pops exactly once.
        assert_eq!(q.info().lane_main, 2);
        assert!(q.add(2, 0).unwrap());
        assert_eq!(drain(&mut q), vec![1, 2]);
    }

    fn drain(q: &mut Queue) -> Vec<u64> {
        let got: Vec<PopItem> = q.pop(1000, L, Instant::now()).unwrap();
        got.into_iter().map(|p| p.id).collect()
    }

    #[test]
    fn reopen_without_checkpoint_replays_everything() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = q(&d);
            for id in [5, 6, 7] {
                q.add(id, 0).unwrap();
            }
            q.mark(6, State::Failed, Reason::Premiere, None, 42)
                .unwrap();
            q.force(8, 0).unwrap();
            q.sync().unwrap();
        }
        let mut q: Queue = q(&d);
        assert_eq!(q.state(6), Some(State::Failed));
        assert_eq!(q.meta(6).unwrap().reason(), Reason::Premiere);
        assert_eq!(drain(&mut q), vec![8, 5, 7]);
        assert_eq!(q.replayed(), 5);
    }

    #[test]
    fn reopen_after_checkpoint_no_duplicate_lane_entries() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = q(&d);
            for id in 1..=3 {
                q.add(id, 0).unwrap();
            }
            q.write_checkpoint().unwrap();
            for id in 4..=5 {
                q.add(id, 0).unwrap();
            }
            q.sync().unwrap();
        }
        let mut q: Queue = q(&d);
        assert_eq!(q.info().lane_main, 5);
        assert_eq!(drain(&mut q), vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn leased_ids_reissued_after_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = q(&d);
            q.add(1, 0).unwrap();
            q.add(2, 0).unwrap();
            assert_eq!(drain(&mut q), vec![1, 2]);
            q.complete(2, 0).unwrap();
            q.write_checkpoint().unwrap();
        }
        let mut q: Queue = q(&d);
        assert_eq!(drain(&mut q), vec![1]);
    }

    #[test]
    fn checkpoint_releases_consumed_segments() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        drain(&mut q);
        q.complete(1, 0).unwrap();
        q.write_checkpoint().unwrap();
        let c: Checkpoint = checkpoint::read(d.path()).unwrap().unwrap();
        assert_eq!((c.main.tail, c.main.resume), (1, 1));
        assert_eq!(c.lanes_as_of_lsn, 2);
    }

    #[test]
    fn tmp_and_orphan_generation_removed() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let bdir: PathBuf = d.path().join("base");
        let mut w: BaseWriter = BaseWriter::create(&bdir, 9, 0).unwrap();
        w.push(1, queued(false)).unwrap();
        w.finish().unwrap();
        std::fs::write(bdir.join("ids.00000010.tmp"), b"").unwrap();
        checkpoint::write(d.path(), &Checkpoint::default()).unwrap();
        let q: Queue = q(&d);
        assert!(crate::base::list_generations(&bdir).unwrap().is_empty());
        assert!(!bdir.join("ids.00000010.tmp").exists());
        assert_eq!(q.state(1), None);
    }

    #[test]
    fn counts_exact_after_replay() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let before: QueueInfo;
        {
            let mut q: Queue = q(&d);
            for id in 0..100 {
                q.add(id, 0).unwrap();
            }
            for id in 0..30 {
                q.complete(id, 0).unwrap();
            }
            for id in 30..40 {
                q.mark(id, State::Unavailable, Reason::Unavailable, None, 1)
                    .unwrap();
            }
            q.write_checkpoint().unwrap();
            before = q.info();
        }
        let q: Queue = q(&d);
        assert_eq!(q.info().counts, before.counts);
        assert_eq!(q.info().counts, [60, 30, 0, 10, 0, 0, 0]);
    }

    fn copy_tree(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).unwrap();
        for e in std::fs::read_dir(src).unwrap().flatten() {
            let to: PathBuf = dst.join(e.file_name());
            if e.file_type().unwrap().is_dir() {
                copy_tree(&e.path(), &to);
            } else {
                std::fs::copy(e.path(), &to).unwrap();
            }
        }
    }

    #[test]
    fn snapshot_restores_exact_state() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let root: tempfile::TempDir = tempfile::tempdir().unwrap();
        let qdir: PathBuf = d.path().join("youtube_video");
        let mut q: Queue = Queue::open(&qdir, params()).unwrap();
        for id in 1..=5 {
            q.add(id, 0).unwrap();
        }
        drain(&mut q);
        q.complete(1, 0).unwrap();
        q.mark(2, State::Failed, Reason::Transient, None, 9)
            .unwrap();
        let snap: PathBuf = q.snapshot(root.path()).unwrap();
        assert!(snap.starts_with(root.path().join("youtube_video")));
        for id in 6..=8 {
            q.add(id, 0).unwrap();
        }
        q.sync().unwrap();
        let restored: tempfile::TempDir = tempfile::tempdir().unwrap();
        copy_tree(&snap, restored.path());
        let mut r: Queue = Queue::open(restored.path(), params()).unwrap();
        assert_eq!(r.state(1), Some(State::Scraped));
        assert_eq!(r.meta(2).unwrap().reason(), Reason::Transient);
        // Leased-but-unfinished 3, 4, 5 come back; later adds may too.
        let got: Vec<u64> = drain(&mut r);
        assert_eq!(&got[..3], &[3, 4, 5]);
        let mut sorted: Vec<u64> = got.clone();
        sorted.dedup();
        assert_eq!(sorted.len(), got.len(), "no duplicates: {got:?}");
        let again: PathBuf = q.snapshot(root.path()).unwrap();
        assert_ne!(again, snap);
    }

    #[test]
    fn lane_failure_never_strands_a_queued_id() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = q(&d);
            q.main_mut().fail_next_write();
            assert!(q.add(7, 0).is_err());
            assert_eq!(q.state(7), None);
            q.write_checkpoint().unwrap();
        }
        let mut q: Queue = q(&d);
        // Either unknown (so a producer can add it again) or poppable;
        // never queued-but-unreachable.
        match q.state(7) {
            None => assert!(q.add(7, 0).unwrap()),
            Some(State::Queued) => {}
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(drain(&mut q), vec![7]);
    }

    #[test]
    fn huge_lease_does_not_panic() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        let now: Instant = Instant::now();
        assert_eq!(q.pop(1, Duration::MAX, now).unwrap().len(), 1);
        assert!(q.touch(1, Duration::MAX, now));
    }

    fn write_gen(dir: &Path, g: u64) {
        let mut w: BaseWriter =
            BaseWriter::create(&dir.join("base"), g, 0).unwrap();
        w.push(1, queued(false)).unwrap();
        w.finish().unwrap();
    }

    #[test]
    fn refuses_base_without_checkpoint() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        write_gen(d.path(), 1);
        assert!(Queue::open(d.path(), params()).is_err());
        assert!(d.path().join("base/ids.00000001").exists(), "kept");
    }

    #[test]
    fn uploaded_inserts_unknown_id() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert!(q.uploaded(7, 0).unwrap());
        assert_eq!(q.state(7), Some(State::Uploaded));
        assert!(!q.add(7, 0).unwrap());
    }

    #[test]
    fn uploaded_keeps_forced_queued() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert_eq!(q.force(1, 0).unwrap(), ForceOutcome::Added);
        assert!(!q.uploaded(1, 0).unwrap());
        assert_eq!(q.state(1), Some(State::Queued));
    }

    #[test]
    fn uploaded_moves_unforced_queued_and_pop_skips_it() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert!(q.add(1, 0).unwrap());
        let now: Instant = Instant::now();
        assert_eq!(q.pop(10, L, now).unwrap().len(), 1);
        assert_eq!(q.info().leased, 1);
        assert!(q.uploaded(1, 0).unwrap());
        assert_eq!(q.state(1), Some(State::Uploaded));
        assert_eq!(q.info().leased, 0);
        assert!(q.pop(10, L, now).unwrap().is_empty());
    }

    #[test]
    fn uploaded_moves_scraped_and_terminal() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.add(1, 0).unwrap();
        q.complete(1, 0).unwrap();
        q.add(2, 0).unwrap();
        q.mark(2, State::Failed, Reason::Transient, None, 5)
            .unwrap();
        q.add(3, 0).unwrap();
        q.mark(3, State::Unavailable, Reason::Unavailable, None, 5)
            .unwrap();
        q.add(4, 0).unwrap();
        q.mark(4, State::Removed, Reason::Operator, None, 5)
            .unwrap();
        for id in [1, 2, 3, 4] {
            assert!(q.uploaded(id, 10).unwrap(), "{id}");
            assert_eq!(q.state(id), Some(State::Uploaded), "{id}");
        }
        assert_eq!(q.info().counts[5], 4);
        // `uploaded` is not terminal, so no retention timestamp stays.
        assert!(q.known.terminal_ts().get(&2).is_none());
    }

    /// A queue whose generation 1 holds `too_old` ID 5 and `failed`
    /// ID 6, with a sidecar that still carries both pairs, the way a
    /// queue written before this change has one.
    fn legacy_too_old_dir(dir: &Path) {
        let mut q: Queue = Queue::open(dir, params()).unwrap();
        q.add(5, 0).unwrap();
        q.mark(5, State::TooOld, Reason::TooOld, None, 1).unwrap();
        q.add(6, 0).unwrap();
        q.mark(6, State::Failed, Reason::Other, None, 1).unwrap();
        let job: crate::compaction::CompactionJob =
            q.start_compaction().unwrap();
        let out: crate::compaction::CompactionOutput =
            crate::compaction::run(job).unwrap();
        q.finish_compaction(out).unwrap().unwrap().run().unwrap();
        let legacy: HashMap<u64, u32> =
            [(5u64, 1u32), (6, 1)].into_iter().collect();
        crate::base::write_terminal(&dir.join("base"), 1, &legacy).unwrap();
    }

    #[test]
    fn first_compaction_frees_legacy_map() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        legacy_too_old_dir(d.path());
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.known.terminal_ts().get(&5), Some(&1));
        q.add(7, 0).unwrap();
        let job: crate::compaction::CompactionJob =
            q.start_compaction().unwrap();
        let out: crate::compaction::CompactionOutput =
            crate::compaction::run(job).unwrap();
        q.finish_compaction(out).unwrap().unwrap().run().unwrap();
        assert_eq!(q.prune_terminal_step(1_000_000), 0);
        assert_eq!(q.known.terminal_ts().get(&5), None);
        assert_eq!(q.known.terminal_ts().get(&6), Some(&1));
    }

    #[test]
    fn prune_step_is_bounded() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.pending_prune = vec![(1, 1), (2, 2), (3, 3)];
        assert_eq!(q.prune_terminal_step(2), 1);
        assert_eq!(q.prune_terminal_step(2), 0);
    }

    #[test]
    fn legacy_directory_opens_same() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let base_dir: PathBuf = d.path().join("base");
        std::fs::create_dir_all(&base_dir).unwrap();
        let mut w: BaseWriter = BaseWriter::create(&base_dir, 1, 0).unwrap();
        w.push(1, Meta(0xB6)).unwrap();
        w.push(2, Meta(0x06)).unwrap();
        w.finish().unwrap();
        let sidecar: HashMap<u64, u32> =
            [(1u64, 1u32), (2, 2)].into_iter().collect();
        crate::base::write_terminal(&base_dir, 1, &sidecar).unwrap();
        let c: Checkpoint = Checkpoint {
            generation: 1,
            ..Checkpoint::default()
        };
        crate::checkpoint::write(d.path(), &c).unwrap();
        let q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.state(1), Some(State::TooOld));
        assert_eq!(q.state(2), Some(State::TooOld));
        assert_eq!(q.meta(1).unwrap().year(), None);
        assert_eq!(q.meta(2).unwrap().year(), Some(2026));
        assert_eq!(q.info().counts, [0, 0, 0, 0, 0, 0, 2]);
    }

    #[test]
    fn uploaded_is_idempotent() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        assert!(q.uploaded(1, 0).unwrap());
        assert!(!q.uploaded(1, 0).unwrap());
        assert_eq!(q.info().counts[5], 1);
    }

    #[test]
    fn complete_does_not_downgrade_uploaded() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.uploaded(1, 0).unwrap();
        q.complete(1, 0).unwrap();
        assert_eq!(q.state(1), Some(State::Uploaded));
    }

    #[test]
    fn force_then_complete_gives_scraped() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = q(&d);
        q.uploaded(1, 0).unwrap();
        assert_eq!(q.force(1, 0).unwrap(), ForceOutcome::Revived);
        q.complete(1, 0).unwrap();
        assert_eq!(q.state(1), Some(State::Scraped));
    }

    #[test]
    fn refuses_unfinished_import() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        std::fs::write(d.path().join(IMPORTING), b"").unwrap();
        assert!(Queue::open(d.path(), params()).is_err());
    }

    #[test]
    fn crash_before_first_checkpoint_still_recovers() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = q(&d);
            q.add(5, 0).unwrap();
            q.sync().unwrap();
            // A compaction finished its files but not its checkpoint.
            write_gen(d.path(), 1);
        }
        let mut q: Queue = q(&d);
        assert_eq!(q.info().generation, 0);
        assert_eq!(drain(&mut q), vec![5]);
    }
}
