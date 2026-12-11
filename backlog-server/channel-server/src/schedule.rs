//! The near-heap/hour-file schedule.
//!
//! Each tier has a cursor ([`TierCursor`]) naming the hour whose entries
//! are in the in-RAM heap and the near-segment file the heap is rebuilt
//! from. Entries due up to the end of that hour (including everything
//! past due) live in the heap and are appended to the near segment;
//! later entries live in append-only hour files
//! `sched/<tier>/<hour>.seg`. When the heap runs dry and the clock has
//! passed the end of the cursor hour, [`Schedule::pop`] advances the
//! cursor, loads the next hour file into the heap and appends its
//! entries to the near segment, never crossing [`NEAR_HEAP_CAP`].
//!
//! ## File layout
//!
//! Every file starts with a [`Header`] of [`FileKind::SchedNear`] or
//! [`FileKind::SchedHour`], followed by fixed-size entries `(id u128 LE,
//! due u32 LE, seq u32 LE)`. A torn final entry is ignored on read; a
//! bad header is an error.
//!
//! ## Validity
//!
//! The schedule does not know a channel's record. Callers pass a
//! `live(id, tier, due, seq)` predicate; an entry that is not live stays
//! in the files until a checkpoint drops it. Pop does not delete popped
//! entries from the near segment: a crash before the record changes
//! re-delivers them, as it should. [`Schedule::checkpoint`] rewrites the
//! near segment with the live entries that are either still in the heap
//! or leased, deletes hour files behind the cursor and fsyncs every hour
//! file appended to since the last checkpoint, so the caller may then
//! truncate the WAL.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use backlog_core::fileformat::{FileKind, HEADER_LEN, Header, KeyType, MAGIC};
use backlog_core::fsutil::fsync_dir;

use crate::id::ChannelId;
use crate::manifest::TierCursor;

/// Seconds in a scheduling hour.
const HOUR_SECS: u32 = 3600;
/// Bytes of one fixed schedule entry.
const ENTRY_LEN: usize = 24;
/// The near heap cap from the global constraints: 10,000,000 entries.
pub const NEAR_HEAP_CAP: usize = 10_000_000;

/// Schedule configuration.
#[derive(Debug, Clone, Copy)]
pub struct ScheduleConfig {
    /// Number of tiers.
    pub tiers: u8,
    /// Stop loading hour files once the heap holds this many entries.
    pub heap_cap: usize,
    /// Directory prefix of a tier's files, `sched` for the schedule
    /// and `due` for the soft-unavailable due index.
    pub near_prefix: &'static str,
}

impl Default for ScheduleConfig {
    fn default() -> ScheduleConfig {
        ScheduleConfig {
            tiers: 0,
            heap_cap: NEAR_HEAP_CAP,
            near_prefix: "sched",
        }
    }
}

/// One entry as stored on disk: `(due, id, seq)`.
type Entry3 = (u32, u128, u32);

/// One schedule file captured by [`Schedule::stats_view`], with the
/// byte length it had when the owner built the view. A scan reads at
/// most that many bytes, so entries appended afterwards are ignored
/// and the count is a point-in-time estimate.
#[derive(Debug, Clone)]
pub struct StatsFile {
    /// The file's path.
    pub path: PathBuf,
    /// Whether it is a near segment or an hour file.
    pub kind: FileKind,
    /// Its length in bytes at capture time; 0 when it did not exist.
    pub len: u64,
}

/// One tier's schedule files at one point in time.
#[derive(Debug, Clone, Default)]
pub struct TierStats {
    /// The near segment followed by the hour files ahead of the cursor.
    pub files: Vec<StatsFile>,
}

/// One tier's cursor, heap and open files.
struct TierState {
    cursor: TierCursor,
    heap: BinaryHeap<Reverse<(u32, u128, u32)>>,
    /// The entry each id has waiting in the heap. Two different entries
    /// for one id can coexist in the heap; this map holds the newer one.
    waiting: HashMap<ChannelId, (u32, u32)>,
    near_path: PathBuf,
    /// Append handle for the near segment, opened lazily and dropped
    /// when a checkpoint replaces the file.
    near_handle: Option<File>,
    /// Append handles of the hour files written since the last
    /// checkpoint, which a checkpoint fsyncs.
    hour_files: BTreeMap<u32, File>,
}

impl TierState {
    fn heap_len(&self) -> usize {
        self.heap.len()
    }

    /// The hour-file path of *hour*.
    fn hour_path(&self, hour: u32) -> PathBuf {
        self.near_path
            .parent()
            .unwrap_or(Path::new("."))
            .join(format!("{hour}.seg"))
    }

    /// Push an entry unless the identical one already waits in the heap.
    fn push(&mut self, due: u32, id: u128, seq: u32) {
        let key: ChannelId = ChannelId(id);
        if self.waiting.get(&key) == Some(&(due, seq)) {
            return;
        }
        self.waiting.insert(key, (due, seq));
        self.heap.push(Reverse((due, id, seq)));
    }

    fn append_near(&mut self, entries: &[Entry3]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut file: File = match self.near_handle.take() {
            Some(file) => file,
            None => open_append(&self.near_path, FileKind::SchedNear)?,
        };
        let mut bytes: Vec<u8> = Vec::with_capacity(entries.len() * ENTRY_LEN);
        for &(due, id, seq) in entries {
            encode_entry(&mut bytes, due, id, seq);
        }
        file.write_all(&bytes)?;
        self.near_handle = Some(file);
        Ok(())
    }

    fn append_hour(&mut self, hour: u32, entries: &[Entry3]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if !self.hour_files.contains_key(&hour) {
            let file: File =
                open_append(&self.hour_path(hour), FileKind::SchedHour)?;
            self.hour_files.insert(hour, file);
        }
        let file: &mut File = self
            .hour_files
            .get_mut(&hour)
            .expect("just inserted the hour file");
        let mut bytes: Vec<u8> = Vec::with_capacity(entries.len() * ENTRY_LEN);
        for &(due, id, seq) in entries {
            encode_entry(&mut bytes, due, id, seq);
        }
        file.write_all(&bytes)
    }
}

/// The schedule: one near heap per tier plus append-only hour files.
pub struct Schedule {
    config: ScheduleConfig,
    tiers: Vec<TierState>,
    /// The id of the last checkpoint job begun, naming its temporary
    /// files.
    next_job: u64,
    /// Hour-file handles taken by a begun checkpoint whose finish has
    /// not run. Every later job fsyncs them again, so a checkpoint
    /// that finishes first still covers them.
    unsynced: Vec<Arc<File>>,
}

impl Schedule {
    /// Open the schedule described by *cursors*. A tier with no cursor
    /// (or an empty near-file name) starts at `now / 3600` with a fresh
    /// near segment.
    pub fn open(
        dir: &Path,
        cursors: &[TierCursor],
        config: ScheduleConfig,
        now: u32,
    ) -> io::Result<Schedule> {
        let hour_now: u32 = now / HOUR_SECS;
        let mut tiers: Vec<TierState> =
            Vec::with_capacity(usize::from(config.tiers));
        for tier in 0..config.tiers {
            let cursor: TierCursor = cursors
                .get(usize::from(tier))
                .filter(|c| !c.near_file.is_empty())
                .cloned()
                .unwrap_or_else(|| TierCursor {
                    hour: hour_now,
                    near_file: format!(
                        "{}/{tier}/near.{hour_now:010}",
                        config.near_prefix
                    ),
                });
            let near_path: PathBuf = dir.join(&cursor.near_file);
            let entries: Vec<Entry3> =
                read_entries(&near_path, FileKind::SchedNear)?;
            let mut state: TierState = TierState {
                cursor,
                heap: BinaryHeap::with_capacity(entries.len()),
                waiting: HashMap::with_capacity(entries.len()),
                near_path,
                near_handle: None,
                hour_files: BTreeMap::new(),
            };
            for (due, id, seq) in entries {
                state.push(due, id, seq);
            }
            tiers.push(state);
        }
        Ok(Schedule {
            config,
            tiers,
            next_job: 0,
            unsynced: Vec::new(),
        })
    }

    /// Append an entry: a non-zero `due` is clamped to *now* with the
    /// server's clock; `due == 0` is kept, so a priority entry sorts
    /// before every past-due one. An entry inside the cursor hour goes
    /// to the near segment and the heap; a later one goes to its hour
    /// file.
    pub fn add(
        &mut self,
        tier: u8,
        id: ChannelId,
        due: u32,
        seq: u32,
        now: u32,
    ) -> io::Result<()> {
        let state: &mut TierState =
            self.tiers.get_mut(usize::from(tier)).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("tier {tier} is out of range"),
                )
            })?;
        let due: u32 = if due == 0 { 0 } else { due.max(now) };
        if state.waiting.get(&id) == Some(&(due, seq)) {
            return Ok(());
        }
        let entry: Entry3 = (due, id.0, seq);
        if due / HOUR_SECS <= state.cursor.hour {
            state.append_near(&[entry])?;
            state.push(due, id.0, seq);
        } else {
            state.append_hour(due / HOUR_SECS, &[entry])?;
        }
        Ok(())
    }

    /// Put an entry back on the heap without a file write. The near
    /// segment still holds it from its first `add`.
    pub fn requeue(&mut self, tier: u8, id: ChannelId, due: u32, seq: u32) {
        if let Some(state) = self.tiers.get_mut(usize::from(tier)) {
            state.push(due, id.0, seq);
        }
    }

    /// Forget every waiting entry for *id*: the next `pop` skips the
    /// heap entries, and the next checkpoint drops them from the near
    /// segment. The due index uses this when a channel leaves
    /// `soft_unavailable`.
    pub fn cancel(&mut self, tier: u8, id: ChannelId) {
        if let Some(state) = self.tiers.get_mut(usize::from(tier)) {
            state.waiting.remove(&id);
        }
    }

    /// Whether an entry for *id* waits in *tier*'s heap (not yet popped).
    pub fn in_heap(&self, tier: u8, id: ChannelId) -> bool {
        self.tiers
            .get(usize::from(tier))
            .is_some_and(|state| state.waiting.contains_key(&id))
    }

    /// Entries waiting in *tier*'s heap.
    pub fn heap_len(&self, tier: u8) -> usize {
        self.tiers
            .get(usize::from(tier))
            .map_or(0, TierState::heap_len)
    }

    /// Whether no tier holds an entry, on disk or in its heap. Used by
    /// `IMPORT.BEGIN` to refuse a store that still schedules anything.
    pub fn is_empty(&self) -> bool {
        for state in &self.tiers {
            if !state.waiting.is_empty() || !state.hour_files.is_empty() {
                return false;
            }
            let Some(parent) = state.near_path.parent() else {
                continue;
            };
            let Ok(dir) = fs::read_dir(parent) else {
                continue;
            };
            for entry in dir.flatten() {
                let path: PathBuf = entry.path();
                let has_body: bool = fs::metadata(&path)
                    .map(|meta| meta.len() > HEADER_LEN as u64)
                    .unwrap_or(false);
                if has_body {
                    return false;
                }
            }
        }
        true
    }

    /// Pop up to *n* due channels, walking *tier_order* and taking the
    /// earliest due first per tier. Dead entries and leased ids are
    /// skipped; an id is returned at most once per batch.
    pub fn pop(
        &mut self,
        tier_order: &[u8],
        n: usize,
        now: u32,
        live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool,
        leased: &dyn Fn(ChannelId) -> bool,
    ) -> Vec<(ChannelId, u8)> {
        let cap: usize = self.config.heap_cap;
        let mut out: Vec<(ChannelId, u8)> = Vec::new();
        let mut taken: HashSet<ChannelId> = HashSet::new();
        if n == 0 {
            return out;
        }
        for &tier in tier_order {
            if out.len() >= n {
                break;
            }
            let Some(state): Option<&mut TierState> =
                self.tiers.get_mut(usize::from(tier))
            else {
                continue;
            };
            loop {
                while out.len() < n {
                    let Some(Reverse((due, id, seq))) =
                        state.heap.peek().copied()
                    else {
                        break;
                    };
                    if due > now {
                        break;
                    }
                    state.heap.pop();
                    let key: ChannelId = ChannelId(id);
                    if state.waiting.get(&key) == Some(&(due, seq)) {
                        state.waiting.remove(&key);
                    }
                    if !live(key, tier, due, seq) {
                        continue;
                    }
                    if leased(key) || taken.contains(&key) {
                        continue;
                    }
                    taken.insert(key);
                    out.push((key, tier));
                }
                if out.len() >= n || now / HOUR_SECS <= state.cursor.hour {
                    break;
                }
                // The cursor hour is over: load the next hour file.
                if state.heap_len() >= cap {
                    break;
                }
                let next_hour: u32 = state.cursor.hour.saturating_add(1);
                let entries: Vec<Entry3> = match read_entries(
                    &state.hour_path(next_hour),
                    FileKind::SchedHour,
                ) {
                    Ok(entries) => entries,
                    Err(_) => break,
                };
                // Loading may take the heap past the cap once: an
                // hour file larger than the cap must still load when
                // the heap has drained, or the tier would stall.
                if state.append_near(&entries).is_err() {
                    break;
                }
                state.cursor.hour = next_hour;
                for (due, id, seq) in entries {
                    state.push(due, id, seq);
                }
            }
        }
        out
    }

    /// Live entries per tier over the near segments and the hour files
    /// ahead of the cursor.
    pub fn live_entries(
        &self,
        live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool,
    ) -> Vec<u64> {
        let mut counts: Vec<u64> = vec![0; self.tiers.len()];
        for (tier, state) in self.tiers.iter().enumerate() {
            let tier_u8: u8 = u8::try_from(tier).unwrap_or(u8::MAX);
            let near: Vec<Entry3> =
                read_entries(&state.near_path, FileKind::SchedNear)
                    .unwrap_or_default();
            for (due, id, seq) in near {
                if live(ChannelId(id), tier_u8, due, seq) {
                    counts[tier] += 1;
                }
            }
            let Some(parent) = state.near_path.parent() else {
                continue;
            };
            let Ok(dir) = fs::read_dir(parent) else {
                continue;
            };
            for entry in dir.flatten() {
                let path: PathBuf = entry.path();
                let Some(hour) = hour_file_hour(&path) else {
                    continue;
                };
                if hour <= state.cursor.hour {
                    continue;
                }
                let Ok(entries) = read_entries(&path, FileKind::SchedHour)
                else {
                    continue;
                };
                for (due, id, seq) in entries {
                    if live(ChannelId(id), tier_u8, due, seq) {
                        counts[tier] += 1;
                    }
                }
            }
        }
        counts
    }

    /// Capture, per tier, the near segment's path and current length
    /// and those of every hour file ahead of the cursor. The owner
    /// builds this without touching the files; [`read_stats_entries`]
    /// reads each one up to the captured length on a blocking thread.
    pub fn stats_view(&self) -> Vec<TierStats> {
        let mut out: Vec<TierStats> = Vec::with_capacity(self.tiers.len());
        for state in &self.tiers {
            let mut files: Vec<StatsFile> =
                vec![stats_file(&state.near_path, FileKind::SchedNear)];
            if let Some(parent) = state.near_path.parent()
                && let Ok(dir) = fs::read_dir(parent)
            {
                for entry in dir.flatten() {
                    let path: PathBuf = entry.path();
                    let Some(hour) = hour_file_hour(&path) else {
                        continue;
                    };
                    if hour <= state.cursor.hour {
                        continue;
                    }
                    files.push(stats_file(&path, FileKind::SchedHour));
                }
            }
            out.push(TierStats { files });
        }
        out
    }

    /// Rewrite each near segment with its live, still-wanted entries,
    /// fsync the hour files written since the last checkpoint, delete
    /// hour files behind the cursor and return the new cursors.
    ///
    /// This is [`Schedule::begin_checkpoint`],
    /// [`ScheduleCheckpoint::run`] and [`Schedule::finish_checkpoint`]
    /// in one call. The server runs the middle step on a blocking
    /// thread instead, so the owner task is not held for it.
    pub fn checkpoint(
        &mut self,
        live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool,
        leased: &dyn Fn(ChannelId) -> bool,
    ) -> io::Result<Vec<TierCursor>> {
        let job: ScheduleCheckpoint = self.begin_checkpoint()?;
        let done: ScheduleCheckpointDone = job.run(live, leased)?;
        self.finish_checkpoint(done)
    }

    /// Capture what a checkpoint needs, without reading or writing a
    /// schedule file: each near segment's path and current length, a
    /// copy of each heap's waiting entries and the hour-file handles
    /// written since the last checkpoint.
    ///
    /// Entries appended to a near segment after this call lie past the
    /// captured length; [`Schedule::finish_checkpoint`] copies them
    /// into the rewritten segment.
    pub fn begin_checkpoint(&mut self) -> io::Result<ScheduleCheckpoint> {
        self.next_job = self.next_job.wrapping_add(1);
        let job_id: u64 = self.next_job;
        let mut tiers: Vec<TierJob> = Vec::with_capacity(self.tiers.len());
        let mut taken: Vec<File> = Vec::new();
        for (tier, state) in self.tiers.iter_mut().enumerate() {
            let near_len: u64 = match fs::metadata(&state.near_path) {
                Ok(meta) => meta.len(),
                Err(err) if err.kind() == io::ErrorKind::NotFound => 0,
                Err(err) => return Err(err),
            };
            tiers.push(TierJob {
                tier: u8::try_from(tier).unwrap_or(u8::MAX),
                near_path: state.near_path.clone(),
                near_len,
                tmp_path: job_tmp_path(&state.near_path, job_id),
                waiting: state.waiting.clone(),
            });
            taken.extend(std::mem::take(&mut state.hour_files).into_values());
        }
        self.unsynced.extend(taken.into_iter().map(Arc::new));
        Ok(ScheduleCheckpoint {
            tiers,
            hour_files: self.unsynced.clone(),
        })
    }

    /// Publish a checkpoint whose [`ScheduleCheckpoint::run`]
    /// succeeded: append to each rewritten near segment the entries
    /// added since [`Schedule::begin_checkpoint`], rename it over the
    /// live one, delete the hour files behind the cursor and return
    /// the cursors for the manifest.
    ///
    /// The caller must make sure no other checkpoint finished since
    /// the matching begin; [`crate::owner::Owner`] does with its
    /// checkpoint generation.
    pub fn finish_checkpoint(
        &mut self,
        done: ScheduleCheckpointDone,
    ) -> io::Result<Vec<TierCursor>> {
        if done.tiers.len() != self.tiers.len() {
            done.discard();
            return Err(io::Error::other(
                "checkpoint was taken with a different tier count",
            ));
        }
        let mut cursors: Vec<TierCursor> = Vec::with_capacity(self.tiers.len());
        let mut rest = done.tiers.into_iter();
        for state in self.tiers.iter_mut() {
            let tier: TierDone = rest.next().expect("tier counts match");
            if let Err(err) = publish_near(state, &tier) {
                let _ = fs::remove_file(&tier.tmp_path);
                for left in rest {
                    let _ = fs::remove_file(&left.tmp_path);
                }
                return Err(err);
            }
            remove_hour_files_before(state)?;
            cursors.push(state.cursor.clone());
        }
        // Every handle the job fsynced was taken before its begin; the
        // ones opened since are in `hour_files` again.
        self.unsynced.clear();
        Ok(cursors)
    }
}

/// One tier's part of a [`ScheduleCheckpoint`].
struct TierJob {
    tier: u8,
    near_path: PathBuf,
    /// The near segment's length at begin; later appends are copied
    /// over by [`Schedule::finish_checkpoint`].
    near_len: u64,
    /// Where the rewritten segment is written before the rename.
    tmp_path: PathBuf,
    /// The heap's waiting entries at begin.
    waiting: HashMap<ChannelId, (u32, u32)>,
}

/// The file work of one checkpoint, built by
/// [`Schedule::begin_checkpoint`] on the owner task and run with
/// [`ScheduleCheckpoint::run`] anywhere, typically a blocking thread.
pub struct ScheduleCheckpoint {
    tiers: Vec<TierJob>,
    /// Hour files to fsync: every handle written to before the begin
    /// that no finished checkpoint has fsynced yet.
    hour_files: Vec<Arc<File>>,
}

/// One rewritten near segment, waiting to be published.
struct TierDone {
    near_len: u64,
    tmp_path: PathBuf,
}

/// What [`ScheduleCheckpoint::run`] hands to
/// [`Schedule::finish_checkpoint`].
pub struct ScheduleCheckpointDone {
    tiers: Vec<TierDone>,
}

impl ScheduleCheckpointDone {
    /// Delete the rewritten segments of a checkpoint that will not be
    /// published.
    pub fn discard(self) {
        for tier in self.tiers {
            let _ = fs::remove_file(&tier.tmp_path);
        }
    }
}

impl ScheduleCheckpoint {
    /// Rewrite each near segment, as it was at begin, into a fsynced
    /// temporary file holding the live entries that were either in the
    /// heap or leased, and fsync the hour files.
    pub fn run(
        self,
        live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool,
        leased: &dyn Fn(ChannelId) -> bool,
    ) -> io::Result<ScheduleCheckpointDone> {
        let mut out: Vec<TierDone> = Vec::with_capacity(self.tiers.len());
        for job in &self.tiers {
            match rewrite_near(job, live, leased) {
                Ok(()) => out.push(TierDone {
                    near_len: job.near_len,
                    tmp_path: job.tmp_path.clone(),
                }),
                Err(err) => {
                    let _ = fs::remove_file(&job.tmp_path);
                    ScheduleCheckpointDone { tiers: out }.discard();
                    return Err(err);
                }
            }
        }
        let done: ScheduleCheckpointDone =
            ScheduleCheckpointDone { tiers: out };
        for file in &self.hour_files {
            if let Err(err) = file.sync_all() {
                done.discard();
                return Err(err);
            }
        }
        Ok(done)
    }
}

/// Write *job*'s rewritten near segment to its temporary path.
fn rewrite_near(
    job: &TierJob,
    live: &mut dyn FnMut(ChannelId, u8, u32, u32) -> bool,
    leased: &dyn Fn(ChannelId) -> bool,
) -> io::Result<()> {
    let on_disk: Vec<Entry3> =
        read_entries_upto(&job.near_path, FileKind::SchedNear, job.near_len)?;
    let mut kept: Vec<Entry3> = Vec::with_capacity(on_disk.len());
    let mut seen: HashSet<Entry3> =
        HashSet::with_capacity(on_disk.len() + job.waiting.len());
    for (due, id, seq) in on_disk {
        let key: ChannelId = ChannelId(id);
        let in_heap: bool = job.waiting.get(&key) == Some(&(due, seq));
        if !in_heap && !leased(key) {
            continue;
        }
        if !live(key, job.tier, due, seq) {
            continue;
        }
        if seen.insert((due, id, seq)) {
            kept.push((due, id, seq));
        }
    }
    // A requeued entry may live only in the heap.
    for (&id, &(due, seq)) in &job.waiting {
        if !live(id, job.tier, due, seq) {
            continue;
        }
        if seen.insert((due, id.0, seq)) {
            kept.push((due, id.0, seq));
        }
    }
    kept.sort_unstable();
    // A tier that never had an entry has no directory yet.
    if let Some(parent) = job.tmp_path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file: File = File::create(&job.tmp_path)?;
    file.write_all(&encode_file(FileKind::SchedNear, &kept))?;
    file.sync_all()
}

/// Append to *tier*'s rewritten segment the whole entries the live
/// segment gained past the captured length, fsync it and rename it
/// over the live segment. The append handle on the old file is
/// dropped, so the next add reopens the new one.
fn publish_near(state: &mut TierState, tier: &TierDone) -> io::Result<()> {
    let from: u64 = tier.near_len.max(HEADER_LEN as u64);
    let tail: Vec<u8> = read_tail(&state.near_path, from)?;
    if !tail.is_empty() {
        let mut file: File =
            OpenOptions::new().append(true).open(&tier.tmp_path)?;
        file.write_all(&tail)?;
        file.sync_all()?;
    }
    fs::rename(&tier.tmp_path, &state.near_path)?;
    state.near_handle = None;
    fsync_dir(state.near_path.parent().unwrap_or(Path::new(".")))
}

/// The whole entries of *path* from byte *from* on; a missing file or
/// one no longer than *from* has none.
fn read_tail(path: &Path, from: u64) -> io::Result<Vec<u8>> {
    let mut file: File = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    let len: u64 = file.metadata()?.len();
    if len <= from {
        return Ok(Vec::new());
    }
    file.seek(SeekFrom::Start(from))?;
    let mut tail: Vec<u8> =
        Vec::with_capacity(usize::try_from(len - from).unwrap_or(0));
    file.read_to_end(&mut tail)?;
    tail.truncate(tail.len() / ENTRY_LEN * ENTRY_LEN);
    Ok(tail)
}

/// The temporary path checkpoint job *job_id* rewrites *near* into.
/// Distinct per job, so a synchronous checkpoint never writes over
/// the file of one still running; the `.tmp` suffix lets a restart
/// remove a leftover.
fn job_tmp_path(near: &Path, job_id: u64) -> PathBuf {
    let mut name: std::ffi::OsString = near.as_os_str().to_owned();
    name.push(format!(".{job_id}.tmp"));
    PathBuf::from(name)
}

/// Delete `sched/<tier>/<hour>.seg` files with `hour < cursor.hour`.
fn remove_hour_files_before(state: &TierState) -> io::Result<()> {
    let Some(parent) = state.near_path.parent() else {
        return Ok(());
    };
    let dir = match fs::read_dir(parent) {
        Ok(dir) => dir,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    let mut removed: bool = false;
    for entry in dir {
        let path: PathBuf = entry?.path();
        let Some(hour) = hour_file_hour(&path) else {
            continue;
        };
        if hour < state.cursor.hour {
            fs::remove_file(&path)?;
            removed = true;
        }
    }
    if removed {
        fsync_dir(parent)?;
    }
    Ok(())
}

/// The hour of a `<hour>.seg` path, if it is one.
fn hour_file_hour(path: &Path) -> Option<u32> {
    if path.extension()? != "seg" {
        return None;
    }
    path.file_stem()?.to_str()?.parse::<u32>().ok()
}

fn encode_entry(out: &mut Vec<u8>, due: u32, id: u128, seq: u32) {
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(&due.to_le_bytes());
    out.extend_from_slice(&seq.to_le_bytes());
}

/// A whole schedule file: header plus entries, count in the header.
fn encode_file(kind: FileKind, entries: &[Entry3]) -> Vec<u8> {
    let mut header: Header = Header::new(kind);
    header.key_type = KeyType::U128;
    header.count = entries.len() as u64;
    let mut out: Vec<u8> =
        Vec::with_capacity(HEADER_LEN + entries.len() * ENTRY_LEN);
    out.extend_from_slice(&header.encode());
    for &(due, id, seq) in entries {
        encode_entry(&mut out, due, id, seq);
    }
    out
}

/// The path and current length of one schedule file, for
/// [`Schedule::stats_view`]. A missing file captures length 0.
fn stats_file(path: &Path, kind: FileKind) -> StatsFile {
    let len: u64 = fs::metadata(path).map(|meta| meta.len()).unwrap_or(0);
    StatsFile {
        path: path.to_path_buf(),
        kind,
        len,
    }
}

/// Read a captured schedule file, at most the length it had when the
/// view was built. A missing or unreadable file holds no entries; a
/// torn trailing entry is ignored. A bad header yields no entries:
/// `SCHEDSTATS` is an estimate and must not fail on a file that is
/// being rewritten.
pub fn read_stats_entries(file: &StatsFile) -> Vec<Entry3> {
    let Ok(bytes) = fs::read(&file.path) else {
        return Vec::new();
    };
    let limit: usize = usize::try_from(file.len).unwrap_or(usize::MAX);
    let bytes: &[u8] = &bytes[..bytes.len().min(limit)];
    decode_entries(bytes, file.kind).unwrap_or_default()
}

/// Read a schedule file. A missing file is empty; a bad header is an
/// error; a torn final entry is ignored.
fn read_entries(path: &Path, kind: FileKind) -> io::Result<Vec<Entry3>> {
    read_entries_upto(path, kind, u64::MAX)
}

/// [`read_entries`] over at most the first *limit* bytes of *path*.
fn read_entries_upto(
    path: &Path,
    kind: FileKind,
    limit: u64,
) -> io::Result<Vec<Entry3>> {
    let mut bytes: Vec<u8> = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    bytes.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    decode_entries(&bytes, kind).map_err(|err| {
        io::Error::new(err.kind(), format!("{}: {err}", path.display()))
    })
}

/// Decode a whole schedule file body. A short prefix that is zeros or
/// the start of a header is an empty file; a torn final entry is
/// ignored.
fn decode_entries(bytes: &[u8], kind: FileKind) -> io::Result<Vec<Entry3>> {
    // Shorter than a header and either zeros or the start of a header:
    // a crash while the file was being created (the header is not
    // fsynced on creation); it holds no entries yet. Other short
    // content is damage and fails the header decode below.
    if bytes.len() < HEADER_LEN {
        let prefix: usize = bytes.len().min(MAGIC.len());
        if bytes.iter().all(|&b| b == 0) || bytes[..prefix] == MAGIC[..prefix] {
            return Ok(Vec::new());
        }
    }
    let header: Header = Header::decode(bytes).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("schedule file: {err}"),
        )
    })?;
    if header.kind != kind {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "schedule file header names {:?}, expected {kind:?}",
                header.kind
            ),
        ));
    }
    let body: &[u8] = &bytes[HEADER_LEN..];
    let count: usize = body.len() / ENTRY_LEN;
    let mut entries: Vec<Entry3> = Vec::with_capacity(count);
    for chunk in body.chunks_exact(ENTRY_LEN) {
        entries.push(decode_entry(chunk));
    }
    Ok(entries)
}

fn decode_entry(chunk: &[u8]) -> Entry3 {
    let id: u128 =
        u128::from_le_bytes(chunk[0..16].try_into().expect("16 id bytes"));
    let due: u32 =
        u32::from_le_bytes(chunk[16..20].try_into().expect("4 due bytes"));
    let seq: u32 =
        u32::from_le_bytes(chunk[20..24].try_into().expect("4 seq bytes"));
    (due, id, seq)
}

/// Open *path* for appending, creating it with a *kind* header first.
fn open_append(path: &Path, kind: FileKind) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    if !path.exists() {
        let mut header: Header = Header::new(kind);
        header.key_type = KeyType::U128;
        let mut file: File = File::create(path)?;
        file.write_all(&header.encode())?;
    }
    OpenOptions::new().append(true).open(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    const H: u32 = HOUR_SECS;

    fn always_live(_: ChannelId, _: u8, _: u32, _: u32) -> bool {
        true
    }

    fn never_leased(_: ChannelId) -> bool {
        false
    }

    fn id(n: u128) -> ChannelId {
        ChannelId(n)
    }

    fn config(tiers: u8) -> ScheduleConfig {
        ScheduleConfig {
            tiers,
            ..ScheduleConfig::default()
        }
    }

    fn open(dir: &Path, now: u32) -> Schedule {
        Schedule::open(dir, &[], config(1), now).unwrap()
    }

    #[test]
    fn pops_earliest_due_first() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut sched: Schedule = open(d.path(), 0);
        sched.add(0, id(1), 50, 1, 0).unwrap();
        sched.add(0, id(2), 10, 1, 0).unwrap();
        sched.add(0, id(3), 99, 1, 0).unwrap();

        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 3, 1_000, &mut always_live, &never_leased);
        assert_eq!(popped, vec![(id(2), 0), (id(1), 0), (id(3), 0)]);
    }

    #[test]
    fn past_due_and_zero_due_are_popped() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut sched: Schedule = open(d.path(), 0);
        sched.add(0, id(1), 0, 1, 0).unwrap();
        sched.add(0, id(2), 100, 1, 0).unwrap();
        sched.add(0, id(3), 3 * H, 1, 0).unwrap();

        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, 10 * H, &mut always_live, &never_leased);
        assert_eq!(popped, vec![(id(1), 0), (id(2), 0), (id(3), 0)]);
    }

    #[test]
    fn zero_due_sorts_before_past_due() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 5_000;
        let mut sched: Schedule = open(d.path(), now);
        // A priority entry (due 0) and an ordinary one due now.
        sched.add(0, id(1), now, 1, now).unwrap();
        sched.add(0, id(2), 0, 1, now).unwrap();

        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now, &mut always_live, &never_leased);
        assert_eq!(
            popped,
            vec![(id(2), 0), (id(1), 0)],
            "a due-zero entry did not sort first"
        );
    }

    #[test]
    fn future_entries_wait() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 0;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), H + 5, 1, now).unwrap();
        assert_eq!(sched.heap_len(0), 0);

        let early: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now, &mut always_live, &never_leased);
        assert!(early.is_empty(), "{early:?}");

        let later: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, 2 * H, &mut always_live, &never_leased);
        assert_eq!(later, vec![(id(1), 0)]);
    }

    #[test]
    fn dead_and_duplicate_entries_skipped() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 1_000;
        let mut sched: Schedule = open(d.path(), now);
        // Two entries for id 1: only the second is live.
        sched.add(0, id(1), now, 1, now).unwrap();
        sched.add(0, id(1), now, 2, now).unwrap();
        // Two entries for id 2, both "live", to exercise batch dedupe.
        sched.add(0, id(2), now + 1, 1, now).unwrap();
        sched.add(0, id(2), now + 2, 2, now).unwrap();

        let mut live = |id: ChannelId, _t: u8, _due: u32, seq: u32| {
            if id == ChannelId(1) { seq == 2 } else { true }
        };
        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now + 5, &mut live, &never_leased);
        assert_eq!(popped, vec![(id(1), 0), (id(2), 0)]);
    }

    #[test]
    fn server_clock_clamps_due() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 5_000;
        let mut sched: Schedule = open(d.path(), now);
        // A non-zero past due is clamped to the server clock.
        sched.add(0, id(1), 1, 1, now).unwrap();

        let too_early: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now - 1, &mut always_live, &never_leased);
        assert!(too_early.is_empty(), "{too_early:?}");

        let on_time: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now, &mut always_live, &never_leased);
        assert_eq!(on_time, vec![(id(1), 0)]);
    }

    #[test]
    fn identical_add_is_noop() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 1_000;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), now + 5, 7, now).unwrap();
        sched.add(0, id(1), now + 5, 7, now).unwrap();
        sched.add(0, id(1), now + 5, 7, now).unwrap();
        assert_eq!(sched.heap_len(0), 1);

        let cursors: Vec<TierCursor> =
            sched.checkpoint(&mut always_live, &never_leased).unwrap();
        let counts: Vec<u64> = sched.live_entries(&mut always_live);
        assert_eq!(counts, vec![1]);

        let reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(1), now).unwrap();
        assert_eq!(reopened.heap_len(0), 1);
    }

    #[test]
    fn in_heap_false_after_pop() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 1_000;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), now, 1, now).unwrap();
        assert!(sched.in_heap(0, id(1)));
        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 1, now, &mut always_live, &never_leased);
        assert_eq!(popped.len(), 1);
        assert!(!sched.in_heap(0, id(1)));
    }

    #[test]
    fn live_entries_counts_heap_and_files() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 0;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), now, 1, now).unwrap();
        sched.add(0, id(2), now + 1, 1, now).unwrap();
        sched.add(0, id(3), H + 1, 1, now).unwrap();
        sched.add(0, id(4), H + 2, 1, now).unwrap();
        sched.add(0, id(5), 2 * H + 1, 1, now).unwrap();

        assert_eq!(sched.live_entries(&mut always_live), vec![5]);

        let mut live =
            |id: ChannelId, _t: u8, _d: u32, _s: u32| id != ChannelId(3);
        assert_eq!(sched.live_entries(&mut live), vec![4]);
    }

    #[test]
    fn checkpoint_drops_dead_keeps_leased() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 1_000;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), now, 1, now).unwrap();
        sched.add(0, id(2), now, 1, now).unwrap();
        sched.add(0, id(4), now + 200, 1, now).unwrap();

        // Pop all three; id 1 is leased afterwards, id 2 is consumed.
        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now + 300, &mut always_live, &never_leased);
        assert_eq!(popped.len(), 3);
        let leased = |id: ChannelId| id == ChannelId(1);
        let cursors: Vec<TierCursor> =
            sched.checkpoint(&mut always_live, &leased).unwrap();

        let reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(1), now + 300).unwrap();
        assert_eq!(reopened.heap_len(0), 1);
        assert!(reopened.in_heap(0, id(1)));
        assert!(!reopened.in_heap(0, id(2)));
        assert!(!reopened.in_heap(0, id(4)));
    }

    #[test]
    fn hour_file_loaded_when_cursor_advances() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 0;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), H + 10, 1, now).unwrap();
        assert_eq!(sched.heap_len(0), 0);
        assert!(!sched.in_heap(0, id(1)));

        let too_early: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, now, &mut always_live, &never_leased);
        assert!(too_early.is_empty());

        let later: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, H + 20, &mut always_live, &never_leased);
        assert_eq!(later, vec![(id(1), 0)]);
        assert_eq!(sched.live_entries(&mut always_live), vec![1]);
        let cursors: Vec<TierCursor> =
            sched.checkpoint(&mut always_live, &never_leased).unwrap();
        assert_eq!(cursors[0].hour, 1);
    }

    #[test]
    fn torn_last_entry_ignored() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 1_000;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), now + 5, 1, now).unwrap();
        let cursors: Vec<TierCursor> =
            sched.checkpoint(&mut always_live, &never_leased).unwrap();

        let near: PathBuf = d.path().join(&cursors[0].near_file);
        let mut bytes: Vec<u8> = fs::read(&near).unwrap();
        bytes.extend_from_slice(&[0xAB; 7]);
        fs::write(&near, &bytes).unwrap();

        let reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(1), now).unwrap();
        assert_eq!(reopened.heap_len(0), 1);
    }

    #[test]
    fn bad_header_is_error() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let near: PathBuf = d.path().join("sched/0/near.0000000000");
        fs::create_dir_all(near.parent().unwrap()).unwrap();
        fs::write(&near, b"not a schedule file at all").unwrap();
        let cursor: TierCursor = TierCursor {
            hour: 0,
            near_file: "sched/0/near.0000000000".to_string(),
        };
        let result: io::Result<Schedule> =
            Schedule::open(d.path(), &[cursor], config(1), 0);
        assert!(result.is_err());
    }

    #[test]
    fn heap_cap_stops_loading() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 0;
        let cfg: ScheduleConfig = ScheduleConfig {
            tiers: 1,
            heap_cap: 100,
            ..ScheduleConfig::default()
        };
        let mut sched: Schedule =
            Schedule::open(d.path(), &[], cfg, now).unwrap();
        // Hour 1 alone is larger than the cap.
        for n in 0..150u128 {
            sched.add(0, id(n + 1), H + 10, 1, now).unwrap();
        }
        for n in 0..10u128 {
            sched.add(0, id(n + 1000), 2 * H + 10, 1, now).unwrap();
        }
        // The heap is empty, so hour 1 loads even though it overshoots
        // the cap; hour 2 then waits while the heap is at or over it.
        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 10, 3 * H, &mut always_live, &never_leased);
        assert_eq!(popped.len(), 10);
        assert!(popped.iter().all(|(c, _)| c.0 <= 150));
        assert_eq!(sched.heap_len(0), 140);
        // Draining the heap lets hour 2 load.
        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 1000, 3 * H, &mut always_live, &never_leased);
        assert_eq!(popped.len(), 150);
        assert_eq!(sched.heap_len(0), 0);
    }

    #[test]
    fn checkpoint_fresh_tiers_without_entries() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut sched: Schedule =
            Schedule::open(d.path(), &[], config(3), 0).unwrap();
        sched.add(1, id(1), 10, 1, 0).unwrap();
        let cursors: Vec<TierCursor> =
            sched.checkpoint(&mut always_live, &never_leased).unwrap();
        assert_eq!(cursors.len(), 3);
        let reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(3), 0).unwrap();
        assert!(reopened.in_heap(1, id(1)));
        assert_eq!(reopened.heap_len(0), 0);
        assert_eq!(reopened.heap_len(2), 0);
    }

    #[test]
    fn short_file_from_crashed_create_is_empty() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let path: PathBuf = d.path().join("sched/0/5.seg");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, [0u8; 10]).unwrap();
        assert!(read_entries(&path, FileKind::SchedHour).unwrap().is_empty());
        fs::write(&path, &MAGIC[..3]).unwrap();
        assert!(read_entries(&path, FileKind::SchedHour).unwrap().is_empty());
    }

    #[test]
    fn restart_rebuilds_heap() {
        const N: u128 = 1_000_000;
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 472_222 * H;
        let mut sched: Schedule = open(d.path(), now);
        for n in 0..N {
            let due: u32 = now + (n % u128::from(H)) as u32;
            sched.add(0, id(n), due, 0, now).unwrap();
        }
        let cursors: Vec<TierCursor> =
            sched.checkpoint(&mut always_live, &never_leased).unwrap();
        drop(sched);

        let mut reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(1), now).unwrap();
        assert_eq!(reopened.heap_len(0), N as usize);

        let popped: Vec<(ChannelId, u8)> = reopened.pop(
            &[0],
            N as usize,
            now + H,
            &mut always_live,
            &never_leased,
        );
        assert_eq!(popped.len(), N as usize);
        let mut expected: Vec<(u32, u128)> = (0..N)
            .map(|n| (now + (n % u128::from(H)) as u32, n))
            .collect();
        expected.sort_unstable();
        let got: Vec<u128> = popped.iter().map(|(id, _)| id.0).collect();
        let want: Vec<u128> = expected.iter().map(|(_, id)| *id).collect();
        assert_eq!(got, want);
    }

    fn tmp_files(dir: &Path) -> Vec<PathBuf> {
        let mut out: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(dir).unwrap() {
            let path: PathBuf = entry.unwrap().path();
            if path.is_dir() {
                out.extend(tmp_files(&path));
            } else if path.extension().is_some_and(|ext| ext == "tmp") {
                out.push(path);
            }
        }
        out
    }

    #[test]
    fn adds_during_background_checkpoint_survive() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 100 * H;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), now, 1, now).unwrap();
        let job: ScheduleCheckpoint = sched.begin_checkpoint().unwrap();
        // The owner keeps adding while the job runs elsewhere.
        sched.add(0, id(2), now, 1, now).unwrap();
        sched.add(0, id(3), now + 2 * H, 1, now).unwrap();
        let done: ScheduleCheckpointDone =
            job.run(&mut always_live, &never_leased).unwrap();
        sched.add(0, id(4), now, 1, now).unwrap();
        let cursors: Vec<TierCursor> = sched.finish_checkpoint(done).unwrap();
        // After the finish adds go to the published segment.
        sched.add(0, id(5), now, 1, now).unwrap();
        assert!(tmp_files(d.path()).is_empty());

        let mut reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(1), now).unwrap();
        for n in [1, 2, 4, 5] {
            assert!(reopened.in_heap(0, id(n)), "entry {n} was lost");
        }
        assert!(!reopened.in_heap(0, id(3)));
        let mut popped: Vec<ChannelId> = reopened
            .pop(&[0], 10, now + 2 * H, &mut always_live, &never_leased)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        popped.sort();
        assert_eq!(popped, vec![id(1), id(2), id(3), id(4), id(5)]);
    }

    #[test]
    fn hour_loaded_during_background_checkpoint_survives() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 100 * H;
        let mut sched: Schedule = open(d.path(), now);
        sched.add(0, id(1), 101 * H + 5, 1, now).unwrap();
        sched.add(0, id(2), 101 * H + 6, 1, now).unwrap();
        sched.add(0, id(3), 102 * H + 5, 1, now).unwrap();
        let job: ScheduleCheckpoint = sched.begin_checkpoint().unwrap();
        // While the job runs the clock passes two hours: pop loads both
        // hour files into the heap and appends them to the near
        // segment, past the length the job captured.
        let later: u32 = 102 * H + 10;
        let popped: Vec<(ChannelId, u8)> =
            sched.pop(&[0], 3, later, &mut always_live, &never_leased);
        assert_eq!(popped.len(), 3);
        let done: ScheduleCheckpointDone =
            job.run(&mut always_live, &never_leased).unwrap();
        let cursors: Vec<TierCursor> = sched.finish_checkpoint(done).unwrap();
        assert_eq!(cursors[0].hour, 102);
        let hour_101: PathBuf = d.path().join("sched/0/101.seg");
        assert!(!hour_101.exists(), "the hour file behind the cursor stayed");

        // Popped but not yet re-scheduled: a restart re-delivers them,
        // which needs them in the near segment, as hour 101's file is
        // gone and hour 102's is behind the cursor.
        let reopened: Schedule =
            Schedule::open(d.path(), &cursors, config(1), later).unwrap();
        for n in [1, 2, 3] {
            assert!(reopened.in_heap(0, id(n)), "entry {n} was lost");
        }
    }

    #[test]
    fn discarded_checkpoint_leaves_no_files() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 100 * H;
        let mut sched: Schedule =
            Schedule::open(d.path(), &[], config(2), now).unwrap();
        sched.add(0, id(1), now, 1, now).unwrap();
        sched.add(1, id(2), now, 1, now).unwrap();
        let job: ScheduleCheckpoint = sched.begin_checkpoint().unwrap();
        let done: ScheduleCheckpointDone =
            job.run(&mut always_live, &never_leased).unwrap();
        assert_eq!(tmp_files(d.path()).len(), 2);
        done.discard();
        assert!(tmp_files(d.path()).is_empty());
    }
}
