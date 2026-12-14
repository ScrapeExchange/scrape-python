//! The [`AppHandler`] front end and the owner task.
//!
//! [`spawn_owner`] starts the single task that owns the [`Owner`]. It
//! drains queued commands in batches, executes each, and holds every
//! reply (reads included) plus every [`ScanJob`] until one
//! [`Store::sync_pending`] has made the whole batch durable: group
//! commit. It also runs the timers (lease expiry, checkpoint, merge
//! scheduler) in the same `select!`, so internal writers run between
//! batches. The [`ChannelApp`] handle can be shared between
//! connections: it never touches the owner's state and its INFO and
//! `/metrics` snapshots never block.

use std::path::Path;
use std::path::PathBuf;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
#[cfg(test)]
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use backlog_core::conn::{self, AppHandler, BoxFuture, ConnState};
use backlog_core::pacing::{Pacer, WritePacing};
use backlog_core::resp::Value;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{error, info, warn};

use crate::backpressure::over_soft;
use crate::commands::{Reply, Request, bulk, error_reply};
use crate::merge;
use crate::memstats::MemReadings;
use crate::metrics::{ChannelMetrics, ProcessStats, Snapshot};
use crate::owner::{CheckpointDone, CheckpointJob, Owner};
use crate::scan::{ScanJob, ScanOutcome};
use crate::store::{MergeDone, SyncMode};

/// Queue depth for commands waiting on the owner task.
const QUEUE_DEPTH: usize = 1_024;

/// Most commands one group-commit batch may hold.
const GROUP_COMMIT_MAX: usize = 256;

/// Most scans running at once. A scan holds a [`ScanView`], and while
/// it does, a commit to any partition the view holds clones that
/// partition's delta: a long scan can pin up to a whole delta's worth
/// of copies, and every extra concurrent scan another. Past the limit
/// a scan is refused with `-BUSY` before its view is kept.
///
/// [`ScanView`]: crate::store::ScanView
const MAX_SCANS: usize = 4;

/// How long a scan may run before the connection layer gives up on
/// it, when the caller does not say otherwise.
///
/// A scan runs on a blocking thread rather than behind the owner, so
/// it is not bounded by [`conn::OWNER_WAIT`]. `SCHEDSTATS` over the
/// production schedule reads tens of millions of entries and looks up
/// every one of their records, which needs far more than the default;
/// the bound is here so a wedged scan cannot hold a slot forever.
const DEFAULT_SCAN_WAIT: Duration = Duration::from_secs(30 * 60);

/// How long the connection layer waits for `CHANNEL.SNAPSHOT`. The
/// snapshot checkpoints the whole store on the owner task first, which
/// takes minutes on a full store; at the default 30 s the client gave
/// up while the server went on to make a snapshot nobody removed.
pub const SNAPSHOT_WAIT: Duration = Duration::from_secs(15 * 60);

/// How long shutdown waits for the snapshot seal and reclaim tasks
/// before leaving them detached.
const SHUTDOWN_JOIN_WAIT: Duration = Duration::from_secs(30);

/// One command's argument vector, the flag that abandons the work
/// behind it, and the channel its reply goes to.
type Command = (Vec<Vec<u8>>, Option<Arc<AtomicBool>>, oneshot::Sender<Value>);

/// Whether *args* asks for a scan, the commands that run off the
/// owner thread.
fn is_scan(args: &[Vec<u8>]) -> bool {
    matches!(
        Request::parse(args),
        Ok(Request::SchedStats
            | Request::IterState { .. }
            | Request::TopState { .. }
            | Request::SearchMeta { .. }
            | Request::ReapSoft)
    )
}

/// What a merge thread hands back to the owner loop.
struct MergeResult {
    partition: u8,
    outcome: std::io::Result<MergeDone>,
    seconds: f64,
}

/// An admitted `CHANNEL.SNAPSHOT` the owner loop still has to answer.
///
/// The sender is `Some` until the seal task takes it. [`Drop`] answers
/// a request that never reached the seal, so no early return can leave
/// the client waiting for `SNAPSHOT_WAIT`, and removes the staging
/// directory the request recorded, if any.
struct SnapshotRequest {
    reply: Option<oneshot::Sender<Value>>,
    staging: Option<PathBuf>,
    /// Why the request failed, for the reply [`Drop`] sends.
    reason: String,
}

impl SnapshotRequest {
    fn new(reply: oneshot::Sender<Value>) -> SnapshotRequest {
        SnapshotRequest {
            reply: Some(reply),
            staging: None,
            reason: "aborted".to_string(),
        }
    }

    /// Take the reply sender so the seal task can answer it.
    fn take(&mut self) -> Option<oneshot::Sender<Value>> {
        self.reply.take()
    }

    /// Take the staging path so the seal task owns its removal.
    fn take_staging(&mut self) -> Option<PathBuf> {
        self.staging.take()
    }

    /// Fail the request with *reason*; [`Drop`] sends the reply.
    fn fail(mut self, reason: &str) {
        self.reason = reason.to_string();
    }
}

impl Drop for SnapshotRequest {
    fn drop(&mut self) {
        if let Some(sender) = self.reply.take() {
            let message: String = format!("snapshot failed: {}", self.reason);
            let _ = sender.send(error_reply(&message));
        }
        if let Some(path) = self.staging.take() {
            let _ = std::fs::remove_dir_all(&path);
        }
    }
}

/// Where an admitted snapshot request is in its ride on a checkpoint.
enum SnapshotState {
    /// No request outstanding.
    Idle,
    /// Waiting for the next checkpoint to begin.
    Pending(SnapshotRequest),
    /// Attached to the checkpoint now running. The number counts the
    /// supersedes it has survived, so a second one is not retried.
    Riding(SnapshotRequest, u8),
    /// Linked, being fsynced and renamed by the seal task.
    Sealing,
}

/// What a finished checkpoint means for a request riding it.
enum CheckpointOutcome {
    /// The checkpoint published.
    Published,
    /// Another checkpoint or a reopen made it stale.
    Superseded,
    /// The begin, run or finish failed.
    Failed(String),
}

/// The owner loop's snapshot bookkeeping: the request's place in the
/// state machine, the seal task publishing it, the process-unique link
/// counter, and whether a linked snapshot is not yet sealed.
struct SnapshotSlot {
    state: SnapshotState,
    seal_task: Option<JoinHandle<()>>,
    counter: u64,
    in_flight: bool,
}

impl SnapshotSlot {
    fn idle() -> SnapshotSlot {
        SnapshotSlot {
            state: SnapshotState::Idle,
            seal_task: None,
            counter: 0,
            in_flight: false,
        }
    }
}

/// How the owner loop learns the data directory's free space. The
/// server passes a `statvfs` reader; tests inject a value.
pub use crate::owner::FreeSpace;

/// Test-only knobs for the owner loop. Nothing here exists in release
/// builds.
#[cfg(test)]
#[derive(Clone, Default, Debug)]
pub struct TestHooks {
    /// Free-space reading the merge scheduler uses instead of statvfs.
    pub free_space: Option<Arc<AtomicU64>>,
    /// Fail the next merge once (a one-way switch).
    pub fail_merge: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Where the owner publishes `Store::sync_count`.
    pub syncs: Option<Arc<AtomicU64>>,
    /// Block group-commit syncs until released.
    pub sync_gate: Option<Arc<SyncGate>>,
    /// Hold a command batch before it is drained, so a test can queue
    /// many commands into one batch.
    pub batch_gate: Option<Arc<BatchGate>>,
    /// Hold a checkpoint's background run before it starts, so a test
    /// can show the owner serves commands while one is in flight.
    pub checkpoint_gate: Option<Arc<BatchGate>>,
    /// Hold the snapshot seal after the link pass and before the
    /// rename, so a test can show the owner serves commands while a
    /// snapshot is sealing.
    pub snapshot_gate: Option<Arc<BatchGate>>,
    /// Fail the next checkpoint once, at the given phase.
    pub fail_checkpoint: Option<Arc<Mutex<Option<CheckpointPhase>>>>,
    /// Panic the next seal task once, after the rename.
    pub panic_seal: Option<Arc<AtomicBool>>,
    /// Panic the next reclaim sweep once, before it removes anything.
    pub panic_reclaim: Option<Arc<AtomicBool>>,
    /// The clock the snapshot link stamp uses; `now_seconds` is left
    /// alone, so lease expiry and INFO are untouched.
    pub snapshot_clock: Option<Arc<AtomicU64>>,
    /// Lease-expiry tick override.
    pub lease_tick: Option<Duration>,
    /// Reclaim-sweep tick override.
    pub reclaim_tick: Option<Duration>,
    /// `CHANNEL.SNAPSHOT` wait override.
    pub snapshot_wait: Option<Duration>,
    /// WAL rollover threshold override (tests make truncation
    /// observable).
    pub wal_segment_bytes: Option<u64>,
}

/// A one-shot gate a test can close around the batch fsync.
#[cfg(test)]
#[derive(Debug)]
pub struct SyncGate {
    /// Signalled once per batch that reaches the sync.
    pub entered: mpsc::UnboundedSender<()>,
    /// One permit releases one batch.
    pub release: tokio::sync::Semaphore,
}

/// A one-shot gate a test can close between receiving the first
/// command and draining the rest of the batch.
#[cfg(test)]
#[derive(Debug)]
pub struct BatchGate {
    /// Signalled when the owner has received the first command.
    pub entered: mpsc::UnboundedSender<()>,
    /// One permit releases one batch.
    pub release: tokio::sync::Semaphore,
}

/// The phase of a checkpoint a test can make fail once.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointPhase {
    /// Before the checkpoint begins on the owner.
    Begin,
    /// While the checkpoint's file rewrite runs off the owner.
    Run,
    /// When the finished checkpoint is published on the owner.
    Finish,
}

/// Take *phase* from a test's failure hook, if that is the armed phase.
#[cfg(test)]
fn take_phase(
    hook: &Option<Arc<Mutex<Option<CheckpointPhase>>>>,
    phase: CheckpointPhase,
) -> Option<CheckpointPhase> {
    let hook: &Arc<Mutex<Option<CheckpointPhase>>> = hook.as_ref()?;
    let mut slot = hook.lock().ok()?;
    if *slot == Some(phase) {
        *slot = None;
        return Some(phase);
    }
    None
}

/// Everything the owner loop needs beyond the [`Owner`] itself.
pub struct OwnerRuntime {
    /// Lease-expiry tick.
    pub lease_tick: Duration,
    /// Checkpoint period.
    pub checkpoint_interval: Duration,
    /// Merge scheduler period.
    pub merge_interval: Duration,
    /// Seconds a snapshot directory may live before the reclaim sweep
    /// removes it.
    pub snapshot_max_age: Duration,
    /// Reclaim sweep period; the first run is the startup sweep.
    pub reclaim_interval: Duration,
    /// How long the connection layer waits for `CHANNEL.SNAPSHOT`.
    pub snapshot_wait: Duration,
    /// Free space below which merges are skipped.
    pub reserve_bytes: u64,
    /// Fraction of partitions merges may rewrite while a snapshot is
    /// pinned.
    pub backup_merge_fraction: f64,
    /// Shared write pacer for merge output.
    pub pacer: Arc<Pacer>,
    /// The data directory (for free-space checks).
    pub data_dir: PathBuf,
    /// Runtime counters shared with `/metrics`.
    pub metrics: Arc<ChannelMetrics>,
    /// `--max-connections`, for the process families.
    pub connection_limit: u64,
    /// Free-space reader.
    pub free_space: FreeSpace,
    /// How long a scan may run before the connection layer gives up.
    pub scan_wait: Duration,
    /// Stop signal; the server flips it on SIGTERM/SIGINT.
    pub stop: watch::Receiver<bool>,
    /// The sender for [`OwnerRuntime::stop`], kept alive so the owner
    /// never sees a closed channel before a real shutdown.
    pub stop_tx: watch::Sender<bool>,
    /// Memory, fd and snapshot readings, refreshed off the owner by
    /// [`crate::memstats::spawn_sampler`] on the serving path only.
    pub mem: Arc<Mutex<MemReadings>>,
    #[cfg(test)]
    pub hooks: TestHooks,
}

impl OwnerRuntime {
    /// A runtime for embedded callers and the command tests: no merge
    /// ticks and no disk checks.
    pub fn standalone() -> OwnerRuntime {
        let (stop_tx, stop) = watch::channel(false);
        OwnerRuntime {
            lease_tick: Duration::from_secs(10),
            checkpoint_interval: Duration::from_secs(60),
            merge_interval: Duration::from_secs(3_600),
            snapshot_max_age: Duration::from_secs(3_600),
            reclaim_interval: Duration::from_secs(300),
            snapshot_wait: SNAPSHOT_WAIT,
            reserve_bytes: 0,
            backup_merge_fraction: 0.1,
            pacer: Pacer::new(WritePacing::default()),
            data_dir: PathBuf::new(),
            metrics: Arc::new(ChannelMetrics::new()),
            connection_limit: 4_096,
            scan_wait: DEFAULT_SCAN_WAIT,
            free_space: Arc::new(|_: &Path| u64::MAX),
            stop,
            stop_tx,
            mem: Arc::default(),
            #[cfg(test)]
            hooks: TestHooks::default(),
        }
    }
}

/// The shared handle the connection layer calls.
pub struct ChannelApp {
    tx: mpsc::Sender<Command>,
    info: Arc<Mutex<String>>,
    metrics: Arc<Mutex<String>>,
    /// How long a scan may run before the connection layer gives up.
    scan_wait: Duration,
    /// How long the connection layer waits for `CHANNEL.SNAPSHOT`.
    snapshot_wait: Duration,
}

/// The owner task's join handle, for a graceful shutdown.
pub struct OwnerTask {
    join: JoinHandle<()>,
}

impl OwnerTask {
    /// Wait for the owner to finish its current batch, fsync and
    /// checkpoint.
    pub async fn join(self) -> Result<(), tokio::task::JoinError> {
        self.join.await
    }
}

/// Start the task that owns *owner* and return the handler and its
/// join handle (the embedded/unit-test form; the server uses
/// [`spawn_owner_with`]).
pub fn spawn_owner(owner: Owner) -> (Arc<ChannelApp>, JoinHandle<()>) {
    let (app, task) = spawn_owner_with(owner, OwnerRuntime::standalone());
    (app, task.join)
}

/// Start the task that owns *owner* with an explicit runtime and
/// return the handler and the owner task handle.
pub fn spawn_owner_with(
    owner: Owner,
    rt: OwnerRuntime,
) -> (Arc<ChannelApp>, OwnerTask) {
    let (tx, mut rx) = mpsc::channel::<Command>(QUEUE_DEPTH);
    let (merge_tx, mut merge_rx) = mpsc::channel::<MergeResult>(4);
    let (ckpt_tx, mut ckpt_rx) = mpsc::channel::<CheckpointResult>(1);
    let info: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let metrics_body: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let cached_info: Arc<Mutex<String>> = Arc::clone(&info);
    let cached_metrics: Arc<Mutex<String>> = Arc::clone(&metrics_body);
    let scan_wait: Duration = rt.scan_wait;
    let snapshot_wait: Duration = rt.snapshot_wait;
    let handle: JoinHandle<()> = tokio::spawn(async move {
        let mut owner: Owner = owner;
        // The server runs Deferred: one fsync per batch, not per
        // command.
        owner.store.set_sync_mode(SyncMode::Deferred);
        owner.set_snapshot_limits(Arc::clone(&rt.free_space), rt.reserve_bytes);
        let mut backup_budget =
            crate::snapshot::BackupMergeBudget::new(rt.backup_merge_fraction);
        let metrics: Arc<ChannelMetrics> = Arc::clone(&rt.metrics);
        let scans: Arc<std::sync::atomic::AtomicUsize> =
            metrics.scans_running();
        let mut expired_total: u64 = 0;
        refresh_views(
            &cached_info,
            &cached_metrics,
            &owner,
            &rt,
            expired_total,
        );
        let mut snapshot_at: u32 = now_seconds();
        let mut lease_tick = interval(rt.lease_tick);
        let mut ckpt_tick = interval(rt.checkpoint_interval);
        let mut merge_tick = interval(rt.merge_interval);
        let mut reclaim_tick = interval(rt.reclaim_interval);
        for tick in [
            &mut lease_tick,
            &mut ckpt_tick,
            &mut merge_tick,
            &mut reclaim_tick,
        ] {
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        let mut merge_task: Option<JoinHandle<()>> = None;
        let mut last_partition: Option<u8> = None;
        // At most one checkpoint runs at a time; a tick or merge that
        // asks for one while it runs sets `ckpt_wanted`, and the next
        // starts when it finishes.
        let mut ckpt_task: Option<JoinHandle<()>> = None;
        let mut ckpt_wanted: bool = false;
        // The one outstanding snapshot request and the seal task that
        // publishes it. The request's guard answers it on every path
        // short of the seal.
        let mut snapshot: SnapshotSlot = SnapshotSlot::idle();
        // At most one reclaim sweep runs at a time; the first tick is
        // immediate, which is the startup sweep.
        let mut reclaim_task: Option<JoinHandle<Vec<(PathBuf, u64)>>> = None;
        let mut stop: watch::Receiver<bool> = rt.stop.clone();
        loop {
            tokio::select! {
                incoming = rx.recv() => {
                    let Some(first) = incoming else { break };
                    #[cfg(test)]
                    if let Some(gate) = &rt.hooks.batch_gate {
                        let _ = gate.entered.send(());
                        let permit = gate.release.acquire().await;
                        if let Ok(permit) = permit {
                            permit.forget();
                        }
                    }
                    let mut batch: Vec<Command> = vec![first];
                    while batch.len() < GROUP_COMMIT_MAX {
                        match rx.try_recv() {
                            Ok(cmd) => batch.push(cmd),
                            Err(_) => break,
                        }
                    }
                    let size: usize = batch.len();
                    let now: u32 = now_seconds();
                    let mut ready: Vec<Ready> = Vec::with_capacity(size);
                    let mut scans_ready: Vec<ScanReady> = Vec::new();
                    let mut snapshot_req: Option<SnapshotRequest> = None;
                    for (args, abandon, reply) in batch {
                        match Request::parse(&args) {
                            Ok(request) => {
                                match owner.dispatch(request, now) {
                                    Reply::Now(value) => {
                                        ready.push((reply, value));
                                    }
                                    Reply::Snapshot => {
                                        // Admitted and the slot is
                                        // claimed: the request rides
                                        // the next checkpoint.
                                        snapshot_req =
                                            Some(SnapshotRequest::new(reply));
                                    }
                                    Reply::Scan(job) => {
                                        scans_ready
                                            .push((reply, job, abandon));
                                    }
                                }
                            }
                            Err(text) => {
                                ready.push((reply, error_reply(text)));
                            }
                        }
                    }
                    // Nothing leaves the owner task before the batch
                    // is durable: not a read reply, not a scan.
                    #[cfg(test)]
                    if let Some(gate) = &rt.hooks.sync_gate {
                        let _ = gate.entered.send(());
                        let permit = gate.release.acquire().await;
                        if let Ok(permit) = permit {
                            permit.forget();
                        }
                    }
                    if let Err(err) = owner.store.sync_pending() {
                        fatal_sync(&err);
                    }
                    metrics.observe_batch(size);
                    #[cfg(test)]
                    if let Some(counter) = &rt.hooks.syncs {
                        counter.store(owner.store.sync_count(), Relaxed);
                    }
                    for (reply, value) in ready {
                        let _ = reply.send(value);
                    }
                    // Only now, with the batch durable, does the
                    // request become the one the loop waits on.
                    if let Some(req) = snapshot_req {
                        snapshot.state = SnapshotState::Pending(req);
                        ckpt_wanted = true;
                    }
                    if ckpt_wanted && ckpt_task.is_none() {
                        start_checkpoint(
                            &mut owner,
                            &rt,
                            &metrics,
                            &mut ckpt_task,
                            &mut ckpt_wanted,
                            &ckpt_tx,
                            &mut snapshot.state,
                        );
                    }
                    for (reply, job, abandon) in scans_ready {
                        spawn_scan(job, reply, abandon, &scans);
                    }
                    let dirty: bool = owner.take_views_dirty();
                    if dirty || now != snapshot_at {
                        refresh_views(
                            &cached_info,
                            &cached_metrics,
                            &owner,
                            &rt,
                            expired_total,
                        );
                        snapshot_at = now;
                    }
                }
                Some(done) = merge_rx.recv() => {
                    if finish_merge(&mut owner, &metrics, done) {
                        ckpt_wanted = true;
                    }
                    merge_task = None;
                    // Past the soft caps merges run back to back.
                    let caps = owner.config().caps;
                    if over_soft(
                        owner.store.delta_bytes(),
                        owner.store.wal_bytes(),
                        &caps,
                    ) {
                        start_merge(
                            &mut owner,
                            &rt,
                            &mut last_partition,
                            &mut merge_task,
                            &merge_tx,
                            &mut backup_budget,
                            snapshot.in_flight,
                        );
                    }
                    if ckpt_wanted && ckpt_task.is_none() {
                        start_checkpoint(
                            &mut owner,
                            &rt,
                            &metrics,
                            &mut ckpt_task,
                            &mut ckpt_wanted,
                            &ckpt_tx,
                            &mut snapshot.state,
                        );
                    }
                    refresh_views(
                        &cached_info,
                        &cached_metrics,
                        &owner,
                        &rt,
                        expired_total,
                    );
                }
                Some(done) = ckpt_rx.recv() => {
                    ckpt_task = None;
                    let outcome: CheckpointOutcome =
                        complete_checkpoint(&mut owner, &rt, &metrics, done);
                    apply_outcome(
                        &mut owner,
                        &rt,
                        &mut snapshot,
                        outcome,
                        &mut ckpt_wanted,
                    );
                    if ckpt_wanted && ckpt_task.is_none() {
                        start_checkpoint(
                            &mut owner,
                            &rt,
                            &metrics,
                            &mut ckpt_task,
                            &mut ckpt_wanted,
                            &ckpt_tx,
                            &mut snapshot.state,
                        );
                    }
                    refresh_views(
                        &cached_info,
                        &cached_metrics,
                        &owner,
                        &rt,
                        expired_total,
                    );
                }
                _ = lease_tick.tick() => {
                    let now: u32 = now_seconds();
                    let held_before: u64 =
                        owner.leases.leased_by_tier().iter().sum();
                    match owner.expire_leases(now) {
                        Ok(requeued) => {
                            if !requeued.is_empty() {
                                warn!(
                                    requeued = requeued.len(),
                                    "leases expired"
                                );
                            }
                        }
                        Err(err) => {
                            error!(error = %err, "lease expiry failed");
                        }
                    }
                    let held_after: u64 =
                        owner.leases.leased_by_tier().iter().sum();
                    expired_total += held_before.saturating_sub(held_after);
                    if let Err(err) = owner.store.sync_pending() {
                        fatal_sync(&err);
                    }
                }
                _ = ckpt_tick.tick() => {
                    ckpt_wanted = true;
                    if ckpt_task.is_none() {
                        start_checkpoint(
                            &mut owner,
                            &rt,
                            &metrics,
                            &mut ckpt_task,
                            &mut ckpt_wanted,
                            &ckpt_tx,
                            &mut snapshot.state,
                        );
                    }
                }
                _ = merge_tick.tick(), if merge_task.is_none() => {
                    start_merge(
                        &mut owner,
                        &rt,
                        &mut last_partition,
                        &mut merge_task,
                        &merge_tx,
                        &mut backup_budget,
                        snapshot.in_flight,
                    );
                }
                _ = reclaim_tick.tick(), if reclaim_task.is_none() => {
                    let data_dir: PathBuf = owner.store.dir().to_path_buf();
                    let now: u64 = snapshot_now(&rt);
                    let max_age: Duration = rt.snapshot_max_age;
                    #[cfg(test)]
                    let panic_reclaim: Option<Arc<AtomicBool>> =
                        rt.hooks.panic_reclaim.clone();
                    reclaim_task =
                        Some(tokio::task::spawn_blocking(move || {
                            #[cfg(test)]
                            if let Some(flag) = panic_reclaim
                                && flag.swap(false, Relaxed)
                            {
                                panic!("injected reclaim panic");
                            }
                            crate::snapshot::reclaim(&data_dir, now, max_age)
                        }));
                }
                joined = async {
                    reclaim_task.as_mut().unwrap().await
                }, if reclaim_task.is_some() => {
                    reclaim_task = None;
                    match joined {
                        Ok(removed) => {
                            let count: u64 = removed.len() as u64;
                            if count > 0 {
                                metrics.snapshots_reclaimed(count);
                            }
                            refresh_views(
                                &cached_info,
                                &cached_metrics,
                                &owner,
                                &rt,
                                expired_total,
                            );
                        }
                        Err(err) => {
                            warn!(
                                error = %err,
                                "snapshot reclaim task panicked"
                            );
                        }
                    }
                }
                joined = async {
                    snapshot.seal_task.as_mut().unwrap().await
                }, if snapshot.seal_task.is_some() => {
                    // Completion and panic both land here: the seal
                    // task holds no sender the owner keeps open.
                    snapshot.seal_task = None;
                    snapshot.in_flight = false;
                    snapshot.state = SnapshotState::Idle;
                    owner.release_snapshot_slot();
                    if let Err(err) = joined {
                        warn!(error = %err, "snapshot seal task panicked");
                    }
                }
                _ = stop.changed() => break,
            }
        }
        // Shut down: answer a request that will never get its
        // checkpoint before the drains below run, so the checkpoint
        // drain starts no link. A request already sealing is allowed
        // to finish; its handle is awaited after the drains.
        fail_waiting(&mut owner, &mut snapshot.state, "shutting down");
        // Finish an in-flight merge and checkpoint, fsync everything
        // and write the final checkpoint before returning.
        if let Some(task) = merge_task.take() {
            let _ = task.await;
            while let Ok(done) = merge_rx.try_recv() {
                finish_merge(&mut owner, &metrics, done);
            }
        }
        if let Some(task) = ckpt_task.take() {
            let _ = task.await;
            while let Ok(done) = ckpt_rx.try_recv() {
                let _ = complete_checkpoint(&mut owner, &rt, &metrics, done);
            }
        }
        // Let a sealing snapshot and a reclaim sweep finish, within a
        // bound so a wedged blocking thread cannot hold shutdown.
        if let Some(task) = snapshot.seal_task.take() {
            match tokio::time::timeout(SHUTDOWN_JOIN_WAIT, task).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    warn!(error = %err, "snapshot seal task panicked");
                }
                Err(_) => {
                    warn!("timed out awaiting the snapshot seal task");
                }
            }
        }
        if let Some(task) = reclaim_task.take() {
            match tokio::time::timeout(SHUTDOWN_JOIN_WAIT, task).await {
                Ok(Ok(_)) => {}
                Ok(Err(err)) => {
                    warn!(error = %err, "snapshot reclaim task panicked");
                }
                Err(_) => {
                    warn!("timed out awaiting the snapshot reclaim task");
                }
            }
        }
        if let Err(err) = owner.store.sync_pending() {
            fatal_sync(&err);
        }
        match owner.checkpoint() {
            Ok(()) => info!("checkpoint written at shutdown"),
            Err(err) => error!(error = %err, "final checkpoint failed"),
        }
        refresh_views(
            &cached_info,
            &cached_metrics,
            &owner,
            &rt,
            expired_total,
        );
    });
    (
        Arc::new(ChannelApp {
            tx,
            info,
            metrics: metrics_body,
            scan_wait,
            snapshot_wait,
        }),
        OwnerTask { join: handle },
    )
}

/// A reply the owner holds until the batch is durable.
type Ready = (oneshot::Sender<Value>, Value);

/// A scan whose reply waits for the batch's fsync, with the flag the
/// connection layer sets when the client goes away.
type ScanReady = (oneshot::Sender<Value>, ScanJob, Option<Arc<AtomicBool>>);

/// One fsync failure: the process must not acknowledge anything and
/// must not keep RAM ahead of disk. The WAL replay on restart is the
/// recovery; the process aborts, as PostgreSQL does on an fsync
/// failure, so the container's restart policy brings it back and
/// nothing has been acknowledged that is not durable.
pub(crate) fn fatal_sync(err: &crate::store::StoreError) -> ! {
    error!(error = %err, "group-commit fsync failed; aborting");
    std::process::abort()
}

/// Start one merge if the disk reserve allows it and a partition is
/// dirty. At most one merge runs at a time. *in_flight* counts a
/// snapshot that is linked but not yet sealed as a live snapshot for
/// the merge budget.
fn start_merge(
    owner: &mut Owner,
    rt: &OwnerRuntime,
    last_partition: &mut Option<u8>,
    merge_task: &mut Option<JoinHandle<()>>,
    merge_tx: &mpsc::Sender<MergeResult>,
    backup: &mut crate::snapshot::BackupMergeBudget,
    in_flight: bool,
) {
    if merge_task.is_some() {
        return;
    }
    let free: u64 = (rt.free_space)(&rt.data_dir);
    rt.metrics.set_fs_free(free);
    if free < rt.reserve_bytes {
        rt.metrics.merge_skipped("reserve");
        return;
    }
    let dirty: Vec<u8> = owner.store.dirty_partitions();
    let Some(partition) = next_partition(&dirty, *last_partition) else {
        return;
    };
    if !backup.allow(&rt.data_dir, partition, in_flight) {
        rt.metrics.merge_skipped("backup");
        return;
    }
    let job = match owner.store.freeze(partition) {
        Ok(job) => job,
        Err(err) => {
            warn!(partition, error = %err, "freeze failed");
            rt.metrics.merge_skipped("frozen");
            return;
        }
    };
    *last_partition = Some(partition);
    let pacer: Arc<Pacer> = Arc::clone(&rt.pacer);
    let tx: mpsc::Sender<MergeResult> = merge_tx.clone();
    #[cfg(test)]
    let fail_once = rt.hooks.fail_merge.clone();
    *merge_task = Some(tokio::spawn(async move {
        let started: Instant = Instant::now();
        let joined = tokio::task::spawn_blocking(move || {
            #[cfg(test)]
            if let Some(flag) = fail_once
                && flag.swap(false, Relaxed)
            {
                return Err(std::io::Error::other("injected merge failure"));
            }
            merge::run(job, &pacer)
        })
        .await;
        let outcome: std::io::Result<MergeDone> = match joined {
            Ok(result) => result,
            Err(err) => Err(std::io::Error::other(format!(
                "merge task panicked: {err}"
            ))),
        };
        let _ = tx
            .send(MergeResult {
                partition,
                outcome,
                seconds: started.elapsed().as_secs_f64(),
            })
            .await;
    }));
}

/// The dirty partition after *last*, wrapping to the smallest. Keeps
/// merges visiting partitions round-robin.
fn next_partition(dirty: &[u8], last: Option<u8>) -> Option<u8> {
    let after: Option<u8> = last.and_then(|last| {
        dirty.iter().copied().find(|partition| *partition > last)
    });
    after.or_else(|| dirty.first().copied())
}

/// Publish a finished merge or undo its freeze. Returns whether the
/// merge was published, so the caller starts a checkpoint to truncate
/// the WAL behind it.
fn finish_merge(
    owner: &mut Owner,
    metrics: &ChannelMetrics,
    done: MergeResult,
) -> bool {
    metrics.observe_merge(done.seconds);
    match done.outcome {
        Ok(merge_done) => match owner.store.publish(merge_done) {
            Ok(()) => {
                if let Err(err) = owner.store.sync_pending() {
                    fatal_sync(&err);
                }
                return true;
            }
            Err(err) => {
                metrics.merge_failed();
                error!(
                    partition = done.partition,
                    error = %err,
                    "publishing merge failed; retrying next tick"
                );
                unfreeze(owner, done.partition);
            }
        },
        Err(err) => {
            metrics.merge_failed();
            error!(
                partition = done.partition,
                error = %err,
                "merge failed; retrying next tick"
            );
            unfreeze(owner, done.partition);
        }
    }
    false
}

/// A checkpoint job's outcome and how long it ran off the owner task.
struct CheckpointResult {
    outcome: std::io::Result<CheckpointDone>,
    seconds: f64,
}

/// Begin a checkpoint on the owner task and run its file rewrite on
/// the blocking pool, so commands keep being served meanwhile.
///
/// A [`SnapshotState::Pending`] request becomes
/// [`SnapshotState::Riding`] on a successful begin. A failed begin
/// fails a waiting request here, because no completion event will
/// follow to do it.
fn start_checkpoint(
    owner: &mut Owner,
    rt: &OwnerRuntime,
    metrics: &ChannelMetrics,
    task: &mut Option<JoinHandle<()>>,
    wanted: &mut bool,
    tx: &mpsc::Sender<CheckpointResult>,
    state: &mut SnapshotState,
) {
    *wanted = false;
    #[cfg(test)]
    if take_phase(&rt.hooks.fail_checkpoint, CheckpointPhase::Begin)
        .is_some()
    {
        metrics.checkpoint_failed();
        error!("checkpoint failed");
        fail_waiting(owner, state, "injected checkpoint begin failure");
        return;
    }
    let job: CheckpointJob = match owner.begin_checkpoint() {
        Ok(job) => job,
        Err(err) => {
            metrics.checkpoint_failed();
            error!(error = %err, "checkpoint failed");
            fail_waiting(owner, state, &err.to_string());
            return;
        }
    };
    if let SnapshotState::Pending(req) =
        std::mem::replace(state, SnapshotState::Idle)
    {
        *state = SnapshotState::Riding(req, 0);
    }
    let tx: mpsc::Sender<CheckpointResult> = tx.clone();
    #[cfg(test)]
    let gate: Option<Arc<BatchGate>> = rt.hooks.checkpoint_gate.clone();
    #[cfg(test)]
    let fail_run: Option<Arc<Mutex<Option<CheckpointPhase>>>> =
        rt.hooks.fail_checkpoint.clone();
    #[cfg(not(test))]
    let _ = rt;
    *task = Some(tokio::spawn(async move {
        let started: Instant = Instant::now();
        #[cfg(test)]
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            if let Ok(permit) = gate.release.acquire().await {
                permit.forget();
            }
        }
        let joined = tokio::task::spawn_blocking(move || job.run()).await;
        let outcome: std::io::Result<CheckpointDone> = match joined {
            Ok(result) => result,
            Err(err) => Err(std::io::Error::other(format!(
                "checkpoint task panicked: {err}"
            ))),
        };
        #[cfg(test)]
        let outcome: std::io::Result<CheckpointDone> = match outcome {
            Ok(done) => {
                if take_phase(&fail_run, CheckpointPhase::Run).is_some() {
                    done.discard();
                    Err(std::io::Error::other(
                        "injected checkpoint run failure",
                    ))
                } else {
                    Ok(done)
                }
            }
            Err(err) => Err(err),
        };
        let _ = tx
            .send(CheckpointResult {
                outcome,
                seconds: started.elapsed().as_secs_f64(),
            })
            .await;
    }));
}

/// Fail a request waiting for a checkpoint that will never complete,
/// and release the slot it holds.
fn fail_waiting(owner: &mut Owner, state: &mut SnapshotState, reason: &str) {
    let current: SnapshotState =
        std::mem::replace(state, SnapshotState::Idle);
    match current {
        SnapshotState::Pending(req) | SnapshotState::Riding(req, _) => {
            req.fail(reason);
            owner.release_snapshot_slot();
        }
        other => *state = other,
    }
}

/// Publish a checkpoint whose background run finished.
fn complete_checkpoint(
    owner: &mut Owner,
    rt: &OwnerRuntime,
    metrics: &ChannelMetrics,
    done: CheckpointResult,
) -> CheckpointOutcome {
    metrics.observe_checkpoint_run(done.seconds);
    let result: CheckpointDone = match done.outcome {
        Ok(result) => result,
        Err(err) => {
            metrics.checkpoint_failed();
            error!(error = %err, "checkpoint failed");
            return CheckpointOutcome::Failed(err.to_string());
        }
    };
    let started: Instant = Instant::now();
    let outcome: CheckpointOutcome = match owner.finish_checkpoint(result) {
        Ok(true) => CheckpointOutcome::Published,
        Ok(false) => {
            info!("checkpoint superseded by a newer one; discarded");
            CheckpointOutcome::Superseded
        }
        Err(err) => {
            metrics.checkpoint_failed();
            error!(error = %err, "publishing checkpoint failed");
            CheckpointOutcome::Failed(err.to_string())
        }
    };
    metrics.observe_checkpoint_finish(started.elapsed().as_secs_f64());
    #[cfg(test)]
    if matches!(outcome, CheckpointOutcome::Published)
        && take_phase(&rt.hooks.fail_checkpoint, CheckpointPhase::Finish)
            .is_some()
    {
        return CheckpointOutcome::Failed(
            "injected checkpoint finish failure".to_string(),
        );
    }
    #[cfg(not(test))]
    let _ = rt;
    outcome
}

/// Act on a finished checkpoint for the outstanding snapshot request.
fn apply_outcome(
    owner: &mut Owner,
    rt: &OwnerRuntime,
    slot: &mut SnapshotSlot,
    outcome: CheckpointOutcome,
    ckpt_wanted: &mut bool,
) {
    let current: SnapshotState =
        std::mem::replace(&mut slot.state, SnapshotState::Idle);
    match (current, outcome) {
        (SnapshotState::Riding(mut req, _), CheckpointOutcome::Published) => {
            if req.reply.as_ref().is_none_or(|tx| tx.is_closed()) {
                // The client is gone: nobody will take a directory.
                req.reply = None;
                owner.release_snapshot_slot();
                return;
            }
            let now: u64 = snapshot_now(rt);
            let unique: u64 = slot.counter;
            slot.counter = slot.counter.wrapping_add(1);
            match crate::snapshot::link_staged(owner.store.dir(), now, unique) {
                Ok(staged) => {
                    req.staging = Some(staged.staging.clone());
                    let reply: oneshot::Sender<Value> =
                        req.take().expect("a request riding a checkpoint");
                    let staging: PathBuf = req
                        .take_staging()
                        .expect("the staging path just recorded");
                    drop(req);
                    slot.in_flight = true;
                    slot.state = SnapshotState::Sealing;
                    slot.seal_task = Some(spawn_seal(
                        rt,
                        owner.store.dir().to_path_buf(),
                        staged,
                        staging,
                        reply,
                    ));
                }
                Err(err) => {
                    req.fail(&err.to_string());
                    owner.release_snapshot_slot();
                }
            }
        }
        // One supersede retries on a later checkpoint; a second gives
        // up rather than looping for ever.
        (SnapshotState::Riding(req, 0), CheckpointOutcome::Superseded) => {
            slot.state = SnapshotState::Riding(req, 1);
            *ckpt_wanted = true;
        }
        (SnapshotState::Riding(req, _), CheckpointOutcome::Superseded) => {
            req.fail("superseded");
            owner.release_snapshot_slot();
        }
        // The checkpoint did not start after the request, so it does
        // not count; the request keeps waiting for the next one. The
        // same holds when that earlier checkpoint fails: its run began
        // before the request, so its failure says nothing about the
        // checkpoint the request still needs.
        (SnapshotState::Pending(req), CheckpointOutcome::Published)
        | (SnapshotState::Pending(req), CheckpointOutcome::Failed(_)) => {
            slot.state = SnapshotState::Pending(req);
        }
        (SnapshotState::Riding(req, _), CheckpointOutcome::Failed(err)) => {
            req.fail(&err);
            owner.release_snapshot_slot();
        }
        (other, _) => slot.state = other,
    }
}

/// The clock the link stamp uses: a test may inject one without
/// touching lease expiry or INFO.
fn snapshot_now(rt: &OwnerRuntime) -> u64 {
    #[cfg(test)]
    if let Some(clock) = &rt.hooks.snapshot_clock {
        return clock.load(Relaxed);
    }
    #[cfg(not(test))]
    let _ = rt;
    u64::from(now_seconds())
}

/// Removes a snapshot's directory if the seal task unwinds before it
/// has answered the client. `published` is set once the rename
/// happened, `staging` before it.
struct SealGuard {
    staging: Option<PathBuf>,
    published: Option<PathBuf>,
}

impl Drop for SealGuard {
    fn drop(&mut self) {
        if let Some(path) = self.published.take() {
            let _ = std::fs::remove_dir_all(&path);
        } else if let Some(path) = self.staging.take() {
            let _ = std::fs::remove_dir_all(&path);
        }
    }
}

/// Seal a staged snapshot off the owner task and answer the client.
///
/// A failed send removes the published directory, as f2473a0 does: the
/// client will never copy or remove it, and while it exists merges are
/// capped. A panic removes whatever the seal left behind.
fn spawn_seal(
    rt: &OwnerRuntime,
    data_dir: PathBuf,
    staged: crate::snapshot::Staged,
    staging: PathBuf,
    reply: oneshot::Sender<Value>,
) -> JoinHandle<()> {
    #[cfg(test)]
    let gate: Option<Arc<BatchGate>> = rt.hooks.snapshot_gate.clone();
    #[cfg(test)]
    let panic_seal: Option<Arc<AtomicBool>> = rt.hooks.panic_seal.clone();
    #[cfg(not(test))]
    let _ = rt;
    tokio::spawn(async move {
        #[cfg(test)]
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            if let Ok(permit) = gate.release.acquire().await {
                permit.forget();
            }
        }
        let mut guard: SealGuard = SealGuard {
            staging: Some(staging),
            published: None,
        };
        let sealed = tokio::task::spawn_blocking(move || {
            crate::snapshot::seal(&data_dir, staged)
        })
        .await;
        let path: PathBuf = match sealed {
            Ok(Ok(path)) => path,
            Ok(Err(err)) => {
                let _ = reply
                    .send(error_reply(format!("snapshot failed: {err}")));
                return;
            }
            Err(err) => {
                let _ = reply.send(error_reply(format!(
                    "snapshot failed: seal task panicked: {err}"
                )));
                return;
            }
        };
        guard.published = Some(path.clone());
        #[cfg(test)]
        if let Some(flag) = panic_seal
            && flag.swap(false, Relaxed)
        {
            panic!("injected seal panic");
        }
        if reply.send(bulk(&path.to_string_lossy())).is_err() {
            // The client is gone; the guard removes the directory.
            return;
        }
        // Delivered: the snapshot belongs to the client now.
        guard.published = None;
        guard.staging = None;
    })
}

/// Put a failed merge's frozen delta back into the live one, unless
/// the publish already dropped it.
fn unfreeze(owner: &mut Owner, partition: u8) {
    if let Err(err) = owner.store.unfreeze(partition)
        && !matches!(err, crate::store::StoreError::NotFrozen(_))
    {
        error!(
            partition,
            error = %err,
            "unfreezing a failed merge failed"
        );
    }
}

/// Run one scan on the blocking pool and reply from there.
fn spawn_scan(
    mut job: ScanJob,
    reply: oneshot::Sender<Value>,
    abandon: Option<Arc<AtomicBool>>,
    running: &Arc<std::sync::atomic::AtomicUsize>,
) {
    use std::sync::atomic::Ordering::Relaxed;
    if running.fetch_add(1, Relaxed) >= MAX_SCANS {
        running.fetch_sub(1, Relaxed);
        // Dropping the job releases its view.
        drop(job);
        let _ = reply
            .send(Value::Error("BUSY too many scans in progress".to_string()));
        return;
    }
    let running: Arc<std::sync::atomic::AtomicUsize> = Arc::clone(running);
    if let Some(flag) = abandon {
        job.set_cancel(flag);
    }
    tokio::spawn(async move {
        let outcome: Result<ScanOutcome, tokio::task::JoinError> =
            tokio::task::spawn_blocking(move || job.run_outcome()).await;
        // The view is gone with the job.
        running.fetch_sub(1, Relaxed);
        match outcome {
            Ok(ScanOutcome::Reply(value)) => {
                let _ = reply.send(value);
            }
            Err(err) => {
                let _ = reply.send(error_reply(format!("scan failed: {err}")));
            }
        }
    });
}

fn set_snapshot(cached: &Mutex<String>, owner: &Owner) {
    if let Ok(mut body) = cached.lock() {
        *body = info_section(owner);
    }
}

/// Rebuild the cached INFO and `/metrics` bodies the connection layer
/// serves. Called at most once a clock second.
fn refresh_views(
    info: &Mutex<String>,
    metrics_body: &Mutex<String>,
    owner: &Owner,
    rt: &OwnerRuntime,
    expired_total: u64,
) {
    set_snapshot(info, owner);
    // Cached by the sampler: no /proc, read_dir or mallctl here.
    let mem: MemReadings = match rt.mem.lock() {
        Ok(mem) => mem.clone(),
        Err(_) => MemReadings::default(),
    };
    let snapshot: Snapshot = build_snapshot(owner, expired_total, &mem);
    let proc: ProcessStats = ProcessStats {
        connections: conn::connections(),
        connection_limit: rt.connection_limit,
        open_fds: mem.open_fds,
        fd_limit: mem.fd_limit,
    };
    let body: String = rt.metrics.render(&snapshot, &proc, &mem);
    if let Ok(mut cached) = metrics_body.lock() {
        *cached = body;
    }
}

fn build_snapshot(
    owner: &Owner,
    expired_total: u64,
    mem: &MemReadings,
) -> Snapshot {
    let counts = owner.store.counts();
    let tiers: usize = usize::from(owner.config().tiers);
    let leased: Vec<u64> = owner.leases.leased_by_tier();
    let mut queued_by_tier: Vec<u64> = Vec::with_capacity(tiers);
    let mut near_heap: Vec<u64> = Vec::with_capacity(tiers);
    for tier in 0..tiers {
        let due: u64 = counts.due_by_tier.get(tier).copied().unwrap_or(0);
        let held: u64 = leased.get(tier).copied().unwrap_or(0);
        queued_by_tier.push(due.saturating_sub(held));
        let tier_u8: u8 = u8::try_from(tier).expect("tiers is a u8");
        near_heap.push(owner.schedule.heap_len(tier_u8) as u64);
    }
    let caps = owner.config().caps;
    Snapshot {
        state_counts: counts.by_state,
        queued_by_tier,
        held_leases: leased.iter().sum(),
        expired_total,
        near_heap,
        wal_bytes: owner.store.wal_bytes(),
        delta_bytes: owner.store.delta_bytes(),
        delta_cap: caps.delta_hard,
        wal_cap: caps.wal_hard,
        busy_replies: owner.busy_replies(),
        snapshots: mem.snapshots,
        oldest_snapshot_age: mem.oldest_snapshot_age,
    }
}

fn info_section(owner: &Owner) -> String {
    let mut out: String = String::from("# Channels\r\n");
    for (key, value) in owner.info_pairs() {
        let Value::Bulk(Some(key)) = key else {
            continue;
        };
        let Value::Int(number) = value else {
            continue;
        };
        let key: std::borrow::Cow<'_, str> = String::from_utf8_lossy(&key);
        out.push_str(&format!("{key}:{number}\r\n"));
    }
    out
}

/// The server clock: seconds since the Unix epoch, clamped to `u32`.
fn now_seconds() -> u32 {
    let elapsed: std::time::Duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u32::try_from(elapsed.as_secs()).unwrap_or(u32::MAX)
}

impl ChannelApp {
    /// Send one command to the owner task and wait for its reply.
    async fn dispatch(&self, cmd: &[Vec<u8>], conn: &mut ConnState) -> Value {
        // A scan can outlive the connection layer's wait; hand it a
        // flag so the layer can stop the work when the client gives up.
        let abandon: Option<Arc<AtomicBool>> = if is_scan(cmd) {
            let flag: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
            conn.abandon = Some(Arc::clone(&flag));
            Some(flag)
        } else {
            conn.abandon = None;
            None
        };
        let (tx, rx) = oneshot::channel();
        if self.tx.send((cmd.to_vec(), abandon, tx)).await.is_err() {
            return error_reply("owner task is not running");
        }
        match rx.await {
            Ok(value) => value,
            Err(_) => error_reply("owner task dropped the reply"),
        }
    }
}

impl AppHandler for ChannelApp {
    fn call<'a>(
        &'a self,
        cmd: &'a [Vec<u8>],
        conn: &'a mut ConnState,
    ) -> BoxFuture<'a, Value> {
        Box::pin(async move {
            let Some(first) = cmd.first() else {
                return error_reply("empty command");
            };
            let name: std::borrow::Cow<'_, str> =
                String::from_utf8_lossy(first);
            if !name.to_ascii_uppercase().starts_with("CHANNEL.") {
                return Value::Error(format!("ERR unknown command '{name}'"));
            }
            self.dispatch(cmd, conn).await
        })
    }

    fn wait_timeout(&self, cmd: &[Vec<u8>]) -> Duration {
        if is_scan(cmd) {
            self.scan_wait
        } else if matches!(Request::parse(cmd), Ok(Request::Snapshot)) {
            self.snapshot_wait
        } else {
            conn::OWNER_WAIT
        }
    }

    fn info_sections(&self) -> String {
        match self.info.lock() {
            Ok(body) => body.clone(),
            Err(_) => String::new(),
        }
    }

    fn metrics(&self) -> String {
        match self.metrics.lock() {
            Ok(body) => body.clone(),
            Err(_) => String::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::backpressure::Caps;
    use crate::owner::{Owner, OwnerConfig};
    use crate::record::State;
    use crate::store::{StoreConfig, StoreError};

    fn dummy_owner(dir: &Path) -> Owner {
        let config: OwnerConfig = OwnerConfig {
            tiers: 2,
            lease_seconds: 60,
            caps: Caps::default(),
        };
        let store_config: StoreConfig = StoreConfig {
            tiers: 2,
            ..StoreConfig::default()
        };
        Owner::open(dir, &store_config, config, 1).unwrap()
    }

    #[cfg(feature = "test-hooks")]
    #[test]
    fn checkpoint_hold_keeps_the_job_running() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = dummy_owner(dir.path());
        let started: std::time::Instant = std::time::Instant::now();
        owner.checkpoint().unwrap();
        assert!(started.elapsed() < Duration::from_secs(1));

        owner.checkpoint_hold = Duration::from_secs(1);
        let started: std::time::Instant = std::time::Instant::now();
        owner.checkpoint().unwrap();
        assert!(started.elapsed() >= Duration::from_secs(1));
    }

    #[tokio::test]
    async fn a_scan_waits_for_as_long_as_the_runtime_says() {
        // SCHEDSTATS over tens of millions of entries needs well over
        // the default; the wait is a startup setting, not a constant.
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let mut rt: OwnerRuntime = OwnerRuntime::standalone();
        rt.scan_wait = Duration::from_secs(7_200);
        let (app, task) = spawn_owner_with(owner, rt);
        let scan: Vec<Vec<u8>> = vec![b"CHANNEL.SCHEDSTATS".to_vec()];
        let pop: Vec<Vec<u8>> = vec![
            b"CHANNEL.INFO".to_vec(),
        ];
        assert_eq!(app.wait_timeout(&scan), Duration::from_secs(7_200));
        assert_eq!(app.wait_timeout(&pop), conn::OWNER_WAIT);
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn a_snapshot_waits_longer_than_an_owner_command() {
        // A snapshot checkpoints the whole store on the owner; on a
        // full store that takes minutes, not the 30 s other commands
        // get.
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (app, task) = spawn_owner(owner);
        let snapshot: Vec<Vec<u8>> = vec![b"CHANNEL.SNAPSHOT".to_vec()];
        assert_eq!(app.wait_timeout(&snapshot), SNAPSHOT_WAIT);
        assert!(SNAPSHOT_WAIT > conn::OWNER_WAIT);
        drop(app);
        task.await.unwrap();
    }

    /// Send CHANNEL.SNAPSHOT straight to the owner. With *keep* false
    /// the reply's receiver is dropped first, as when the connection
    /// layer has given up on the client.
    async fn send_snapshot(
        app: &ChannelApp,
        keep: bool,
    ) -> Option<oneshot::Receiver<Value>> {
        let (tx, rx) = oneshot::channel();
        let cmd: Vec<Vec<u8>> = vec![b"CHANNEL.SNAPSHOT".to_vec()];
        let rx: Option<oneshot::Receiver<Value>> = keep.then_some(rx);
        app.tx.send((cmd, None, tx)).await.unwrap();
        rx
    }

    async fn wait_for_snapshots(dir: &Path, want: u64) -> u64 {
        let mut seen: u64 = crate::snapshot::count(dir);
        for _ in 0..100 {
            if seen == want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            seen = crate::snapshot::count(dir);
        }
        seen
    }

    #[tokio::test]
    async fn an_undelivered_snapshot_is_removed() {
        // The client timed out while the owner was still making the
        // snapshot: nobody will copy or remove it, and while it exists
        // merges are capped, so the WAL fills to its cap.
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (app, task) = spawn_owner(owner);
        assert!(send_snapshot(&app, false).await.is_none());
        // INFO is answered after the snapshot: the owner is serial.
        let info: Vec<Vec<u8>> = vec![b"CHANNEL.INFO".to_vec()];
        let mut conn: ConnState = ConnState::default();
        let _ = app.dispatch(&info, &mut conn).await;
        assert_eq!(wait_for_snapshots(dir.path(), 0).await, 0);
        drop(app);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn a_delivered_snapshot_is_kept() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (app, task) = spawn_owner(owner);
        let rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        let path: PathBuf = match rx.await.unwrap() {
            Value::Bulk(Some(path)) => {
                PathBuf::from(String::from_utf8(path).unwrap())
            }
            other => panic!("snapshot reply: {other:?}"),
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(path.is_dir());
        assert_eq!(crate::snapshot::count(dir.path()), 1);
        drop(app);
        task.await.unwrap();
    }

    // ---- Task 4: the snapshot state machine in the owner loop ----

    /// One argument vector from string parts.
    fn command(parts: &[&str]) -> Vec<Vec<u8>> {
        parts.iter().map(|part| part.as_bytes().to_vec()).collect()
    }

    /// A gate whose permits the test hands out one at a time.
    fn gate() -> (Arc<BatchGate>, mpsc::UnboundedReceiver<()>) {
        let (entered, released): (
            mpsc::UnboundedSender<()>,
            mpsc::UnboundedReceiver<()>,
        ) = mpsc::unbounded_channel();
        let gate: Arc<BatchGate> = Arc::new(BatchGate {
            entered,
            release: tokio::sync::Semaphore::new(0),
        });
        (gate, released)
    }

    /// A runtime whose checkpoint period never fires again: the first
    /// tick is immediate, and the tests drive later ones by hand.
    fn quiet_runtime() -> OwnerRuntime {
        let mut rt: OwnerRuntime = OwnerRuntime::standalone();
        rt.checkpoint_interval = Duration::from_secs(3_600);
        rt
    }

    async fn dispatch(app: &ChannelApp, parts: &[&str]) -> Value {
        let command: Vec<Vec<u8>> = command(parts);
        app.dispatch(&command, &mut ConnState::default()).await
    }

    async fn enqueue(app: &ChannelApp, id: crate::id::ChannelId) -> Value {
        let text: String = id.to_string();
        let parts: [&str; 6] =
            ["CHANNEL.ENQUEUE", &text, "scheduled", "test", "0", "0"];
        dispatch(app, &parts).await
    }

    async fn pop(app: &ChannelApp, n: usize, tiers: &str) -> Value {
        let text: String = n.to_string();
        dispatch(app, &["CHANNEL.POP", &text, tiers]).await
    }

    async fn finish(app: &ChannelApp, id: crate::id::ChannelId) -> Value {
        let text: String = id.to_string();
        dispatch(app, &["CHANNEL.MARK", &text, "terminated", "-", "-", "-"])
            .await
    }

    /// The value of a `/metrics` line named *name*.
    fn metric_value(body: &str, name: &str) -> Option<u64> {
        for line in body.lines() {
            let Some(rest) = line.strip_prefix(name) else {
                continue;
            };
            let value: Option<&str> = rest.split_whitespace().last();
            if let Some(value) = value
                && let Ok(number) = value.parse()
            {
                return Some(number);
            }
        }
        None
    }

    /// Wait until *name* reads at least *at_least*. INFO is dispatched
    /// so the cached body is rebuilt at least once a clock second.
    async fn wait_metric(app: &ChannelApp, name: &str, at_least: u64) {
        for _ in 0..400 {
            if metric_value(&app.metrics(), name).is_some_and(|v| v >= at_least)
            {
                return;
            }
            let _ = dispatch(app, &["CHANNEL.INFO"]).await;
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("metric {name} never reached {at_least}");
    }

    /// Wait for the loop to have completed *want* checkpoints.
    async fn wait_for_checkpoints(app: &ChannelApp, want: u64) {
        wait_metric(app, "channel_checkpoint_run_seconds_count", want).await;
    }

    /// The path a snapshot reply names.
    fn snapshot_path_of(value: Value) -> PathBuf {
        match value {
            Value::Bulk(Some(raw)) => {
                PathBuf::from(String::from_utf8(raw).unwrap())
            }
            other => panic!("snapshot reply: {other:?}"),
        }
    }

    /// Send a snapshot and wait for its path, retrying while the seal
    /// of an earlier one still holds the slot.
    async fn next_snapshot(app: &ChannelApp) -> PathBuf {
        for _ in 0..100 {
            let mut rx: oneshot::Receiver<Value> =
                send_snapshot(app, true).await.unwrap();
            let value: Value =
                tokio::time::timeout(Duration::from_secs(10), &mut rx)
                    .await
                    .expect("snapshot reply")
                    .unwrap();
            match value {
                Value::Bulk(Some(_)) => return snapshot_path_of(value),
                Value::Error(text) if text.contains("BUSY") => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                other => panic!("snapshot reply: {other:?}"),
            }
        }
        panic!("the snapshot slot never freed");
    }

    fn staging_entries(dir: &Path) -> usize {
        std::fs::read_dir(dir.join(crate::snapshot::STAGING_DIR))
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn owner_serves_while_snapshot_checkpoint_runs() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.checkpoint_gate = Some(Arc::clone(&batch));
        let (app, task) = spawn_owner_with(owner, rt);
        // The loop's first tick checkpoints at once; let it pass so the
        // request below gets a checkpoint that starts after it.
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the first checkpoint")
            .unwrap();
        batch.release.add_permits(1);
        wait_for_checkpoints(&app, 1).await;

        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the snapshot's checkpoint")
            .unwrap();
        // While the checkpoint is gated the owner keeps answering.
        let info: Value =
            tokio::time::timeout(Duration::from_secs(1), async {
                dispatch(&app, &["CHANNEL.INFO"]).await
            })
            .await
            .expect("INFO blocked behind the checkpoint");
        assert!(matches!(info, Value::Map(_)), "{info:?}");
        let id: crate::id::ChannelId = crate::id::ChannelId(7);
        let reply: Value = tokio::time::timeout(Duration::from_secs(1), async {
            enqueue(&app, id).await
        })
        .await
        .expect("ENQUEUE blocked behind the checkpoint");
        assert_eq!(reply, Value::Int(1));
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        assert!(snapshot_path_of(value).is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn owner_serves_while_snapshot_seals() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.snapshot_gate = Some(Arc::clone(&batch));
        let (app, task) = spawn_owner_with(owner, rt);
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), entered.recv())
            .await
            .expect("the seal")
            .unwrap();
        // The snapshot is linked and sealing; the owner still serves.
        let info: Value =
            tokio::time::timeout(Duration::from_secs(1), async {
                dispatch(&app, &["CHANNEL.INFO"]).await
            })
            .await
            .expect("INFO blocked behind the seal");
        assert!(matches!(info, Value::Map(_)), "{info:?}");
        let id: crate::id::ChannelId = crate::id::ChannelId(8);
        let reply: Value = tokio::time::timeout(Duration::from_secs(1), async {
            enqueue(&app, id).await
        })
        .await
        .expect("ENQUEUE blocked behind the seal");
        assert_eq!(reply, Value::Int(1));
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        assert!(snapshot_path_of(value).is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn snapshot_waits_for_a_later_checkpoint() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.checkpoint_gate = Some(Arc::clone(&batch));
        let (app, task) = spawn_owner_with(owner, rt);
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the periodic checkpoint")
            .unwrap();
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        // The checkpoint already running started before the request,
        // so its publication must not answer it.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut rx)
                .await
                .is_err(),
            "answered by a checkpoint that started before the request"
        );
        batch.release.add_permits(1);
        // A later checkpoint starts and is gated before the reply.
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("a later checkpoint")
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut rx)
                .await
                .is_err(),
            "answered before the later checkpoint ran"
        );
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        assert!(snapshot_path_of(value).is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn two_snapshots_in_one_batch_one_is_busy() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.batch_gate = Some(Arc::clone(&batch));
        let (app, task) = spawn_owner_with(owner, rt);
        let mut first: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        // Hold the batch after its first command, then add the second.
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the held batch")
            .unwrap();
        let mut second: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        batch.release.add_permits(1);
        let one: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut first)
                .await
                .expect("first reply")
                .unwrap();
        let two: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut second)
                .await
                .expect("second reply")
                .unwrap();
        let mut paths: u8 = 0;
        let mut busy: u8 = 0;
        for value in [one, two] {
            match value {
                Value::Bulk(Some(_)) => paths += 1,
                Value::Error(text) => {
                    assert_eq!(text, "BUSY snapshot in progress");
                    busy += 1;
                }
                other => panic!("snapshot reply: {other:?}"),
            }
        }
        assert_eq!((paths, busy), (1, 1));
        assert_eq!(crate::snapshot::count(dir.path()), 1);
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn a_second_snapshot_after_one_succeeds() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (app, task) = spawn_owner_with(owner, quiet_runtime());
        let first: PathBuf = next_snapshot(&app).await;
        // The slot is released on the seal's outcome, so a later
        // request is admitted again.
        let second: PathBuf = next_snapshot(&app).await;
        assert!(first.is_dir());
        assert!(second.is_dir());
        assert_ne!(first, second);
        assert_eq!(crate::snapshot::count(dir.path()), 2);
        drop(app);
        task.join.await.unwrap();
    }

    /// Drive one checkpoint failure at *phase* and check the reply, the
    /// directory and a later success.
    async fn checkpoint_failure(phase: CheckpointPhase) {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let mut rt: OwnerRuntime = quiet_runtime();
        let hook: Arc<Mutex<Option<CheckpointPhase>>> =
            Arc::new(Mutex::new(None));
        rt.hooks.fail_checkpoint = Some(Arc::clone(&hook));
        let (app, task) = spawn_owner_with(owner, rt);
        // Settle the startup checkpoint first: the hook is one-shot.
        wait_for_checkpoints(&app, 1).await;
        *hook.lock().unwrap() = Some(phase);
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        match value {
            Value::Error(text) => assert!(
                text.starts_with("ERR snapshot failed"),
                "unexpected reply: {text}"
            ),
            other => panic!("snapshot reply: {other:?}"),
        }
        assert_eq!(crate::snapshot::count(dir.path()), 0);
        assert_eq!(staging_entries(dir.path()), 0);
        let path: PathBuf = next_snapshot(&app).await;
        assert!(path.is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn checkpoint_failure_at_begin_answers_snapshot() {
        checkpoint_failure(CheckpointPhase::Begin).await;
    }

    #[tokio::test]
    async fn checkpoint_failure_at_run_answers_snapshot() {
        checkpoint_failure(CheckpointPhase::Run).await;
    }

    #[tokio::test]
    async fn checkpoint_failure_at_finish_answers_snapshot() {
        checkpoint_failure(CheckpointPhase::Finish).await;
    }

    #[tokio::test]
    async fn seal_panic_clears_slot_and_budget() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.merge_interval = Duration::from_millis(20);
        // A budget of zero: merges only run when no snapshot exists and
        // none is in flight.
        rt.backup_merge_fraction = 0.0;
        let panic_seal: Arc<AtomicBool> = Arc::new(AtomicBool::new(true));
        rt.hooks.panic_seal = Some(Arc::clone(&panic_seal));
        let (app, task) = spawn_owner_with(owner, rt);
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        // The seal panics after the rename: the reply never arrives.
        let reply: Result<Result<Value, _>, _> =
            tokio::time::timeout(Duration::from_secs(10), &mut rx).await;
        assert!(
            reply.is_err() || reply.unwrap().is_err(),
            "a panicking seal answered the client"
        );
        assert!(!panic_seal.load(Relaxed), "the seal never panicked");
        assert_eq!(crate::snapshot::count(dir.path()), 0);
        assert_eq!(staging_entries(dir.path()), 0);
        // The slot and the in-flight flag are cleared on the panic, so
        // the zero budget admits a merge again.
        let id: crate::id::ChannelId = crate::id::ChannelId(11);
        assert_eq!(enqueue(&app, id).await, Value::Int(1));
        wait_metric(&app, "channel_merge_seconds_count", 1).await;
        // And a later snapshot is admitted.
        let path: PathBuf = next_snapshot(&app).await;
        assert!(path.is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn async_snapshot_restores_with_writes_during_checkpoint() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.checkpoint_gate = Some(Arc::clone(&batch));
        let (app, task) = spawn_owner_with(owner, rt);
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the periodic checkpoint")
            .unwrap();
        batch.release.add_permits(1);
        wait_for_checkpoints(&app, 1).await;

        let a: crate::id::ChannelId = crate::id::ChannelId(101);
        let b: crate::id::ChannelId = crate::id::ChannelId(102);
        let c: crate::id::ChannelId = crate::id::ChannelId(103);
        assert_eq!(enqueue(&app, a).await, Value::Int(1));
        assert_eq!(enqueue(&app, b).await, Value::Int(1));
        let popped: Value = pop(&app, 2, "0,1").await;
        assert!(matches!(&popped, Value::Array(Some(_))), "{popped:?}");

        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the snapshot's checkpoint")
            .unwrap();
        // Writes made while the checkpoint's rewrite is gated.
        assert_eq!(enqueue(&app, c).await, Value::Int(1));
        assert!(matches!(finish(&app, b).await, Value::Simple(_)));
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        let path: PathBuf = snapshot_path_of(value);
        let restored: Owner = dummy_owner(&path);
        // A was enqueued and leased before the request: both survive.
        assert!(restored.store.get(a).is_some(), "A was lost");
        assert!(restored.leases.is_leased(a), "A's lease was lost");
        // B is either still leased or finished, never torn.
        let channel: crate::store::Channel =
            restored.store.get(b).expect("B was lost");
        if restored.leases.is_leased(b) {
            assert_eq!(channel.rec.state, State::Scheduled);
        } else {
            assert!(channel.rec.state.is_terminal(), "{:?}", channel.rec.state);
        }
        // C was written after the checkpoint began: whole or absent.
        if let Some(channel) = restored.store.get(c) {
            assert_eq!(channel.rec.state, State::Scheduled);
            assert!(!restored.leases.is_leased(c));
        }
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn budget_held_while_sealing() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.merge_interval = Duration::from_millis(20);
        rt.backup_merge_fraction = 0.1;
        let (batch, mut entered) = gate();
        rt.hooks.snapshot_gate = Some(Arc::clone(&batch));
        let (app, task) = spawn_owner_with(owner, rt);
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), entered.recv())
            .await
            .expect("the seal")
            .unwrap();
        // Dirty 27 distinct partitions while the snapshot is in flight;
        // the budget is 26 of 256.
        let ids: Vec<crate::id::ChannelId> = distinct_partitions(27);
        for id in &ids {
            assert_eq!(enqueue(&app, *id).await, Value::Int(1));
        }
        wait_metric(&app, "channel_merge_seconds_count", 26).await;
        wait_metric(&app, "channel_merge_skipped_total", 1).await;
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        assert!(snapshot_path_of(value).is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    /// One channel ID per partition, for the first *n* partitions found.
    fn distinct_partitions(n: usize) -> Vec<crate::id::ChannelId> {
        let mut seen: Vec<u8> = Vec::with_capacity(n);
        let mut ids: Vec<crate::id::ChannelId> = Vec::with_capacity(n);
        let mut raw: u128 = 1;
        while ids.len() < n {
            let id: crate::id::ChannelId = crate::id::ChannelId(raw);
            let partition: u8 = id.partition();
            if !seen.contains(&partition) {
                seen.push(partition);
                ids.push(id);
            }
            raw += 1;
        }
        ids
    }

    // ---- Task 5: reclaim, startup sweep and shutdown ----

    /// Create a snapshot directory named for *stamp_secs*.
    fn snapshot_dir(dir: &Path, stamp_secs: u64) -> PathBuf {
        let path: PathBuf = dir
            .join(crate::snapshot::SNAPSHOTS_DIR)
            .join(backlog_core::snapshot::utc_stamp(stamp_secs));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    /// Wait until *path* is gone, or panic after a few seconds.
    async fn wait_gone(path: &Path) {
        for _ in 0..500 {
            if !path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{} was never removed", path.display());
    }

    #[tokio::test]
    async fn pending_snapshot_survives_failure_of_earlier_checkpoint() {
        // The gated checkpoint began before the request, so its failure
        // must not answer the request: it still needs a later one.
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.checkpoint_gate = Some(Arc::clone(&batch));
        let hook: Arc<Mutex<Option<CheckpointPhase>>> =
            Arc::new(Mutex::new(None));
        rt.hooks.fail_checkpoint = Some(Arc::clone(&hook));
        let (app, task) = spawn_owner_with(owner, rt);
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the first checkpoint")
            .unwrap();
        *hook.lock().unwrap() = Some(CheckpointPhase::Run);
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        // Pending behind the checkpoint that started before it.
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut rx)
                .await
                .is_err(),
            "answered before the earlier checkpoint even failed"
        );
        // Release it: the injected run failure must not fail the
        // request, which waits for the retry checkpoint.
        batch.release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the retry checkpoint")
            .unwrap();
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply")
                .unwrap();
        assert!(snapshot_path_of(value).is_dir());
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn shutdown_answers_waiting_snapshot() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(dir.path());
        let (batch, mut entered) = gate();
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.checkpoint_gate = Some(Arc::clone(&batch));
        let stop_tx: watch::Sender<bool> = rt.stop_tx.clone();
        let (app, task) = spawn_owner_with(owner, rt);
        tokio::time::timeout(Duration::from_secs(5), entered.recv())
            .await
            .expect("the first checkpoint")
            .unwrap();
        let mut rx: oneshot::Receiver<Value> =
            send_snapshot(&app, true).await.unwrap();
        // INFO is answered after the batch: the request is pending.
        let _ = dispatch(&app, &["CHANNEL.INFO"]).await;
        stop_tx.send(true).unwrap();
        batch.release.add_permits(1);
        let value: Value =
            tokio::time::timeout(Duration::from_secs(10), &mut rx)
                .await
                .expect("snapshot reply at shutdown")
                .unwrap();
        match value {
            Value::Error(text) => assert!(
                text.contains("snapshot failed: shutting down"),
                "unexpected reply: {text}"
            ),
            other => panic!("snapshot reply: {other:?}"),
        }
        task.join.await.unwrap();
        assert_eq!(crate::snapshot::count(dir.path()), 0);
        assert_eq!(staging_entries(dir.path()), 0);
    }

    #[tokio::test]
    async fn reclaim_runs_at_startup_and_on_tick() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u64 = 2_000_000_000;
        let first: PathBuf = snapshot_dir(dir.path(), now - 7_200);
        let owner: Owner = dummy_owner(dir.path());
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.snapshot_clock = Some(Arc::new(AtomicU64::new(now)));
        rt.snapshot_max_age = Duration::from_secs(3_600);
        rt.reclaim_interval = Duration::from_millis(50);
        let (app, task) = spawn_owner_with(owner, rt);
        // The first tick is the startup sweep.
        wait_gone(&first).await;
        wait_metric(&app, "channel_snapshots_reclaimed_total", 1).await;
        // A later one ages out on a tick.
        let second: PathBuf = snapshot_dir(dir.path(), now - 7_200);
        wait_gone(&second).await;
        wait_metric(&app, "channel_snapshots_reclaimed_total", 2).await;
        drop(app);
        task.join.await.unwrap();
    }

    #[tokio::test]
    async fn reclaim_panic_does_not_stop_the_tick() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u64 = 2_000_000_000;
        let first: PathBuf = snapshot_dir(dir.path(), now - 7_200);
        let owner: Owner = dummy_owner(dir.path());
        let mut rt: OwnerRuntime = quiet_runtime();
        rt.hooks.snapshot_clock = Some(Arc::new(AtomicU64::new(now)));
        rt.snapshot_max_age = Duration::from_secs(3_600);
        rt.reclaim_interval = Duration::from_millis(50);
        let panic_reclaim: Arc<AtomicBool> = Arc::new(AtomicBool::new(true));
        rt.hooks.panic_reclaim = Some(Arc::clone(&panic_reclaim));
        let (app, task) = spawn_owner_with(owner, rt);
        for _ in 0..500 {
            if !panic_reclaim.load(Relaxed) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!panic_reclaim.load(Relaxed), "the sweep never panicked");
        // The panicking sweep removed nothing; the next tick still
        // runs and removes a later expired snapshot.
        assert!(first.is_dir(), "the panicking sweep removed a directory");
        let second: PathBuf = snapshot_dir(dir.path(), now - 7_200);
        wait_gone(&second).await;
        wait_metric(&app, "channel_snapshots_reclaimed_total", 1).await;
        drop(app);
        task.join.await.unwrap();
    }

    #[test]
    fn next_partition_wraps_round_robin() {
        assert_eq!(next_partition(&[], None), None);
        assert_eq!(next_partition(&[3, 9, 20], None), Some(3));
        assert_eq!(next_partition(&[3, 9, 20], Some(3)), Some(9));
        assert_eq!(next_partition(&[3, 9, 20], Some(20)), Some(3));
        assert_eq!(next_partition(&[7], Some(7)), Some(7));
    }

    #[test]
    fn build_snapshot_counts_queued_minus_leased() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let owner: Owner = dummy_owner(d.path());
        let snap: Snapshot =
            build_snapshot(&owner, 4, &MemReadings::default());
        assert_eq!(snap.queued_by_tier.len(), 2);
        assert_eq!(snap.near_heap.len(), 2);
        assert_eq!(snap.expired_total, 4);
        assert_eq!(snap.state_counts[State::Scheduled as usize], 0);
    }

    #[test]
    fn store_error_unfreeze_of_a_clean_partition_is_ignored() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = dummy_owner(d.path());
        // No merge in flight: `NotFrozen` must not be reported as a
        // failure.
        assert!(matches!(
            owner.store.unfreeze(3),
            Err(StoreError::NotFrozen(3))
        ));
        unfreeze(&mut owner, 3);
    }
}
