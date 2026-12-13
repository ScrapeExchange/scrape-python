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
use crate::commands::{Reply, Request, error_reply};
use crate::merge;
use crate::metrics::{ChannelMetrics, Snapshot, process_stats};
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
    /// Lease-expiry tick override.
    pub lease_tick: Option<Duration>,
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

/// Everything the owner loop needs beyond the [`Owner`] itself.
pub struct OwnerRuntime {
    /// Lease-expiry tick.
    pub lease_tick: Duration,
    /// Checkpoint period.
    pub checkpoint_interval: Duration,
    /// Merge scheduler period.
    pub merge_interval: Duration,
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
        for tick in [&mut lease_tick, &mut ckpt_tick, &mut merge_tick] {
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        }
        let mut merge_task: Option<JoinHandle<()>> = None;
        let mut last_partition: Option<u8> = None;
        // At most one checkpoint runs at a time; a tick or merge that
        // asks for one while it runs sets `ckpt_wanted`, and the next
        // starts when it finishes.
        let mut ckpt_task: Option<JoinHandle<()>> = None;
        let mut ckpt_wanted: bool = false;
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
                    for (args, abandon, reply) in batch {
                        match Request::parse(&args) {
                            Ok(request) => {
                                let snapshot: bool =
                                    matches!(request, Request::Snapshot);
                                match owner.dispatch(request, now) {
                                    Reply::Now(value) => {
                                        ready.push((reply, value, snapshot));
                                    }
                                    Reply::Scan(job) => {
                                        scans_ready
                                            .push((reply, job, abandon));
                                    }
                                }
                            }
                            Err(text) => {
                                ready.push((reply, error_reply(text), false));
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
                    for (reply, value, snapshot) in ready {
                        if let Err(value) = reply.send(value)
                            && snapshot
                        {
                            discard_snapshot(value);
                        }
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
                            &metrics,
                            &mut last_partition,
                            &mut merge_task,
                            &merge_tx,
                            &mut backup_budget,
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
                    complete_checkpoint(&mut owner, &metrics, done);
                    if ckpt_wanted {
                        start_checkpoint(
                            &mut owner,
                            &rt,
                            &metrics,
                            &mut ckpt_task,
                            &mut ckpt_wanted,
                            &ckpt_tx,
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
                        );
                    }
                }
                _ = merge_tick.tick(), if merge_task.is_none() => {
                    start_merge(
                        &mut owner,
                        &rt,
                        &metrics,
                        &mut last_partition,
                        &mut merge_task,
                        &merge_tx,
                        &mut backup_budget,
                    );
                }
                _ = stop.changed() => break,
            }
        }
        // Shut down: finish an in-flight merge and checkpoint, fsync
        // everything and write the final checkpoint before returning.
        if let Some(task) = merge_task.take() {
            let _ = task.await;
            while let Ok(done) = merge_rx.try_recv() {
                finish_merge(&mut owner, &metrics, done);
            }
        }
        if let Some(task) = ckpt_task.take() {
            let _ = task.await;
            while let Ok(done) = ckpt_rx.try_recv() {
                complete_checkpoint(&mut owner, &metrics, done);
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
        }),
        OwnerTask { join: handle },
    )
}

/// A reply the owner holds until the batch is durable, and whether it
/// answers `CHANNEL.SNAPSHOT`.
type Ready = (oneshot::Sender<Value>, Value, bool);

/// Remove the snapshot a `CHANNEL.SNAPSHOT` reply names when the client
/// is gone. Nobody else knows its path, and while it exists merges are
/// capped, so the WAL would fill to its cap and the server would refuse
/// every claim. The removal runs off the owner task.
fn discard_snapshot(reply: Value) {
    let Value::Bulk(Some(raw)) = reply else {
        return;
    };
    let path: PathBuf = PathBuf::from(String::from_utf8_lossy(&raw).as_ref());
    let under_snapshots: bool = path
        .parent()
        .and_then(Path::file_name)
        .is_some_and(|name| name == crate::snapshot::SNAPSHOTS_DIR);
    if !under_snapshots {
        warn!(path = %path.display(), "not removing an unexpected path");
        return;
    }
    warn!(
        path = %path.display(),
        "client left before the snapshot reply; removing the snapshot"
    );
    tokio::task::spawn_blocking(move || {
        if let Err(err) = std::fs::remove_dir_all(&path) {
            warn!(
                path = %path.display(),
                error = %err,
                "could not remove the abandoned snapshot"
            );
        }
    });
}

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
/// dirty. At most one merge runs at a time.
fn start_merge(
    owner: &mut Owner,
    rt: &OwnerRuntime,
    metrics: &ChannelMetrics,
    last_partition: &mut Option<u8>,
    merge_task: &mut Option<JoinHandle<()>>,
    merge_tx: &mpsc::Sender<MergeResult>,
    backup: &mut crate::snapshot::BackupMergeBudget,
) {
    if merge_task.is_some() {
        return;
    }
    let free: u64 = (rt.free_space)(&rt.data_dir);
    metrics.set_fs_free(free);
    if free < rt.reserve_bytes {
        metrics.merge_skipped("reserve");
        return;
    }
    let dirty: Vec<u8> = owner.store.dirty_partitions();
    let Some(partition) = next_partition(&dirty, *last_partition) else {
        return;
    };
    if !backup.allow(&rt.data_dir, partition) {
        metrics.merge_skipped("backup");
        return;
    }
    let job = match owner.store.freeze(partition) {
        Ok(job) => job,
        Err(err) => {
            warn!(partition, error = %err, "freeze failed");
            metrics.merge_skipped("frozen");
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
fn start_checkpoint(
    owner: &mut Owner,
    rt: &OwnerRuntime,
    metrics: &ChannelMetrics,
    task: &mut Option<JoinHandle<()>>,
    wanted: &mut bool,
    tx: &mpsc::Sender<CheckpointResult>,
) {
    *wanted = false;
    let job: CheckpointJob = match owner.begin_checkpoint() {
        Ok(job) => job,
        Err(err) => {
            metrics.checkpoint_failed();
            error!(error = %err, "checkpoint failed");
            return;
        }
    };
    let tx: mpsc::Sender<CheckpointResult> = tx.clone();
    #[cfg(test)]
    let gate: Option<Arc<BatchGate>> = rt.hooks.checkpoint_gate.clone();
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
        let _ = tx
            .send(CheckpointResult {
                outcome,
                seconds: started.elapsed().as_secs_f64(),
            })
            .await;
    }));
}

/// Publish a checkpoint whose background run finished.
fn complete_checkpoint(
    owner: &mut Owner,
    metrics: &ChannelMetrics,
    done: CheckpointResult,
) {
    metrics.observe_checkpoint_run(done.seconds);
    let result: CheckpointDone = match done.outcome {
        Ok(result) => result,
        Err(err) => {
            metrics.checkpoint_failed();
            error!(error = %err, "checkpoint failed");
            return;
        }
    };
    let started: Instant = Instant::now();
    match owner.finish_checkpoint(result) {
        Ok(true) => {}
        Ok(false) => {
            info!("checkpoint superseded by a newer one; discarded");
        }
        Err(err) => {
            metrics.checkpoint_failed();
            error!(error = %err, "publishing checkpoint failed");
        }
    }
    metrics.observe_checkpoint_finish(started.elapsed().as_secs_f64());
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
    let snapshot: Snapshot = build_snapshot(owner, expired_total);
    let proc = process_stats(conn::connections(), rt.connection_limit);
    let body: String = rt.metrics.render(&snapshot, &proc);
    if let Ok(mut cached) = metrics_body.lock() {
        *cached = body;
    }
}

fn build_snapshot(owner: &Owner, expired_total: u64) -> Snapshot {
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
        snapshots: crate::snapshot::count(owner.store.dir()),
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
            SNAPSHOT_WAIT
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
        let snap: Snapshot = build_snapshot(&owner, 4);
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
