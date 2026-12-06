//! TCP listener, one owner task per queue, periodic ticks, metrics
//! endpoint and graceful shutdown.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};
use tracing::{error, info, warn};

use crate::commands::{
    BoxReply, ConnState, Ctx, QueueEntry, QueueOps, Reply, Request, dispatch,
};
use crate::compaction;
use crate::compaction::CompactionOutput;
use crate::config::ServeConfig;
use crate::fsutil::check_data_dir;
use crate::metrics::{self, QueueMetrics};
use crate::queue::{
    CompactionCleanup, Queue, QueueError, QueueParams, TOO_OLD_SCAN_BUDGET,
};
use crate::resp::{self, Value};

const CHANNEL_BOUND: usize = 1024;
const LEASE_TICK: Duration = Duration::from_secs(10);
const COMPACTION_TICK: Duration = Duration::from_secs(1);
/// Upper bound on one POP batch.
const MAX_POP: usize = 10_000;
/// How long one connection may wait for the queue owner before the
/// command is refused. Without this a connection whose request is
/// stuck behind the owner's channel never reads again, so a client
/// that gave up is only noticed as a CLOSE-WAIT socket holding a
/// descriptor it will never release.
const OWNER_WAIT: Duration = Duration::from_secs(30);
/// Pause after `accept()` fails, so an exhausted descriptor table
/// cannot turn the listener into a hot loop that writes ~1,500 log
/// lines a second and rotates its own evidence away.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

type Envelope = (Request, oneshot::Sender<Reply>);

/// Client side of a queue's owner task. Until the queue has been
/// opened there is no owner, and every command is answered `LOADING`.
pub struct QueueHandle {
    queue: String,
    tx: std::sync::OnceLock<mpsc::Sender<Envelope>>,
}

impl QueueHandle {
    fn loading(queue: &str) -> QueueHandle {
        QueueHandle {
            queue: queue.to_string(),
            tx: std::sync::OnceLock::new(),
        }
    }
}

impl QueueOps for QueueHandle {
    fn call(&self, req: Request) -> BoxReply<'_> {
        Box::pin(async move {
            let Some(tx) = self.tx.get() else {
                return Reply::Loading(self.queue.clone());
            };
            let (otx, rx) = oneshot::channel();
            if tx.send((req, otx)).await.is_err() {
                return Reply::Err("queue stopped".into());
            }
            rx.await
                .unwrap_or_else(|_| Reply::Err("queue stopped".into()))
        })
    }
}

/// A started server.
pub struct Running {
    pub addr: SocketAddr,
    pub metrics_addr: SocketAddr,
    stop: watch::Sender<bool>,
    /// Number of queues opened so far, or the error that stopped the
    /// server while opening one.
    loaded: watch::Receiver<Result<usize, String>>,
    queue_count: usize,
    join: JoinHandle<Result<()>>,
    /// One handle per declared queue, kept so a test can reach a
    /// specific queue's owner (feature `test-hooks`). The same `Arc`s
    /// are in `Ctx`.
    #[cfg(feature = "test-hooks")]
    handles: HashMap<String, Arc<QueueHandle>>,
}

impl Running {
    /// Stop accepting, let every owner checkpoint, and wait.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(true);
        self.join.await.context("server task panicked")?
    }

    /// Wait until every queue is open. Fails if opening one failed.
    pub async fn ready(&mut self) -> Result<()> {
        let n: usize = self.queue_count;
        let got = self
            .loaded
            .wait_for(|l| l.as_ref().map_or(true, |c| *c >= n))
            .await
            .map_err(|_| anyhow::anyhow!("server stopped while loading"))?;
        match &*got {
            Ok(_) => Ok(()),
            Err(e) => Err(anyhow::anyhow!("{e}")),
        }
    }

    /// Resolves when a queue failed to open, with that error.
    async fn load_failed(&mut self) -> String {
        match self.loaded.wait_for(|l| l.is_err()).await {
            Ok(v) => v.as_ref().err().cloned().unwrap_or_default(),
            Err(_) => std::future::pending().await,
        }
    }

    /// Test hook (feature `test-hooks`): ask *queue*'s owner to start
    /// a compaction now instead of waiting for the periodic tick.
    ///
    /// Returns once the owner has accepted the request; the
    /// compaction itself runs on the blocking pool and is installed
    /// by the owner when it finishes. Poll `BACKLOG.INFO` (or wait for
    /// the metric) for the new generation.
    #[cfg(feature = "test-hooks")]
    pub async fn force_compact(&self, queue: &str) -> Result<()> {
        let h: &Arc<QueueHandle> = self
            .handles
            .get(queue)
            .with_context(|| format!("unknown queue {queue}"))?;
        match h.call(Request::ForceCompact).await {
            Reply::Ok => Ok(()),
            Reply::Err(e) => anyhow::bail!("force compact {queue}: {e}"),
            Reply::Loading(q) => {
                anyhow::bail!("queue {q} is still loading")
            }
            other => {
                anyhow::bail!("unexpected reply to force compact: {other:?}")
            }
        }
    }
}

fn unix_now() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as u32)
        .unwrap_or(0)
}

fn unix_now_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Run until SIGTERM or SIGINT, then shut down cleanly. The listeners
/// are up before the queues are open; until then every queue command
/// is answered `LOADING`, which clients wait out.
pub async fn run(cfg: ServeConfig) -> Result<()> {
    let mut r: Running = start_loading(cfg, None).await?;
    tokio::select! {
        _ = shutdown_signal() => {}
        e = r.load_failed() => {
            let _ = r.shutdown().await;
            anyhow::bail!("opening a queue failed: {e}");
        }
    }
    info!("shutdown requested");
    r.shutdown().await
}

async fn shutdown_signal() {
    let mut term = tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::terminate(),
    )
    .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}

/// Open every queue, bind both listeners and start serving; returns
/// once every queue is open. Tests and tools that need a ready server
/// use this; [`run`] uses [`start_loading`].
pub async fn start(cfg: ServeConfig) -> Result<Running> {
    let mut r: Running = start_loading(cfg, None).await?;
    if let Err(e) = r.ready().await {
        let _ = r.shutdown().await;
        return Err(e);
    }
    Ok(r)
}

/// [`start_loading`] whose queue opens each wait for one message on
/// *gate* first, so a test can look at the server while it loads.
#[cfg(test)]
async fn start_with_open_gate(
    cfg: ServeConfig,
    gate: std::sync::mpsc::Receiver<()>,
) -> Result<Running> {
    start_loading(cfg, Some(Arc::new(std::sync::Mutex::new(gate)))).await
}

type OpenGate = Arc<std::sync::Mutex<std::sync::mpsc::Receiver<()>>>;

/// Bind both listeners and start serving at once, then open every
/// queue in the background. A queue that is not open yet answers
/// `LOADING` and is reported only by `backlog_loading` on /metrics.
/// `Queue::open` blocks, so it runs on the blocking pool; it cannot be
/// aborted, and a shutdown during the load waits for it to finish.
pub async fn start_loading(
    cfg: ServeConfig,
    gate: Option<OpenGate>,
) -> Result<Running> {
    let declared = cfg.validate()?;
    check_data_dir(&cfg.data_dir)?;
    let (stop, stop_rx) = watch::channel(false);
    let mut queues: HashMap<String, QueueEntry> = HashMap::new();
    #[cfg(feature = "test-hooks")]
    let mut handles: HashMap<String, Arc<QueueHandle>> = HashMap::new();
    let mut all_metrics: Vec<Arc<QueueMetrics>> = Vec::new();
    let mut pending: Vec<(String, Arc<QueueHandle>, Arc<QueueMetrics>)> =
        Vec::new();
    for (name, codec) in declared {
        let m: Arc<QueueMetrics> = Arc::new(QueueMetrics::new(&name));
        m.set_loading(true);
        let h: Arc<QueueHandle> = Arc::new(QueueHandle::loading(&name));
        #[cfg(feature = "test-hooks")]
        handles.insert(name.clone(), h.clone());
        let mut entry: QueueEntry = QueueEntry::new(codec, h.clone());
        entry.invalid_ids = m.invalid_ids.clone();
        queues.insert(name.clone(), entry);
        all_metrics.push(m.clone());
        pending.push((name, h, m));
    }
    let queue_count: usize = pending.len();
    let ctx: Arc<Ctx> = Arc::new(Ctx {
        queues,
        password: cfg.password.clone(),
    });
    let listener: TcpListener = TcpListener::bind(cfg.listen)
        .await
        .with_context(|| format!("binding {}", cfg.listen))?;
    let mlistener: TcpListener = TcpListener::bind(cfg.metrics_listen)
        .await
        .with_context(|| format!("binding {}", cfg.metrics_listen))?;
    let addr: SocketAddr = listener.local_addr()?;
    let metrics_addr: SocketAddr = mlistener.local_addr()?;
    info!(%addr, %metrics_addr, "listening");
    let live: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
    let accept: JoinHandle<()> = tokio::spawn(accept_loop(
        listener,
        ctx,
        Arc::new(Semaphore::new(cfg.max_connections)),
        live.clone(),
        stop_rx.clone(),
    ));
    let mserve: JoinHandle<()> = tokio::spawn(metrics_loop(
        mlistener,
        all_metrics.clone(),
        live,
        cfg.max_connections as u64,
        stop_rx.clone(),
    ));
    let (loaded_tx, loaded_rx) = watch::channel::<Result<usize, String>>(Ok(0));
    let loaded_tx: Arc<watch::Sender<Result<usize, String>>> =
        Arc::new(loaded_tx);
    let owners: Arc<std::sync::Mutex<Vec<JoinHandle<()>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut loaders: Vec<JoinHandle<()>> = Vec::new();
    for (name, handle, m) in pending {
        let dir: PathBuf = cfg.queue_dir(&name);
        let params: QueueParams = cfg.queue_params();
        let timers: OwnerTimers = OwnerTimers::from(&cfg);
        let snapshot_root: PathBuf = cfg.data_dir.join("snapshots");
        let gate: Option<OpenGate> = gate.clone();
        let stop_rx: watch::Receiver<bool> = stop_rx.clone();
        let stop_tx: watch::Sender<bool> = stop.clone();
        let loaded_tx = loaded_tx.clone();
        let owners = owners.clone();
        loaders.push(tokio::spawn(async move {
            let opened = tokio::task::spawn_blocking(move || {
                if let Some(g) = gate {
                    let _ = g.lock().map(|rx| rx.recv());
                }
                Queue::open(&dir, params)
            })
            .await;
            let q: Queue = match opened {
                Ok(Ok(q)) => q,
                Ok(Err(e)) => {
                    let msg: String = format!("opening queue {name}: {e}");
                    error!(queue = %name, error = %e, "queue open failed");
                    let _ = loaded_tx.send_replace(Err(msg));
                    let _ = stop_tx.send(true);
                    return;
                }
                Err(e) => {
                    let msg: String = format!("opening queue {name}: {e}");
                    error!(queue = %name, error = %e, "queue open panicked");
                    let _ = loaded_tx.send_replace(Err(msg));
                    let _ = stop_tx.send(true);
                    return;
                }
            };
            let i = q.info();
            info!(
                queue = %name,
                replayed = q.replayed(),
                generation = i.generation,
                base_entries = i.base_entries,
                queued = i.counts[0],
                "queue opened"
            );
            m.set_info(i);
            m.refresh_disk(q.dir());
            let (tx, rx) = mpsc::channel::<Envelope>(CHANNEL_BOUND);
            let task: JoinHandle<()> = tokio::spawn(owner(
                name.clone(),
                q,
                rx,
                m.clone(),
                timers,
                snapshot_root,
                stop_rx,
            ));
            owners.lock().unwrap_or_else(|e| e.into_inner()).push(task);
            let _ = handle.tx.set(tx);
            m.set_loading(false);
            loaded_tx.send_modify(|l| {
                if let Ok(c) = l {
                    *c += 1;
                }
            });
        }));
    }
    let mut wait = stop_rx;
    let join: JoinHandle<Result<()>> = tokio::spawn(async move {
        let _ = wait.wait_for(|s| *s).await;
        let _ = accept.await;
        let _ = mserve.await;
        for l in loaders {
            let _ = l.await;
        }
        let started: Vec<JoinHandle<()>> = std::mem::take(
            &mut *owners.lock().unwrap_or_else(|e| e.into_inner()),
        );
        for o in started {
            o.await.context("queue owner panicked")?;
        }
        info!("stopped");
        Ok(())
    });
    Ok(Running {
        addr,
        metrics_addr,
        stop,
        loaded: loaded_rx,
        queue_count,
        join,
        #[cfg(feature = "test-hooks")]
        handles,
    })
}

#[derive(Clone, Copy)]
struct OwnerTimers {
    fsync: Duration,
    checkpoint: Duration,
}

impl From<&ServeConfig> for OwnerTimers {
    fn from(c: &ServeConfig) -> OwnerTimers {
        OwnerTimers {
            fsync: Duration::from_millis(c.fsync_interval_ms),
            checkpoint: Duration::from_secs(c.checkpoint_interval_secs),
        }
    }
}

fn op_name(r: &Request) -> &'static str {
    match r {
        Request::Add { .. } => "ADD",
        Request::Force(_) => "FORCE",
        Request::Pop { .. } => "POP",
        Request::Touch { .. } => "TOUCH",
        Request::Complete(_) => "COMPLETE",
        Request::Uploaded(_) => "UPLOADED",
        Request::Mark { .. } => "MARK",
        Request::Requeue { .. } => "REQUEUE",
        Request::RequeueTooOld(_) => "REQUEUETOOOLD",
        Request::State(_) => "STATE",
        Request::Info => "INFO",
        Request::Snapshot => "SNAPSHOT",
        #[cfg(feature = "test-hooks")]
        Request::ForceCompact => "FORCECOMPACT",
    }
}

fn handle(
    q: &mut Queue,
    req: Request,
    params: &QueueParams,
    snapshot_root: &std::path::Path,
) -> Result<Reply, QueueError> {
    let ts: u32 = unix_now();
    Ok(match req {
        Request::Add { ids, lane } => {
            let mut out: Vec<bool> = Vec::with_capacity(ids.len());
            for id in ids {
                out.push(q.add_to(id, ts, lane)?);
            }
            Reply::Added(out)
        }
        Request::Force(id) => Reply::Force(q.force(id, ts)?),
        Request::Pop { n, lease } => Reply::Popped(q.pop(
            n.min(MAX_POP),
            lease.unwrap_or(params.lease_default),
            Instant::now(),
        )?),
        Request::Touch { id, lease } => Reply::Bool(q.touch(
            id,
            lease.unwrap_or(params.lease_default),
            Instant::now(),
        )),
        Request::Complete(ids) => {
            let n: u64 = ids.len() as u64;
            for id in ids {
                q.complete(id, ts)?;
            }
            Reply::Count(n)
        }
        Request::Uploaded(ids) => {
            let mut n: u64 = 0;
            for id in ids {
                n += u64::from(q.uploaded(id, ts)?);
            }
            Reply::Count(n)
        }
        Request::Mark {
            id,
            state,
            reason,
            year,
        } => {
            q.mark(id, state, reason, year, ts)?;
            Reply::Ok
        }
        Request::Requeue { id, lane } => Reply::Bool(q.requeue(id, lane, ts)?),
        Request::RequeueTooOld(a) => {
            Reply::TooOldScan(q.requeue_too_old(&a, ts, TOO_OLD_SCAN_BUDGET)?)
        }
        Request::State(ids) => Reply::States(if ids.len() > 1 {
            q.states(&ids)
        } else {
            ids.into_iter().map(|id| q.state(id)).collect()
        }),
        Request::Info => Reply::Info(q.info()),
        Request::Snapshot => {
            Reply::Path(q.snapshot(snapshot_root)?.display().to_string())
        }
        // The owner intercepts this before calling `handle`, because
        // starting a compaction needs the owner's compaction slot.
        #[cfg(feature = "test-hooks")]
        Request::ForceCompact => {
            Reply::Err("ForceCompact must be handled by the owner".into())
        }
    })
}

type CompactionTask = JoinHandle<(std::io::Result<CompactionOutput>, Instant)>;

async fn owner(
    name: String,
    mut q: Queue,
    mut rx: mpsc::Receiver<Envelope>,
    m: Arc<QueueMetrics>,
    t: OwnerTimers,
    snapshot_root: PathBuf,
    mut stop: watch::Receiver<bool>,
) {
    let params: QueueParams = *q.params();
    let mut fsync_tick = interval(t.fsync);
    let mut ckpt_tick = interval(t.checkpoint);
    let mut lease_tick = interval(LEASE_TICK);
    let mut comp_tick = interval(COMPACTION_TICK);
    for tk in [
        &mut fsync_tick,
        &mut ckpt_tick,
        &mut lease_tick,
        &mut comp_tick,
    ] {
        tk.set_missed_tick_behavior(MissedTickBehavior::Delay);
    }
    let mut compaction: Option<CompactionTask> = None;
    loop {
        tokio::select! {
            msg = rx.recv() => {
                let Some((req, reply_tx)) = msg else { break };
                #[cfg(feature = "test-hooks")]
                if matches!(req, Request::ForceCompact) {
                    // Start the compaction here rather than in
                    // `handle`: the job needs the owner's slot and the
                    // same `finish` path as a scheduled compaction.
                    let started: Instant = Instant::now();
                    let reply: Reply = if compaction.is_some() {
                        Reply::Err("compaction already running".into())
                    } else if let Some(job) = q.start_compaction() {
                        info!(queue = %name, generation = job.generation,
                              "forced compaction started");
                        compaction = Some(tokio::task::spawn_blocking(
                            move || (compaction::run(job), started),
                        ));
                        Reply::Ok
                    } else {
                        Reply::Err("nothing to compact".into())
                    };
                    let ok: bool = !matches!(reply, Reply::Err(_));
                    m.op("FORCECOMPACT", ok, started.elapsed().as_secs_f64());
                    let _ = reply_tx.send(reply);
                    continue;
                }
                let op: &'static str = op_name(&req);
                let started: Instant = Instant::now();
                let reply: Reply =
                    match handle(&mut q, req, &params, &snapshot_root) {
                        Ok(r) => r,
                        Err(e) => {
                            error!(queue = %name, op, error = %e,
                                   "command failed");
                            Reply::Err(e.to_string())
                        }
                    };
                let ok: bool = !matches!(reply, Reply::Err(_));
                m.op(op, ok, started.elapsed().as_secs_f64());
                m.set_info(q.info());
                let _ = reply_tx.send(reply);
            }
            _ = fsync_tick.tick() => {
                let started: Instant = Instant::now();
                match q.sync() {
                    Ok(()) => m.fsync(started.elapsed().as_secs_f64()),
                    Err(e) => error!(queue = %name, error = %e, "fsync failed"),
                }
            }
            _ = ckpt_tick.tick() => {
                if let Err(e) = q.write_checkpoint() {
                    error!(queue = %name, error = %e, "checkpoint failed");
                }
                m.refresh_disk(q.dir());
                m.set_info(q.info());
            }
            _ = lease_tick.tick() => {
                match q.expire_leases(Instant::now()) {
                    Ok(0) => {}
                    Ok(n) => {
                        warn!(queue = %name, expired = n, "leases expired");
                        m.leases_expired(n as u64);
                    }
                    Err(e) => error!(queue = %name, error = %e,
                                     "lease expiry failed"),
                }
            }
            _ = comp_tick.tick(), if compaction.is_none() => {
                // Free the terminal pairs a compaction dropped as
                // `too_old` in bounded steps, so one tick never holds
                // the owner task for long.
                q.prune_terminal_step(1_000_000);
                if q.should_compact(Instant::now())
                    && let Some(job) = q.start_compaction()
                {
                    info!(queue = %name, generation = job.generation,
                          "compaction started");
                    let started: Instant = Instant::now();
                    compaction = Some(tokio::task::spawn_blocking(move || {
                        (compaction::run(job), started)
                    }));
                }
            }
            done = async { compaction.as_mut().expect("guarded").await },
                if compaction.is_some() => {
                compaction = None;
                finish(&name, &mut q, &m, done);
            }
            _ = stop.wait_for(|s| *s) => break,
        }
    }
    if let Some(task) = compaction.take() {
        let done = task.await;
        finish(&name, &mut q, &m, done);
    }
    match q.write_checkpoint() {
        Ok(()) => info!(queue = %name, "checkpoint written at shutdown"),
        Err(e) => error!(queue = %name, error = %e, "final checkpoint failed"),
    }
}

fn finish(
    name: &str,
    q: &mut Queue,
    m: &QueueMetrics,
    done: Result<
        (std::io::Result<CompactionOutput>, Instant),
        tokio::task::JoinError,
    >,
) {
    match done {
        Ok((Ok(out), started)) => {
            let info: crate::base::BaseInfo = out.info;
            let installing: Instant = Instant::now();
            match q.finish_compaction(out) {
                Ok(cleanup) => {
                    let secs: f64 = started.elapsed().as_secs_f64();
                    m.compaction(secs, unix_now_f64());
                    m.set_info(q.info());
                    info!(queue = %name, generation = info.generation,
                      entries = info.count, seconds = secs,
                      install_seconds = installing.elapsed().as_secs_f64(),
                      "compaction finished");
                    if let Some(cleanup) = cleanup {
                        spawn_cleanup(name.to_string(), cleanup);
                    }
                }
                Err(e) => {
                    error!(queue = %name, error = %e, "installing compaction");
                    q.abort_compaction(Instant::now());
                }
            }
        }
        Ok((Err(e), _)) => {
            error!(queue = %name, error = %e, "compaction failed");
            q.abort_compaction(Instant::now());
        }
        Err(e) => {
            error!(queue = %name, error = %e, "compaction panicked");
            q.abort_compaction(Instant::now());
        }
    }
}

/// Run a compaction's cleanup (unmap and delete the old generation,
/// truncate the WAL) on a blocking thread so the queue keeps serving.
/// A failure only leaves files behind: start-up and the next
/// compaction remove them.
fn spawn_cleanup(name: String, cleanup: CompactionCleanup) {
    tokio::task::spawn_blocking(move || {
        let started: Instant = Instant::now();
        match cleanup.run() {
            Ok(()) => info!(queue = %name,
                            seconds = started.elapsed().as_secs_f64(),
                            "compaction cleanup finished"),
            Err(e) => warn!(queue = %name, error = %e,
                            "compaction cleanup failed"),
        }
    });
}

async fn accept_loop(
    listener: TcpListener,
    ctx: Arc<Ctx>,
    slots: Arc<Semaphore>,
    live: Arc<AtomicU64>,
    mut stop: watch::Receiver<bool>,
) {
    loop {
        let mut pause: bool = false;
        tokio::select! {
            res = listener.accept() => match res {
                Ok((mut stream, _)) => {
                    live.fetch_add(1, Ordering::Relaxed);
                    let live = live.clone();
                    let Ok(slot) = slots.clone().try_acquire_owned() else {
                        warn!("connection refused: limit reached");
                        tokio::spawn(async move {
                            let _ = stream
                                .write_all(
                                    b"-ERR max number of clients reached\r\n",
                                )
                                .await;
                            live.fetch_sub(1, Ordering::Relaxed);
                        });
                        continue;
                    };
                    let ctx: Arc<Ctx> = ctx.clone();
                    tokio::spawn(async move {
                        if let Err(e) = serve_conn(stream, ctx).await {
                            warn!(error = %e, "connection error");
                        }
                        drop(slot);
                        live.fetch_sub(1, Ordering::Relaxed);
                    });
                }
                Err(e) => {
                    // EMFILE and friends: pausing keeps the listener
                    // from turning one exhausted descriptor table into
                    // a log flood that rotates the evidence away.
                    warn!(error = %e, "accept failed");
                    pause = true;
                }
            },
            _ = stop.wait_for(|s| *s) => return,
        }
        if pause {
            tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
        }
    }
}

async fn serve_conn(mut stream: TcpStream, ctx: Arc<Ctx>) -> Result<()> {
    let _ = stream.set_nodelay(true);
    let mut buf: BytesMut = BytesMut::with_capacity(16 * 1024);
    let mut out: Vec<u8> = Vec::new();
    let mut conn: ConnState = ConnState::default();
    let mut parser: resp::Parser = resp::Parser::default();
    loop {
        loop {
            // Small frames only until the client has authenticated.
            let lim: &resp::Limits = if conn.authed || ctx.password.is_none() {
                &resp::AUTHED
            } else {
                &resp::PRE_AUTH
            };
            match parser.parse(&mut buf, lim) {
                Ok(Some(args)) => {
                    if args.is_empty() {
                        continue;
                    }
                    let quit: bool = args[0].eq_ignore_ascii_case(b"QUIT");
                    let v: Value = match tokio::time::timeout(
                        OWNER_WAIT,
                        dispatch(&args, &mut conn, &ctx),
                    )
                    .await
                    {
                        Ok(v) => v,
                        Err(_) => {
                            // The owner never got to this command: the
                            // client is told to retry and the socket is
                            // closed here, so an abandoned connection
                            // cannot hold a descriptor as CLOSE-WAIT
                            // waiting for an owner that is stuck.
                            warn!("request timed out waiting for the owner");
                            out.clear();
                            resp::encode(
                                &Value::Error(
                                    "ERR backlog busy, retry".to_string(),
                                ),
                                &mut out,
                            );
                            stream.write_all(&out).await?;
                            return Ok(());
                        }
                    };
                    resp::encode_proto(&v, &mut out, conn.proto);
                    if quit {
                        stream.write_all(&out).await?;
                        return Ok(());
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    let v: Value = Value::Error(format!("ERR {e}"));
                    resp::encode(&v, &mut out);
                    stream.write_all(&out).await?;
                    return Ok(());
                }
            }
        }
        if !out.is_empty() {
            stream.write_all(&out).await?;
            out.clear();
        }
        if stream.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
}

async fn metrics_loop(
    listener: TcpListener,
    queues: Vec<Arc<QueueMetrics>>,
    live: Arc<AtomicU64>,
    connection_limit: u64,
    mut stop: watch::Receiver<bool>,
) {
    let queues: Arc<Vec<Arc<QueueMetrics>>> = Arc::new(queues);
    loop {
        tokio::select! {
            res = listener.accept() => {
                let Ok((stream, _)) = res else { continue };
                let queues = queues.clone();
                let live = live.clone();
                tokio::spawn(async move {
                    let _ = serve_metrics(
                        stream, &queues, &live, connection_limit,
                    )
                    .await;
                });
            }
            _ = stop.wait_for(|s| *s) => return,
        }
    }
}

async fn serve_metrics(
    mut s: TcpStream,
    queues: &[Arc<QueueMetrics>],
    live: &AtomicU64,
    connection_limit: u64,
) -> std::io::Result<()> {
    let mut req: Vec<u8> = Vec::new();
    let mut chunk: [u8; 1024] = [0; 1024];
    while !req.windows(4).any(|w| w == b"\r\n\r\n") && req.len() < 8192 {
        let n: usize = s.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        req.extend_from_slice(&chunk[..n]);
    }
    let first: String = String::from_utf8_lossy(&req)
        .lines()
        .next()
        .unwrap_or("")
        .to_string();
    let path: &str = first.split_whitespace().nth(1).unwrap_or("");
    let (status, body): (&str, String) =
        if first.starts_with("GET ") && path == "/metrics" {
            let stats: metrics::ProcessStats = metrics::process_stats(
                live.load(Ordering::Relaxed),
                connection_limit,
            );
            ("200 OK", metrics::render(queues, &stats))
        } else {
            ("404 Not Found", "not found\n".to_string())
        };
    let head: String = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    s.write_all(head.as_bytes()).await?;
    s.write_all(body.as_bytes()).await?;
    s.shutdown().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn test_cfg(dir: &std::path::Path) -> ServeConfig {
        let mut c: ServeConfig = crate::config::tests::cfg(&[
            "--listen",
            "127.0.0.1:0",
            "--metrics-listen",
            "127.0.0.1:0",
            "--fsync-interval-ms",
            "50",
        ]);
        c.data_dir = dir.to_path_buf();
        c
    }

    async fn roundtrip(s: &mut TcpStream, cmd: &[u8]) -> Vec<u8> {
        s.write_all(cmd).await.unwrap();
        let mut buf: Vec<u8> = vec![0; 4096];
        let n: usize = s.read(&mut buf).await.unwrap();
        buf.truncate(n);
        buf
    }

    async fn http_get(addr: std::net::SocketAddr, path: &str) -> String {
        let mut s: TcpStream = TcpStream::connect(addr).await.unwrap();
        let req: String = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut out: String = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commands_get_loading_until_queue_opens() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
        let r: Running = start_with_open_gate(test_cfg(d.path()), gate_rx)
            .await
            .unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        assert_eq!(roundtrip(&mut s, b"PING\r\n").await, b"+PONG\r\n");
        let info: &[u8] = b"BACKLOG.INFO youtube:video\r\n";
        assert_eq!(
            roundtrip(&mut s, info).await,
            b"-LOADING backlog-server is loading youtube:video\r\n".to_vec()
        );
        let m: String = http_get(r.metrics_addr, "/metrics").await;
        assert!(
            m.contains("backlog_loading{queue=\"youtube:video\"} 1"),
            "{m}"
        );
        assert!(!m.contains("backlog_items{queue=\"youtube:video\""), "{m}");
        gate_tx.send(()).unwrap();
        let deadline: Instant = Instant::now() + Duration::from_secs(5);
        loop {
            let got: Vec<u8> = roundtrip(&mut s, info).await;
            if !got.starts_with(b"-LOADING") {
                assert!(got.starts_with(b"*"), "{got:?}");
                break;
            }
            assert!(Instant::now() < deadline, "queue never opened");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let m: String = http_get(r.metrics_addr, "/metrics").await;
        assert!(
            m.contains("backlog_loading{queue=\"youtube:video\"} 0"),
            "{m}"
        );
        assert!(m.contains("backlog_items{queue=\"youtube:video\""), "{m}");
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn start_fails_when_a_queue_cannot_open() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let cfg: ServeConfig = test_cfg(d.path());
        let qdir: PathBuf = cfg.queue_dir("youtube:video");
        std::fs::create_dir_all(&qdir).unwrap();
        std::fs::write(qdir.join(crate::queue::IMPORTING), b"").unwrap();
        let err: anyhow::Error = match start(cfg).await {
            Ok(_) => panic!("start succeeded"),
            Err(e) => e,
        };
        assert!(format!("{err:#}").contains("youtube:video"), "{err:#}");
    }

    #[tokio::test]
    async fn serve_roundtrip_over_tcp() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let add: &[u8] =
            b"*3\r\n$11\r\nBACKLOG.ADD\r\n$13\r\nyoutube:video\r\n\
              $11\r\ndQw4w9WgXcQ\r\n";
        assert_eq!(roundtrip(&mut s, add).await, b"*1\r\n:1\r\n");
        let pop: &[u8] =
            b"*3\r\n$11\r\nBACKLOG.POP\r\n$13\r\nyoutube:video\r\n$1\r\n5\r\n";
        assert_eq!(
            roundtrip(&mut s, pop).await,
            b"*1\r\n*2\r\n$11\r\ndQw4w9WgXcQ\r\n:0\r\n".to_vec()
        );
        let m: String = http_get(r.metrics_addr, "/metrics").await;
        assert!(m.starts_with("HTTP/1.1 200"), "{m}");
        assert!(
            m.contains(
                "backlog_items{queue=\"youtube:video\",state=\"queued\"} 1"
            ),
            "{m}"
        );
        assert!(
            m.contains(
                "backlog_items{queue=\"youtube:video\",state=\"leased\"} 1"
            ),
            "{m}"
        );
        assert!(http_get(r.metrics_addr, "/nope").await.contains("404"));
        drop(s);
        r.shutdown().await.unwrap();

        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let st: &[u8] = b"BACKLOG.STATE youtube:video dQw4w9WgXcQ\r\n";
        assert_eq!(
            roundtrip(&mut s, st).await,
            b"*1\r\n$6\r\nqueued\r\n".to_vec()
        );
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn serve_rejects_over_connection_limit() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut c: ServeConfig = test_cfg(d.path());
        c.max_connections = 1;
        let r: Running = start(c).await.unwrap();
        let mut first: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        assert_eq!(roundtrip(&mut first, b"PING\r\n").await, b"+PONG\r\n");
        let mut second: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let reply: Vec<u8> = roundtrip(&mut second, b"PING\r\n").await;
        assert_eq!(reply, b"-ERR max number of clients reached\r\n");
        drop(first);
        drop(second);
        r.shutdown().await.unwrap();
    }
}
