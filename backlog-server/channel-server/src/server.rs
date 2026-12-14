//! TCP listener, the owner task, `/metrics` and graceful shutdown,
//! following the video server's shape.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use backlog_core::conn::{self, AppHandler, ServeOptions, ServerName};
use backlog_core::pacing::{Pacer, WritePacing};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::info;

use crate::app::{
    ChannelApp, FreeSpace, OwnerRuntime, OwnerTask, SNAPSHOT_WAIT,
    spawn_owner_with,
};
use crate::config::ServeConfig;
use crate::metrics::ChannelMetrics;
use crate::owner::{Owner, OwnerConfig};
use crate::store::StoreConfig;

/// How often expired leases are requeued.
const LEASE_TICK: Duration = Duration::from_secs(10);

/// How often stale snapshots are reclaimed; the first tick is the
/// startup sweep.
const RECLAIM_TICK: Duration = Duration::from_secs(300);

/// A started server.
pub struct Running {
    /// RESP listener address.
    pub addr: SocketAddr,
    /// Metrics listener address.
    pub metrics_addr: SocketAddr,
    stop: watch::Sender<bool>,
    owner: OwnerTask,
    serving: JoinHandle<Result<()>>,
}

impl Running {
    /// Stop accepting, let the owner finish its batch, fsync and
    /// checkpoint, and wait for both tasks.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(true);
        self.serving.await.context("server task panicked")??;
        self.owner.join().await.context("owner task panicked")?;
        Ok(())
    }
}

/// Run until SIGTERM or SIGINT, then shut down cleanly.
pub async fn run(cfg: ServeConfig) -> Result<()> {
    let running: Running = start(cfg).await?;
    shutdown_signal().await;
    info!("shutdown requested");
    running.shutdown().await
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

/// Open the store, start the owner task and bind both listeners.
pub async fn start(cfg: ServeConfig) -> Result<Running> {
    cfg.validate()?;
    std::fs::create_dir_all(&cfg.data_dir)
        .with_context(|| format!("creating {}", cfg.data_dir.display()))?;
    #[cfg(test)]
    let store_config = {
        let mut config = StoreConfig {
            tiers: usize::from(cfg.tiers),
            ..StoreConfig::default()
        };
        if let Some(bytes) = cfg.hooks.wal_segment_bytes {
            config.wal_segment_bytes = bytes;
        }
        config
    };
    #[cfg(not(test))]
    let store_config = StoreConfig {
        tiers: usize::from(cfg.tiers),
        ..StoreConfig::default()
    };
    let owner_config: OwnerConfig = OwnerConfig {
        tiers: cfg.tiers,
        lease_seconds: cfg.lease_seconds(),
        caps: cfg.caps(),
    };
    // A staging directory can only be a leftover from a previous
    // process: remove it on cold start, before the store opens. This is
    // deliberately not in `Store::open`, which also runs on the reopen
    // after an import.
    crate::snapshot::remove_staging(&cfg.data_dir).with_context(|| {
        format!("removing staging in {}", cfg.data_dir.display())
    })?;
    let dir = cfg.data_dir.clone();
    let owner: Owner = tokio::task::spawn_blocking(move || {
        Owner::open(&dir, &store_config, owner_config, unix_now())
    })
    .await
    .context("owner open task panicked")??;
    #[cfg(feature = "test-hooks")]
    let owner: Owner = with_checkpoint_hold(owner);

    let (stop, stop_rx) = watch::channel(false);
    let metrics: Arc<ChannelMetrics> = Arc::new(ChannelMetrics::new());
    #[cfg(test)]
    let free_space: FreeSpace = test_free_space(&cfg.hooks);
    #[cfg(not(test))]
    let free_space: FreeSpace = Arc::new(fs_free_bytes);
    #[cfg(test)]
    let lease_tick: Duration = cfg.hooks.lease_tick.unwrap_or(LEASE_TICK);
    #[cfg(not(test))]
    let lease_tick: Duration = LEASE_TICK;
    #[cfg(test)]
    let reclaim_interval: Duration =
        cfg.hooks.reclaim_tick.unwrap_or(RECLAIM_TICK);
    #[cfg(not(test))]
    let reclaim_interval: Duration = RECLAIM_TICK;
    #[cfg(test)]
    let snapshot_wait: Duration =
        cfg.hooks.snapshot_wait.unwrap_or(SNAPSHOT_WAIT);
    #[cfg(not(test))]
    let snapshot_wait: Duration = SNAPSHOT_WAIT;
    let rt = OwnerRuntime {
        lease_tick,
        checkpoint_interval: cfg.checkpoint_period(),
        merge_interval: cfg.merge_period(),
        snapshot_max_age: Duration::from_secs(cfg.snapshot_max_age),
        reclaim_interval,
        snapshot_wait,
        reserve_bytes: cfg.disk_reserve_bytes,
        backup_merge_fraction: cfg.backup_merge_fraction,
        pacer: Pacer::new(WritePacing::default()),
        data_dir: cfg.data_dir.clone(),
        metrics,
        connection_limit: cfg.max_connections as u64,
        scan_wait: Duration::from_secs(cfg.scan_wait_secs),
        free_space,
        stop: stop_rx.clone(),
        stop_tx: stop.clone(),
        mem: Arc::default(),
        #[cfg(test)]
        hooks: cfg.hooks.clone(),
    };
    crate::memstats::spawn_sampler(cfg.data_dir.clone(), Arc::clone(&rt.mem));
    let (app, owner): (Arc<ChannelApp>, OwnerTask) =
        spawn_owner_with(owner, rt);

    let bind: SocketAddr = cfg.listen;
    let listener: TcpListener = TcpListener::bind(bind)
        .await
        .with_context(|| format!("binding {bind}"))?;
    let metrics_bind: SocketAddr = cfg.metrics_listen;
    let mlistener: TcpListener = TcpListener::bind(metrics_bind)
        .await
        .with_context(|| format!("binding {metrics_bind}"))?;
    let addr: SocketAddr = listener.local_addr()?;
    let metrics_addr: SocketAddr = mlistener.local_addr()?;
    info!(%addr, %metrics_addr, "listening");
    let handler: Arc<dyn AppHandler> = app;
    let opts: ServeOptions = ServeOptions {
        name: ServerName("channel-server"),
        auth: cfg.password().map(str::to_owned),
        limits: backlog_core::resp::AUTHED,
        max_connections: cfg.max_connections,
        metrics_listener: Some(mlistener),
        stop: stop_rx,
    };
    let serving: JoinHandle<Result<()>> =
        tokio::spawn(conn::serve(listener, opts, handler));
    Ok(Running {
        addr,
        metrics_addr,
        stop,
        owner,
        serving,
    })
}

/// Test-only: set the checkpoint hold from
/// `CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS` (whole seconds).
#[cfg(feature = "test-hooks")]
fn with_checkpoint_hold(mut owner: Owner) -> Owner {
    const HOLD_ENV: &str = "CHANNEL_SERVER_TEST_CHECKPOINT_HOLD_SECS";
    let secs: u64 = std::env::var(HOLD_ENV)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0);
    if secs > 0 {
        tracing::warn!(
            hold_secs = secs,
            "test hook: every checkpoint holds its store view this long"
        );
    }
    owner.checkpoint_hold = Duration::from_secs(secs);
    owner
}

fn unix_now() -> u32 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as u32)
        .unwrap_or(0)
}

/// Free bytes on the file system holding *path*, via `statvfs`.
fn fs_free_bytes(path: &Path) -> u64 {
    use std::os::unix::ffi::OsStrExt;
    let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return 0;
    };
    // SAFETY: statvfs only writes into the struct handed to it and
    // reads nothing but the NUL-terminated path.
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: see above; the CString outlives the call.
    let rc: i32 = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return 0;
    }
    (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64)
}

/// The test free-space reader: an injected value when set, `statvfs`
/// otherwise. A missing path means no space.
#[cfg(test)]
fn test_free_space(hooks: &crate::app::TestHooks) -> FreeSpace {
    match &hooks.free_space {
        Some(value) => {
            let value = Arc::clone(value);
            Arc::new(move |_: &Path| {
                value.load(std::sync::atomic::Ordering::Relaxed)
            })
        }
        None => Arc::new(fs_free_bytes),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::time::Instant;

    use crate::app::{BatchGate, SyncGate, TestHooks};
    use crate::id::ChannelId;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn test_cfg(dir: &Path) -> ServeConfig {
        let mut cfg: ServeConfig = crate::config::tests::test_config(&[
            "--listen",
            "127.0.0.1:0",
            "--metrics-listen",
            "127.0.0.1:0",
            "--merge-interval",
            "1",
            "--checkpoint-interval",
            "1",
        ]);
        cfg.data_dir = dir.to_path_buf();
        // The sandbox's free space is not 10 GiB; tests that do not
        // override the reserve let merges run.
        cfg.disk_reserve_bytes = 0;
        cfg
    }

    fn cmd(parts: &[&str]) -> Vec<u8> {
        let mut out: String = format!("*{}\r\n", parts.len());
        for part in parts {
            out.push_str(&format!("${}\r\n{}\r\n", part.len(), part));
        }
        out.into_bytes()
    }

    async fn roundtrip(s: &mut TcpStream, bytes: &[u8]) -> Vec<u8> {
        s.write_all(bytes).await.unwrap();
        let mut buf: Vec<u8> = vec![0; 8192];
        let n: usize = s.read(&mut buf).await.unwrap();
        buf.truncate(n);
        buf
    }

    async fn http_get(addr: SocketAddr, path: &str) -> String {
        let mut s: TcpStream = TcpStream::connect(addr).await.unwrap();
        let req: String = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
        s.write_all(req.as_bytes()).await.unwrap();
        let mut out: String = String::new();
        s.read_to_string(&mut out).await.unwrap();
        out
    }

    /// Fetch `/metrics` until `pred` holds or fail the test.
    async fn wait_metrics(
        addr: SocketAddr,
        pred: impl Fn(&str) -> bool,
        what: &str,
    ) -> String {
        let deadline: Instant = Instant::now() + Duration::from_secs(15);
        loop {
            let body: String = http_get(addr, "/metrics").await;
            if pred(&body) {
                return body;
            }
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ping_hello_info_over_tcp() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        assert_eq!(roundtrip(&mut s, b"PING\r\n").await, b"+PONG\r\n");
        let hello: Vec<u8> = roundtrip(&mut s, b"HELLO 2\r\n").await;
        let hello: String = String::from_utf8_lossy(&hello).into_owned();
        assert!(hello.contains("channel-server"), "{hello}");
        let info: Vec<u8> = roundtrip(&mut s, b"INFO\r\n").await;
        let info: String = String::from_utf8_lossy(&info).into_owned();
        assert!(info.contains("server:channel-server"), "{info}");
        assert!(info.contains("# Channels"), "{info}");
        assert!(info.contains("tiers:5"), "{info}");
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metrics_endpoint_lists_counts() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let id: String = ChannelId(7).to_string();
        let request: Vec<u8> =
            cmd(&["CHANNEL.ENQUEUE", &id, "scheduled", "test", "0", "0"]);
        let reply: Vec<u8> = roundtrip(&mut s, &request).await;
        assert!(reply.starts_with(b":"), "{reply:?}");
        let body: String = wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_state_count{state=\"scheduled\"} 1"),
            "a scheduled channel in /metrics",
        )
        .await;
        assert!(body.contains("channel_queued{tier=\"0\"} 1"), "{body}");
        assert!(body.contains("channel_leases{kind=\"held\"} 0"), "{body}");
        assert!(body.contains("channel_wal_bytes "), "{body}");
        assert!(body.contains("channel_fs_free_bytes "), "{body}");
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn merge_waits_when_reserve_hit() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let free: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
        cfg.disk_reserve_bytes = 1_000_000;
        cfg.hooks = TestHooks {
            free_space: Some(Arc::clone(&free)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let request: Vec<u8> = cmd(&[
            "CHANNEL.ENQUEUE",
            &ChannelId(11).to_string(),
            "scheduled",
            "test",
            "0",
            "0",
        ]);
        roundtrip(&mut s, &request).await;
        let body: String = wait_metrics(
            r.metrics_addr,
            |body| {
                body.contains("channel_merge_skipped_total{reason=\"reserve\"}")
            },
            "a merge skipped for the disk reserve",
        )
        .await;
        assert!(body.contains("channel_fs_free_bytes 0"), "{body}");
        // With the reserve satisfied the merge runs and drains the
        // delta.
        free.store(10_000_000, Ordering::Relaxed);
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_delta_bytes 0"),
            "the delta to drain after the reserve was met",
        )
        .await;
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_one_sync_per_batch() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let syncs: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
        let (entered_tx, mut entered_rx) =
            tokio::sync::mpsc::unbounded_channel();
        let gate: Arc<BatchGate> = Arc::new(BatchGate {
            entered: entered_tx,
            release: tokio::sync::Semaphore::new(0),
        });
        cfg.hooks = TestHooks {
            syncs: Some(Arc::clone(&syncs)),
            batch_gate: Some(Arc::clone(&gate)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let count: u128 = 8;
        let mut tasks = Vec::new();
        for index in 1..=count {
            let addr: SocketAddr = r.addr;
            tasks.push(tokio::spawn(async move {
                let mut s: TcpStream = TcpStream::connect(addr).await.unwrap();
                let id: String = ChannelId(index).to_string();
                roundtrip(
                    &mut s,
                    &cmd(&[
                        "CHANNEL.ENQUEUE",
                        &id,
                        "scheduled",
                        "test",
                        "0",
                        "0",
                    ]),
                )
                .await
            }));
        }
        entered_rx.recv().await.expect("the owner got a command");
        // Let every connection enqueue before the batch is drained.
        tokio::time::sleep(Duration::from_millis(300)).await;
        // Release the single batch gate permit.
        gate.release.add_permits(1);
        let mut replies: u64 = 0;
        for task in tasks {
            let reply: Vec<u8> = task.await.unwrap();
            assert!(reply.starts_with(b":"), "{reply:?}");
            replies += 1;
        }
        assert_eq!(replies, count as u64);
        assert_eq!(
            syncs.load(Ordering::Relaxed),
            1,
            "one batch cost more than one fsync"
        );
        r.shutdown().await.unwrap();
    }

    /// A checkpoint rewrites the schedule files on a blocking thread:
    /// while one is held mid-run the owner still answers commands, and
    /// what they changed survives a restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn commands_served_while_checkpoint_runs() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let (entered_tx, mut entered_rx) =
            tokio::sync::mpsc::unbounded_channel();
        let gate: Arc<BatchGate> = Arc::new(BatchGate {
            entered: entered_tx,
            release: tokio::sync::Semaphore::new(0),
        });
        cfg.hooks = TestHooks {
            checkpoint_gate: Some(Arc::clone(&gate)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        // The first checkpoint tick fires at once; hold its run.
        entered_rx.recv().await.expect("a checkpoint began");
        for index in 1..=5u128 {
            let id: String = ChannelId(index).to_string();
            let request: Vec<u8> =
                cmd(&["CHANNEL.ENQUEUE", &id, "scheduled", "test", "0", "0"]);
            let reply: Vec<u8> = tokio::time::timeout(
                Duration::from_secs(2),
                roundtrip(&mut s, &request),
            )
            .await
            .expect("ENQUEUE waited for the checkpoint");
            assert_eq!(reply, b":1\r\n");
        }
        gate.release.add_permits(1);
        wait_metrics(
            r.metrics_addr,
            |body| {
                body.contains("channel_checkpoint_run_seconds_count{} ")
                    && !body
                        .contains("channel_checkpoint_run_seconds_count{} 0")
            },
            "a finished checkpoint",
        )
        .await;
        // Let every later checkpoint, and the shutdown's, run freely.
        gate.release.add_permits(1_000);
        drop(s);
        r.shutdown().await.unwrap();

        let r: Running = start(test_cfg(d.path())).await.unwrap();
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_queued{tier=\"0\"} 5"),
            "five queued channels after the restart",
        )
        .await;
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_reply_before_sync() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let (entered_tx, mut entered_rx) =
            tokio::sync::mpsc::unbounded_channel();
        let gate: Arc<SyncGate> = Arc::new(SyncGate {
            entered: entered_tx,
            release: tokio::sync::Semaphore::new(0),
        });
        cfg.hooks = TestHooks {
            sync_gate: Some(Arc::clone(&gate)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let request: Vec<u8> = cmd(&[
            "CHANNEL.ENQUEUE",
            &ChannelId(21).to_string(),
            "scheduled",
            "test",
            "0",
            "0",
        ]);
        s.write_all(&request).await.unwrap();
        entered_rx.recv().await.expect("the batch reached its sync");
        let mut buf: Vec<u8> = vec![0; 256];
        let early =
            tokio::time::timeout(Duration::from_millis(200), s.read(&mut buf))
                .await;
        assert!(early.is_err(), "a reply arrived before the fsync");
        gate.release.add_permits(1);
        let reply =
            tokio::time::timeout(Duration::from_secs(5), s.read(&mut buf))
                .await
                .expect("no reply after the fsync")
                .unwrap();
        assert!(reply > 0);
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn merge_publishes_and_truncates_wal() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        cfg.hooks = TestHooks {
            wal_segment_bytes: Some(1),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let first: String = ChannelId(31).to_string();
        let second: String = ChannelId(32).to_string();
        for id in [&first, &second] {
            roundtrip(
                &mut s,
                &cmd(&["CHANNEL.ENQUEUE", id, "scheduled", "test", "0", "0"]),
            )
            .await;
        }
        // With 1-byte segments the first ENQUEUE's group is alone in
        // the segment named for LSN 1. Reading a "before" WAL size
        // would race the 1 s merge/checkpoint ticks, so assert on that
        // segment instead: it exists until the merges publish and the
        // checkpoint truncates the WAL below their cut.
        let first_segment: std::path::PathBuf =
            d.path().join("wal").join(format!("{:020}.log", 1));
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_delta_bytes 0"),
            "the merges to publish",
        )
        .await;
        let deadline: Instant = Instant::now() + Duration::from_secs(10);
        while first_segment.exists() {
            assert!(
                Instant::now() < deadline,
                "the WAL was not truncated: {} still exists",
                first_segment.display()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        drop(s);
        r.shutdown().await.unwrap();

        // The data survives a restart.
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let reply: Vec<u8> =
            roundtrip(&mut s, &cmd(&["CHANNEL.GETSTATE", &first])).await;
        assert!(
            String::from_utf8_lossy(&reply).contains("scheduled"),
            "{reply:?}"
        );
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_merge_retries() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let fail: Arc<AtomicBool> = Arc::new(AtomicBool::new(true));
        cfg.hooks = TestHooks {
            fail_merge: Some(Arc::clone(&fail)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        roundtrip(
            &mut s,
            &cmd(&[
                "CHANNEL.ENQUEUE",
                &ChannelId(41).to_string(),
                "scheduled",
                "test",
                "0",
                "0",
            ]),
        )
        .await;
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_merge_failures_total 1"),
            "the injected merge failure",
        )
        .await;
        assert!(!fail.load(Ordering::Relaxed), "the hook did not fire once");
        // The retry on the next tick publishes the partition.
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_delta_bytes 0"),
            "the retried merge",
        )
        .await;
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lease_expiry_timer_requeues() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        cfg.lease_timeout = 1;
        cfg.hooks = TestHooks {
            lease_tick: Some(Duration::from_millis(20)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let id: String = ChannelId(51).to_string();
        roundtrip(
            &mut s,
            &cmd(&["CHANNEL.ENQUEUE", &id, "scheduled", "test", "0", "0"]),
        )
        .await;
        let popped: Vec<u8> =
            roundtrip(&mut s, &cmd(&["CHANNEL.POP", "1", "0"])).await;
        assert!(String::from_utf8_lossy(&popped).contains(&id), "{popped:?}");
        // The one-second lease expires and the channel is requeued.
        let deadline: Instant = Instant::now() + Duration::from_secs(6);
        loop {
            let reply: Vec<u8> =
                roundtrip(&mut s, &cmd(&["CHANNEL.POP", "1", "0"])).await;
            let text: String = String::from_utf8_lossy(&reply).into_owned();
            if text.contains(&id) && text.starts_with("*2\r\n:0\r\n") {
                break;
            }
            assert!(Instant::now() < deadline, "lease never expired: {text}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cold_start_removes_staging() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let staging: PathBuf = d
            .path()
            .join(crate::snapshot::STAGING_DIR)
            .join("x")
            .join("y");
        std::fs::create_dir_all(&staging).unwrap();
        let stamp: String =
            backlog_core::snapshot::utc_stamp(u64::from(unix_now()));
        let snapshot: PathBuf =
            d.path().join(crate::snapshot::SNAPSHOTS_DIR).join(&stamp);
        std::fs::create_dir_all(&snapshot).unwrap();
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        assert!(!d.path().join(crate::snapshot::STAGING_DIR).exists());
        assert!(snapshot.exists(), "the snapshot was removed");
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnected_client_snapshot_is_reclaimed() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let (entered_tx, mut entered_rx) =
            tokio::sync::mpsc::unbounded_channel();
        let gate: Arc<BatchGate> = Arc::new(BatchGate {
            entered: entered_tx,
            release: tokio::sync::Semaphore::new(0),
        });
        let clock: Arc<AtomicU64> = Arc::new(AtomicU64::new(2_000_000_000));
        cfg.snapshot_max_age = 3_600;
        cfg.hooks = TestHooks {
            checkpoint_gate: Some(Arc::clone(&gate)),
            snapshot_clock: Some(Arc::clone(&clock)),
            reclaim_tick: Some(Duration::from_millis(50)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        // The first checkpoint tick fires at once; hold its run.
        entered_rx.recv().await.expect("a checkpoint began");
        s.write_all(&cmd(&["CHANNEL.SNAPSHOT"])).await.unwrap();
        // The client goes away while the checkpoint is still held: the
        // server cannot tell, so the snapshot is published and left.
        drop(s);
        gate.release.add_permits(1_000);
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_snapshots 1"),
            "a published snapshot nobody received",
        )
        .await;
        // Age it past the max: the reclaim sweep removes it.
        clock.store(2_000_007_200, Ordering::Relaxed);
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_snapshots 0"),
            "the orphaned snapshot to be reclaimed",
        )
        .await;
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshot_past_wait_leaves_nothing() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut cfg: ServeConfig = test_cfg(d.path());
        let (entered_tx, mut entered_rx) =
            tokio::sync::mpsc::unbounded_channel();
        let gate: Arc<BatchGate> = Arc::new(BatchGate {
            entered: entered_tx,
            release: tokio::sync::Semaphore::new(0),
        });
        cfg.hooks = TestHooks {
            checkpoint_gate: Some(Arc::clone(&gate)),
            snapshot_wait: Some(Duration::from_millis(100)),
            reclaim_tick: Some(Duration::from_millis(50)),
            ..TestHooks::default()
        };
        let r: Running = start(cfg).await.unwrap();
        entered_rx.recv().await.expect("a checkpoint began");
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let reply: Vec<u8> =
            roundtrip(&mut s, &cmd(&["CHANNEL.SNAPSHOT"])).await;
        let text: String = String::from_utf8_lossy(&reply).into_owned();
        assert!(text.contains("ERR backlog busy, retry"), "{text}");
        // The owner keeps the abandoned request until the checkpoint
        // publishes, but the client is gone, so it must not leave a
        // directory behind. The metrics body can still show the
        // pre-request snapshot count, so poll until a fresh snapshot
        // is admitted: that only happens once the slot is released.
        gate.release.add_permits(1_000);
        wait_metrics(
            r.metrics_addr,
            |body| body.contains("channel_snapshots 0"),
            "an abandoned snapshot to leave nothing",
        )
        .await;
        let deadline: Instant = Instant::now() + Duration::from_secs(10);
        loop {
            let mut s2: TcpStream = TcpStream::connect(r.addr).await.unwrap();
            let reply: Vec<u8> =
                roundtrip(&mut s2, &cmd(&["CHANNEL.SNAPSHOT"])).await;
            drop(s2);
            if reply.starts_with(b"$") {
                break;
            }
            assert!(
                reply.starts_with(b"-BUSY"),
                "unexpected reply: {reply:?}"
            );
            assert!(
                Instant::now() < deadline,
                "the abandoned request never released the slot"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // Only the successful snapshot exists: the abandoned one left
        // nothing behind.
        assert_eq!(crate::snapshot::count(d.path()), 1);
        drop(s);
        r.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_syncs_and_checkpoints() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let id: String = ChannelId(61).to_string();
        let reply: Vec<u8> = roundtrip(
            &mut s,
            &cmd(&["CHANNEL.ENQUEUE", &id, "scheduled", "test", "0", "0"]),
        )
        .await;
        assert!(reply.starts_with(b":"), "{reply:?}");
        drop(s);
        // Shutdown must not lose the acknowledged write.
        r.shutdown().await.unwrap();
        let r: Running = start(test_cfg(d.path())).await.unwrap();
        let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
        let reply: Vec<u8> =
            roundtrip(&mut s, &cmd(&["CHANNEL.GETSTATE", &id])).await;
        assert!(
            String::from_utf8_lossy(&reply).contains("scheduled"),
            "{reply:?}"
        );
        drop(s);
        r.shutdown().await.unwrap();
    }
}
