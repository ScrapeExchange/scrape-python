//! The [`AppHandler`] front end: a channel that hands every `CHANNEL.*`
//! command to one owner task and answers from a cached INFO snapshot.
//!
//! [`spawn_owner`] starts the task that owns the [`Owner`]; the task
//! parses each command with [`Request::parse`], runs it at the server
//! clock and refreshes the cached INFO section before replying. The
//! [`ChannelApp`] handle can be shared between connections: it never
//! touches the owner's state directly and its INFO snapshot never
//! blocks.

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use backlog_core::conn::{AppHandler, BoxFuture, ConnState};
use backlog_core::resp::Value;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering::Relaxed;
use tokio::sync::{mpsc, oneshot};

use crate::commands::{Reply, Request, error_reply};
use crate::id::ChannelId;
use crate::owner::Owner;
use crate::scan::{ScanJob, ScanOutcome};

/// Queue depth for commands waiting on the owner task.
const QUEUE_DEPTH: usize = 1_024;

/// Most scans running at once. A scan holds a [`ScanView`], and while
/// it does, a commit to any partition the view holds clones that
/// partition's delta: a long scan can pin up to a whole delta's worth
/// of copies, and every extra concurrent scan another. Past the limit
/// a scan is refused with `-BUSY` before its view is kept.
///
/// [`ScanView`]: crate::store::ScanView
const MAX_SCANS: usize = 4;

/// One command's argument vector and the channel its reply goes to.
type Command = (Vec<Vec<u8>>, oneshot::Sender<Value>);

/// A finished `REAPSOFT` scan waiting for the owner's commit phase.
struct ReapDone {
    due: Vec<ChannelId>,
    now: u32,
    reply: oneshot::Sender<Value>,
}

/// The shared handle the connection layer calls.
pub struct ChannelApp {
    tx: mpsc::Sender<Command>,
    info: Arc<Mutex<String>>,
}

/// Start the task that owns *owner* and return the handler and its
/// join handle.
pub fn spawn_owner(
    owner: Owner,
) -> (Arc<ChannelApp>, tokio::task::JoinHandle<()>) {
    let (tx, mut rx) = mpsc::channel::<Command>(QUEUE_DEPTH);
    let (scan_tx, mut scan_rx) = mpsc::channel::<ReapDone>(QUEUE_DEPTH);
    let scans: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));
    let info: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let cached: Arc<Mutex<String>> = Arc::clone(&info);
    let handle: tokio::task::JoinHandle<()> = tokio::spawn(async move {
        let mut owner: Owner = owner;
        set_snapshot(&cached, &owner);
        // The INFO section is rebuilt at most once per clock second:
        // building it walks the lease table.
        let mut snapshot_at: u32 = now_seconds();
        loop {
            tokio::select! {
                incoming = rx.recv() => {
                    let Some((args, reply)) = incoming else {
                        break;
                    };
                    let now: u32 = now_seconds();
                    match Request::parse(&args) {
                        Ok(request) => match owner.dispatch(request, now) {
                            Reply::Now(value) => {
                                if now != snapshot_at {
                                    set_snapshot(&cached, &owner);
                                    snapshot_at = now;
                                }
                                let _ = reply.send(value);
                            }
                            Reply::Scan(job) => {
                                let running: Arc<AtomicUsize> =
                                    Arc::clone(&scans);
                                if running.fetch_add(1, Relaxed) >= MAX_SCANS
                                {
                                    running.fetch_sub(1, Relaxed);
                                    // Dropping the job releases its view.
                                    drop(job);
                                    let _ = reply.send(Value::Error(
                                        "BUSY too many scans in progress"
                                            .to_string(),
                                    ));
                                    continue;
                                }
                                tokio::spawn(run_scan(
                                    job,
                                    reply,
                                    scan_tx.clone(),
                                    running,
                                ));
                            }
                        },
                        Err(text) => {
                            let _ = reply.send(error_reply(text));
                        }
                    }
                }
                Some(done) = scan_rx.recv() => {
                    let value: Value = owner.apply_reap(done.due, done.now);
                    let _ = done.reply.send(value);
                }
            }
        }
    });
    (Arc::new(ChannelApp { tx, info }), handle)
}

fn set_snapshot(cached: &Mutex<String>, owner: &Owner) {
    if let Ok(mut body) = cached.lock() {
        *body = info_section(owner);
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

/// Run one scan on the blocking pool, then reply from here (the owner
/// loop has moved on) or hand `REAPSOFT`'s due list back to the owner.
async fn run_scan(
    job: ScanJob,
    reply: oneshot::Sender<Value>,
    scan_tx: mpsc::Sender<ReapDone>,
    running: Arc<AtomicUsize>,
) {
    let outcome: Result<ScanOutcome, tokio::task::JoinError> =
        tokio::task::spawn_blocking(move || job.run_outcome()).await;
    // The view is gone with the job.
    running.fetch_sub(1, Relaxed);
    match outcome {
        Ok(ScanOutcome::Reply(value)) => {
            let _ = reply.send(value);
        }
        Ok(ScanOutcome::ReapDue { due, now }) => {
            let done: ReapDone = ReapDone { due, now, reply };
            let _ = scan_tx.send(done).await;
        }
        Err(err) => {
            let _ = reply.send(error_reply(format!("scan failed: {err}")));
        }
    }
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
    async fn dispatch(&self, cmd: &[Vec<u8>]) -> Value {
        let (tx, rx) = oneshot::channel();
        if self.tx.send((cmd.to_vec(), tx)).await.is_err() {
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
        _conn: &'a mut ConnState,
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
            self.dispatch(cmd).await
        })
    }

    fn info_sections(&self) -> String {
        match self.info.lock() {
            Ok(body) => body.clone(),
            Err(_) => String::new(),
        }
    }

    fn metrics(&self) -> String {
        // TODO(Task 17): render the channel metrics families.
        String::new()
    }
}
