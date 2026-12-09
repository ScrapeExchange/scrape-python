//! The shared connection layer: RESP accept loop, per-connection
//! parsing and encoding, the connection limit, the generic redis
//! commands and the HTTP `/metrics` server.
//!
//! Everything queue-specific lives behind [`AppHandler`]. Commands the
//! layer does not know are handed to the application after the
//! authentication gate; the application's reply is encoded with the
//! connection's negotiated protocol.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tracing::warn;

use crate::resp::{self, Limits, Value};

/// A reply produced by an [`AppHandler`], allowed to borrow from the
/// command and the connection.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Upper bound on one command. Without it a connection whose request
/// is stuck behind the queue owner never reads again, so a client that
/// gave up is only noticed as a CLOSE-WAIT socket holding a descriptor
/// it will never release.
///
/// A scan runs on a blocking thread, not behind the owner, so the app
/// raises this bound for those commands ([`AppHandler::wait_timeout`]).
pub const OWNER_WAIT: Duration = Duration::from_secs(30);
/// Pause after `accept()` fails, so an exhausted descriptor table
/// cannot turn the listener into a hot loop that writes ~1,500 log
/// lines a second and rotates its own evidence away.
const ACCEPT_ERROR_PAUSE: Duration = Duration::from_millis(100);

/// RESP connections currently open, across every server in the
/// process. The metrics handler reports it as `backlog_connections`.
static LIVE: AtomicU64 = AtomicU64::new(0);

/// Client connections currently open on any RESP listener.
pub fn connections() -> u64 {
    LIVE.load(Ordering::Relaxed)
}

/// The name a server reports in `INFO` and `HELLO`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerName(pub &'static str);

impl ServerName {
    pub fn as_str(self) -> &'static str {
        self.0
    }
}

/// Per-connection protocol state.
#[derive(Debug, Default)]
pub struct ConnState {
    pub authed: bool,
    /// Negotiated protocol: 2 until a successful `HELLO 3`.
    pub proto: u8,
    /// Set by the app for a request that may outlive [`OWNER_WAIT`].
    /// The connection layer flips it when it gives up on the request,
    /// so the work behind it stops instead of running to the end for a
    /// client that is no longer there.
    pub abandon: Option<Arc<AtomicBool>>,
}

/// The queue-specific half of a server.
pub trait AppHandler: Send + Sync + 'static {
    /// Answer one command the shared layer does not handle. Called
    /// only after the authentication gate.
    fn call<'a>(
        &'a self,
        cmd: &'a [Vec<u8>],
        conn: &'a mut ConnState,
    ) -> BoxFuture<'a, Value>;

    /// Sections appended to the generic `INFO` reply after the server
    /// section. Return an empty string for none.
    fn info_sections(&self) -> String;

    /// The whole `/metrics` body.
    fn metrics(&self) -> String;

    /// How long the connection layer waits for *cmd* before it answers
    /// "busy" and closes the socket. The default is [`OWNER_WAIT`]; an
    /// app whose command runs outside the owner — a scan, say — asks
    /// for the longer bound it actually needs.
    fn wait_timeout(&self, cmd: &[Vec<u8>]) -> Duration {
        let _ = cmd;
        OWNER_WAIT
    }
}

/// Everything [`serve`] needs to run.
pub struct ServeOptions {
    pub name: ServerName,
    pub auth: Option<String>,
    /// Limits for an authenticated connection. Unauthenticated
    /// connections always use [`resp::PRE_AUTH`].
    pub limits: Limits,
    pub max_connections: usize,
    pub metrics_listener: Option<TcpListener>,
    pub stop: watch::Receiver<bool>,
}

struct State {
    name: ServerName,
    auth: Option<String>,
    limits: Limits,
    app: Arc<dyn AppHandler>,
}

/// Accept RESP connections and, when present, serve `/metrics` on
/// *opts.metrics_listener*. Returns once *opts.stop* turns true and
/// both loops have stopped.
pub async fn serve(
    listener: TcpListener,
    opts: ServeOptions,
    app: Arc<dyn AppHandler>,
) -> anyhow::Result<()> {
    let state: Arc<State> = Arc::new(State {
        name: opts.name,
        auth: opts.auth,
        limits: opts.limits,
        app: app.clone(),
    });
    let slots: Arc<Semaphore> = Arc::new(Semaphore::new(opts.max_connections));
    let mut resp_stop: watch::Receiver<bool> = opts.stop.clone();
    let mut http_stop: watch::Receiver<bool> = opts.stop;
    let resp = accept_loop(listener, state, slots, &mut resp_stop);
    match opts.metrics_listener {
        Some(mlistener) => {
            let http = metrics_loop(mlistener, app, &mut http_stop);
            tokio::try_join!(resp, http)?;
        }
        None => resp.await?,
    }
    Ok(())
}

async fn accept_loop(
    listener: TcpListener,
    state: Arc<State>,
    slots: Arc<Semaphore>,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<()> {
    loop {
        let mut pause: bool = false;
        tokio::select! {
            res = listener.accept() => match res {
                Ok((mut stream, _)) => {
                    LIVE.fetch_add(1, Ordering::Relaxed);
                    let Ok(slot) = slots.clone().try_acquire_owned() else {
                        warn!("connection refused: limit reached");
                        tokio::spawn(async move {
                            let _ = stream
                                .write_all(
                                    b"-ERR max number of clients reached\r\n",
                                )
                                .await;
                            LIVE.fetch_sub(1, Ordering::Relaxed);
                        });
                        continue;
                    };
                    let state: Arc<State> = state.clone();
                    tokio::spawn(async move {
                        if let Err(e) = serve_conn(stream, state).await {
                            warn!(error = %e, "connection error");
                        }
                        drop(slot);
                        LIVE.fetch_sub(1, Ordering::Relaxed);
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
            _ = stop.wait_for(|s| *s) => return Ok(()),
        }
        if pause {
            tokio::time::sleep(ACCEPT_ERROR_PAUSE).await;
        }
    }
}

async fn serve_conn(
    mut stream: TcpStream,
    state: Arc<State>,
) -> anyhow::Result<()> {
    let _ = stream.set_nodelay(true);
    let mut buf: BytesMut = BytesMut::with_capacity(16 * 1024);
    let mut out: Vec<u8> = Vec::new();
    let mut conn: ConnState = ConnState::default();
    let mut parser: resp::Parser = resp::Parser::default();
    loop {
        loop {
            // Small frames only until the client has authenticated.
            let lim: &Limits = if conn.authed || state.auth.is_none() {
                &state.limits
            } else {
                &resp::PRE_AUTH
            };
            match parser.parse(&mut buf, lim) {
                Ok(Some(args)) => {
                    if args.is_empty() {
                        continue;
                    }
                    let quit: bool = args[0].eq_ignore_ascii_case(b"QUIT");
                    let v: Value = match answer_command(&args, &mut conn, &state)
                        .await
                    {
                        Some(v) => v,
                        None => {
                            // The owner never got to this command, or a
                            // scan outlived its bound: the client is
                            // told to retry and the socket is closed
                            // here, so an abandoned connection cannot
                            // hold a descriptor as CLOSE-WAIT while the
                            // work behind it keeps running.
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

fn ok() -> Value {
    Value::Simple("OK".into())
}

fn err(msg: &str) -> Value {
    Value::Error(msg.to_string())
}

fn bulk(s: &str) -> Value {
    Value::Bulk(Some(s.as_bytes().to_vec()))
}

fn wrong_args() -> Value {
    err("ERR wrong number of arguments")
}

fn text(b: &[u8]) -> &str {
    std::str::from_utf8(b).unwrap_or("")
}

fn upper(b: &[u8]) -> String {
    text(b).to_ascii_uppercase()
}

fn check_password(
    auth: Option<&str>,
    user: Option<&[u8]>,
    pass: &[u8],
) -> bool {
    if user.is_some_and(|u| u != b"default") {
        return false;
    }
    match auth {
        Some(p) => p.as_bytes() == pass,
        None => true,
    }
}

fn auth(auth: Option<&str>, conn: &mut ConnState, args: &[Vec<u8>]) -> Value {
    let (user, pass): (Option<&[u8]>, &[u8]) = match args.len() {
        2 => (None, &args[1]),
        3 => (Some(&args[1]), &args[2]),
        _ => return wrong_args(),
    };
    if check_password(auth, user, pass) {
        conn.authed = true;
        ok()
    } else {
        err("WRONGPASS invalid username-password pair")
    }
}

fn hello(
    name: ServerName,
    auth_opt: Option<&str>,
    conn: &mut ConnState,
    args: &[Vec<u8>],
) -> Value {
    let proto: u8 = match args.get(1).map(|v| text(v)) {
        None => conn.proto,
        Some("2") => 2,
        Some("3") => 3,
        Some(_) => return err("NOPROTO unsupported protocol version"),
    };
    let mut i: usize = 2;
    while i < args.len() {
        match upper(&args[i]).as_str() {
            "AUTH" if i + 2 < args.len() => {
                if !check_password(auth_opt, Some(&args[i + 1]), &args[i + 2]) {
                    return err("WRONGPASS invalid username-password pair");
                }
                conn.authed = true;
                i += 3;
            }
            "SETNAME" if i + 1 < args.len() => i += 2,
            _ => return err("ERR syntax error"),
        }
    }
    conn.proto = proto;
    Value::Map(vec![
        (bulk("server"), bulk(name.as_str())),
        (bulk("version"), bulk(env!("CARGO_PKG_VERSION"))),
        (bulk("proto"), Value::Int(i64::from(proto))),
        (bulk("id"), Value::Int(0)),
        (bulk("mode"), bulk("standalone")),
        (bulk("role"), bulk("master")),
        (bulk("modules"), Value::Array(Some(Vec::new()))),
    ])
}

/// Run one command under the wait its app asks for, and abandon the
/// work behind it when the wait runs out.
///
/// `None` means the connection layer gave up: the caller answers
/// "busy" and closes the socket.
async fn answer_command(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    state: &State,
) -> Option<Value> {
    let wait: Duration = state.app.wait_timeout(args);
    match tokio::time::timeout(wait, handle_command(args, conn, state)).await {
        Ok(value) => Some(value),
        Err(_) => {
            if let Some(abandon) = conn.abandon.take() {
                abandon.store(true, Ordering::Relaxed);
            }
            None
        }
    }
}

async fn handle_command(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    state: &State,
) -> Value {
    let Some(first) = args.first() else {
        return err("ERR empty command");
    };
    let name: String = upper(first);
    if state.auth.is_none() {
        conn.authed = true;
    }
    match name.as_str() {
        "AUTH" => return auth(state.auth.as_deref(), conn, args),
        "HELLO" => return hello(state.name, state.auth.as_deref(), conn, args),
        "PING" => {
            return match args.get(1) {
                Some(m) => Value::Bulk(Some(m.clone())),
                None => Value::Simple("PONG".into()),
            };
        }
        _ => {}
    }
    if !conn.authed {
        return err("NOAUTH Authentication required.");
    }
    match name.as_str() {
        "CLIENT" => {
            if args.get(1).is_some_and(|s| upper(s) == "GETNAME") {
                Value::Bulk(None)
            } else {
                ok()
            }
        }
        "SELECT" => match args.get(1).map(|v| text(v)) {
            Some("0") => ok(),
            Some(_) => err("ERR DB index is out of range"),
            None => wrong_args(),
        },
        "COMMAND" => Value::Array(Some(Vec::new())),
        "INFO" => {
            let body: String = format!(
                "# Server\r\nserver:{}\r\n{}",
                state.name.as_str(),
                state.app.info_sections()
            );
            Value::Bulk(Some(body.into_bytes()))
        }
        "QUIT" => ok(),
        _ => state.app.call(args, conn).await,
    }
}

async fn metrics_loop(
    listener: TcpListener,
    app: Arc<dyn AppHandler>,
    stop: &mut watch::Receiver<bool>,
) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            res = listener.accept() => {
                let Ok((stream, _)) = res else { continue };
                let app: Arc<dyn AppHandler> = app.clone();
                tokio::spawn(async move {
                    let _ = serve_metrics(stream, &*app).await;
                });
            }
            _ = stop.wait_for(|s| *s) => return Ok(()),
        }
    }
}

async fn serve_metrics(
    mut s: TcpStream,
    app: &dyn AppHandler,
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
            ("200 OK", app.metrics())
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

    struct Dummy;

    impl AppHandler for Dummy {
        fn call<'a>(
            &'a self,
            _cmd: &'a [Vec<u8>],
            _conn: &'a mut ConnState,
        ) -> BoxFuture<'a, Value> {
            Box::pin(async { Value::Error("ERR unknown command".into()) })
        }

        fn info_sections(&self) -> String {
            String::new()
        }

        fn metrics(&self) -> String {
            "metrics-body\n".to_string()
        }
    }

    fn state(auth: Option<&str>) -> Arc<State> {
        state_with(Arc::new(Dummy), auth)
    }

    fn state_with(app: Arc<dyn AppHandler>, auth: Option<&str>) -> Arc<State> {
        Arc::new(State {
            name: ServerName("test-server"),
            auth: auth.map(String::from),
            limits: crate::resp::AUTHED,
            app,
        })
    }

    /// An app whose command outlives the wait it asks for.
    struct Slow {
        wait: Duration,
    }

    impl AppHandler for Slow {
        fn call<'a>(
            &'a self,
            _cmd: &'a [Vec<u8>],
            _conn: &'a mut ConnState,
        ) -> BoxFuture<'a, Value> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Value::Simple("late".into())
            })
        }

        fn info_sections(&self) -> String {
            String::new()
        }

        fn metrics(&self) -> String {
            String::new()
        }

        fn wait_timeout(&self, _cmd: &[Vec<u8>]) -> Duration {
            self.wait
        }
    }

    /// A command past its wait is answered with "busy", and the work
    /// behind it is told to stop so a scan gives its slot back instead
    /// of running for a client that is gone.
    #[tokio::test]
    async fn abandoned_command_sets_the_stop_flag() {
        let app: Arc<dyn AppHandler> = Arc::new(Slow {
            wait: Duration::from_millis(20),
        });
        let s: Arc<State> = state_with(app, None);
        let mut conn: ConnState = ConnState::default();
        let abandon: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
        conn.abandon = Some(Arc::clone(&abandon));

        let out: Option<Value> =
            answer_command(&a(&["CHANNEL.SCHEDSTATS"]), &mut conn, &s).await;

        assert!(out.is_none(), "the wait was not enforced");
        assert!(
            abandon.load(Ordering::Relaxed),
            "the abandoned work was not told to stop",
        );
        assert!(conn.abandon.is_none(), "the flag was not consumed");
    }

    fn a(v: &[&str]) -> Vec<Vec<u8>> {
        v.iter().map(|s| s.as_bytes().to_vec()).collect()
    }

    async fn run(state: &State, conn: &mut ConnState, v: &[&str]) -> Value {
        handle_command(&a(v), conn, state).await
    }

    fn bulk(s: &str) -> Value {
        Value::Bulk(Some(s.as_bytes().to_vec()))
    }

    #[tokio::test]
    async fn conn_hello_auth_ping_client() {
        let s: Arc<State> = state(Some("pw"));
        let mut conn: ConnState = ConnState::default();

        // AUTH wrong password is rejected and leaves the connection
        // unauthenticated.
        let v: Value = run(&s, &mut conn, &["AUTH", "default", "nope"]).await;
        assert_eq!(
            v,
            Value::Error("WRONGPASS invalid username-password pair".into())
        );
        assert!(!conn.authed);
        assert_eq!(
            run(&s, &mut conn, &["AUTH", "pw"]).await,
            Value::Simple("OK".into())
        );
        assert!(conn.authed);

        // HELLO 2 and HELLO 3 report the server name and negotiate
        // the protocol.
        let Value::Map(m) = run(&s, &mut conn, &["HELLO", "2"]).await else {
            panic!("HELLO 2 is not a map");
        };
        assert!(m.contains(&(bulk("server"), bulk("test-server"))));
        assert!(m.contains(&(bulk("proto"), Value::Int(2))));
        assert_eq!(conn.proto, 2);
        let Value::Map(m) = run(&s, &mut conn, &["HELLO", "3"]).await else {
            panic!("HELLO 3 is not a map");
        };
        assert!(m.contains(&(bulk("proto"), Value::Int(3))));
        assert_eq!(conn.proto, 3);

        // CLIENT GETNAME after SETNAME: SETNAME is accepted and
        // GETNAME says there is no name.
        assert_eq!(
            run(&s, &mut conn, &["CLIENT", "SETNAME", "worker"]).await,
            Value::Simple("OK".into())
        );
        assert_eq!(
            run(&s, &mut conn, &["CLIENT", "GETNAME"]).await,
            Value::Bulk(None)
        );

        // INFO carries the ServerName and the PING argument is echoed.
        let Value::Bulk(Some(info)) = run(&s, &mut conn, &["INFO"]).await
        else {
            panic!("INFO is not a bulk string");
        };
        let info: String = String::from_utf8(info).unwrap();
        assert!(info.contains("server:test-server"), "{info}");
        assert_eq!(
            run(&s, &mut conn, &["PING", "hi"]).await,
            Value::Bulk(Some(b"hi".to_vec()))
        );
    }

    #[tokio::test]
    async fn conn_noauth_and_handshake_commands() {
        let s: Arc<State> = state(Some("pw"));
        let mut conn: ConnState = ConnState::default();
        assert_eq!(
            run(&s, &mut conn, &["SOME.COMMAND"]).await,
            Value::Error("NOAUTH Authentication required.".into())
        );
        assert_eq!(
            run(&s, &mut conn, &["PING"]).await,
            Value::Simple("PONG".into())
        );
        assert_eq!(
            run(&s, &mut conn, &["AUTH", "default", "pw"]).await,
            Value::Simple("OK".into())
        );

        for cmd in [
            &["CLIENT", "SETNAME", "x"][..],
            &["CLIENT", "SETINFO", "LIB-NAME", "redis-py"],
            &["client", "setinfo", "LIB-VER", "8.1.0"],
            &["SELECT", "0"],
        ] {
            assert_eq!(
                run(&s, &mut conn, cmd).await,
                Value::Simple("OK".into()),
                "{cmd:?}"
            );
        }
        assert!(matches!(
            run(&s, &mut conn, &["SELECT", "3"]).await,
            Value::Error(_)
        ));
        assert!(matches!(
            run(&s, &mut conn, &["HELLO", "4"]).await,
            Value::Error(e) if e.starts_with("NOPROTO")
        ));
        let Value::Map(m) = run(&s, &mut conn, &["HELLO", "2"]).await else {
            panic!("HELLO 2 is not a map");
        };
        assert!(m.contains(&(bulk("proto"), Value::Int(2))));
        assert_eq!(conn.proto, 2);
        let Value::Map(m) = run(&s, &mut conn, &["HELLO", "3"]).await else {
            panic!("HELLO 3 is not a map");
        };
        assert!(m.contains(&(bulk("proto"), Value::Int(3))));
        assert_eq!(conn.proto, 3);
    }

    #[tokio::test]
    async fn unknown_commands_reach_the_app() {
        let s: Arc<State> = state(None);
        let mut conn: ConnState = ConnState::default();
        assert_eq!(
            run(&s, &mut conn, &["FLUSHALL"]).await,
            Value::Error("ERR unknown command".into())
        );
    }
}
