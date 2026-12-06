//! Command dispatch: authentication, the redis-py handshake commands
//! and the `BACKLOG.*` commands.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::codec::Codec;
use crate::lane::LaneId;
use crate::meta::{ALL_STATES, Reason, State};
use crate::queue::{
    ForceOutcome, PopItem, QueueInfo, TOO_OLD_SCAN_MAX, TooOldScan,
    TooOldScanArgs,
};
use crate::resp::Value;

/// One operation for a queue's owner task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Add {
        ids: Vec<u64>,
        lane: LaneId,
    },
    Force(u64),
    Pop {
        n: usize,
        lease: Option<Duration>,
    },
    Touch {
        id: u64,
        lease: Option<Duration>,
    },
    Complete(Vec<u64>),
    /// IDs the bulk upload API accepted.
    Uploaded(Vec<u64>),
    Mark {
        id: u64,
        state: State,
        reason: Reason,
        year: Option<u16>,
    },
    Requeue {
        id: u64,
        lane: LaneId,
    },
    RequeueTooOld(TooOldScanArgs),
    State(Vec<u64>),
    Info,
    Snapshot,
    /// Test hook (`test-hooks`): ask the owner to start a compaction
    /// now, without waiting for the periodic tick.
    #[cfg(feature = "test-hooks")]
    ForceCompact,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Added(Vec<bool>),
    Force(ForceOutcome),
    Popped(Vec<PopItem>),
    Bool(bool),
    Count(u64),
    Ok,
    States(Vec<Option<State>>),
    Info(QueueInfo),
    Path(String),
    TooOldScan(TooOldScan),
    Err(String),
    /// The queue is still being opened at startup.
    Loading(String),
}

pub type BoxReply<'a> = Pin<Box<dyn Future<Output = Reply> + Send + 'a>>;

pub trait QueueOps: Send + Sync {
    fn call(&self, req: Request) -> BoxReply<'_>;
}

pub struct QueueEntry {
    pub codec: Codec,
    pub ops: Arc<dyn QueueOps>,
    pub invalid_ids: Arc<AtomicU64>,
}

impl QueueEntry {
    pub fn new(codec: Codec, ops: Arc<dyn QueueOps>) -> QueueEntry {
        QueueEntry {
            codec,
            ops,
            invalid_ids: Arc::new(AtomicU64::new(0)),
        }
    }
}

pub struct Ctx {
    pub queues: HashMap<String, QueueEntry>,
    pub password: Option<String>,
}

#[derive(Debug)]
pub struct ConnState {
    pub authed: bool,
    /// Negotiated protocol: 2 until a successful `HELLO 3`.
    pub proto: u8,
}

impl Default for ConnState {
    fn default() -> ConnState {
        ConnState {
            authed: false,
            proto: 2,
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

fn parse_u64(b: &[u8]) -> Option<u64> {
    text(b).parse::<u64>().ok()
}

/// Longest lease a client may ask for.
pub const MAX_LEASE_SECS: u64 = 7 * 24 * 3600;

/// A client-supplied lease in seconds, 1..=MAX_LEASE_SECS.
fn parse_lease(b: &[u8]) -> Result<Duration, Value> {
    match parse_u64(b) {
        Some(s) if (1..=MAX_LEASE_SECS).contains(&s) => {
            Ok(Duration::from_secs(s))
        }
        Some(_) => Err(err("ERR lease out of range")),
        None => Err(err("ERR value is not an integer")),
    }
}

fn check_password(c: &Ctx, user: Option<&[u8]>, pass: &[u8]) -> bool {
    if user.is_some_and(|u| u != b"default") {
        return false;
    }
    match &c.password {
        Some(p) => p.as_bytes() == pass,
        None => true,
    }
}

fn auth(c: &Ctx, conn: &mut ConnState, args: &[Vec<u8>]) -> Value {
    let (user, pass): (Option<&[u8]>, &[u8]) = match args.len() {
        2 => (None, &args[1]),
        3 => (Some(&args[1]), &args[2]),
        _ => return wrong_args(),
    };
    if check_password(c, user, pass) {
        conn.authed = true;
        ok()
    } else {
        err("WRONGPASS invalid username-password pair")
    }
}

fn hello(c: &Ctx, conn: &mut ConnState, args: &[Vec<u8>]) -> Value {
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
                if !check_password(c, Some(&args[i + 1]), &args[i + 2]) {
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
        (bulk("server"), bulk("backlog-server")),
        (bulk("version"), bulk(env!("CARGO_PKG_VERSION"))),
        (bulk("proto"), Value::Int(i64::from(proto))),
        (bulk("id"), Value::Int(0)),
        (bulk("mode"), bulk("standalone")),
        (bulk("role"), bulk("master")),
        (bulk("modules"), Value::Array(Some(Vec::new()))),
    ])
}

/// Execute one command.
pub async fn dispatch(
    args: &[Vec<u8>],
    conn: &mut ConnState,
    c: &Ctx,
) -> Value {
    let Some(first) = args.first() else {
        return err("ERR empty command");
    };
    let name: String = upper(first);
    if c.password.is_none() {
        conn.authed = true;
    }
    match name.as_str() {
        "AUTH" => return auth(c, conn, args),
        "HELLO" => return hello(c, conn, args),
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
        "INFO" => bulk("# Server\r\nserver:backlog-server\r\n"),
        "QUIT" => ok(),
        n if n.starts_with("BACKLOG.") => backlog(&n[8..], args, c).await,
        _ => err("ERR unknown command"),
    }
}

async fn backlog(op: &str, args: &[Vec<u8>], c: &Ctx) -> Value {
    let Some(qname) = args.get(1) else {
        return wrong_args();
    };
    let Some(q) = c.queues.get(text(qname)) else {
        return err("ERR unknown queue");
    };
    let rest: &[Vec<u8>] = &args[2..];
    let one_id = |b: &[u8]| -> Option<u64> {
        let r: Option<u64> = q.codec.encode(text(b)).ok();
        if r.is_none() {
            q.invalid_ids.fetch_add(1, Ordering::Relaxed);
        }
        r
    };
    let req: Request = match op {
        "ADD" => {
            let (lane, id_args): (LaneId, &[Vec<u8>]) = match rest {
                [kw, tail @ ..] if upper(kw) == "PRIORITY" => {
                    (LaneId::Priority, tail)
                }
                _ => (LaneId::Main, rest),
            };
            if id_args.is_empty() {
                return wrong_args();
            }
            let enc: Vec<Option<u64>> =
                id_args.iter().map(|b| one_id(b)).collect();
            let ids: Vec<u64> = enc.iter().flatten().copied().collect();
            let added: Vec<bool> = if ids.is_empty() {
                Vec::new()
            } else {
                match q.ops.call(Request::Add { ids, lane }).await {
                    Reply::Added(v) => v,
                    other => return reply_value(other, q.codec),
                }
            };
            let mut it = added.into_iter();
            let out: Vec<Value> = enc
                .iter()
                .map(|e| match e {
                    None => Value::Int(-1),
                    Some(_) => Value::Int(i64::from(it.next() == Some(true))),
                })
                .collect();
            return Value::Array(Some(out));
        }
        "FORCE" => match rest {
            [id] => match one_id(id) {
                Some(id) => Request::Force(id),
                None => return err("ERR invalid id"),
            },
            _ => return wrong_args(),
        },
        "POP" => {
            let (n, lease) = match rest {
                [n] => (n, None),
                [n, kw, s] if upper(kw) == "LEASE" => match parse_lease(s) {
                    Ok(l) => (n, Some(l)),
                    Err(v) => return v,
                },
                _ => return wrong_args(),
            };
            let Some(n) = parse_u64(n) else {
                return err("ERR value is not an integer");
            };
            Request::Pop {
                n: n as usize,
                lease,
            }
        }
        "TOUCH" => {
            let (id, lease) = match rest {
                [id] => (id, None),
                [id, s] => match parse_lease(s) {
                    Ok(l) => (id, Some(l)),
                    Err(v) => return v,
                },
                _ => return wrong_args(),
            };
            match one_id(id) {
                Some(id) => Request::Touch { id, lease },
                None => return err("ERR invalid id"),
            }
        }
        "COMPLETE" => {
            if rest.is_empty() {
                return wrong_args();
            }
            let ids: Vec<u64> = rest.iter().filter_map(|b| one_id(b)).collect();
            if ids.is_empty() {
                return Value::Int(0);
            }
            Request::Complete(ids)
        }
        "UPLOADED" => {
            if rest.is_empty() {
                return wrong_args();
            }
            let ids: Vec<u64> = rest.iter().filter_map(|b| one_id(b)).collect();
            if ids.is_empty() {
                return Value::Int(0);
            }
            Request::Uploaded(ids)
        }
        "MARK" => {
            let (id, state, reason, year) = match rest {
                [id, state, reason] => (id, state, reason, None),
                [id, state, reason, kw, y] if upper(kw) == "YEAR" => {
                    (id, state, reason, Some(y))
                }
                _ => return wrong_args(),
            };
            let state: State = match State::parse(text(state)) {
                // `uploaded` is not terminal: BACKLOG.UPLOADED sets it.
                Some(s) if s.is_terminal() => s,
                _ => return err("ERR bad state"),
            };
            let year: Option<u16> = match year {
                None => None,
                Some(y) => match text(y).parse::<u16>() {
                    Ok(y) => Some(y),
                    Err(_) => return err("ERR invalid year"),
                },
            };
            if year.is_some() && state != State::TooOld {
                return err("ERR year only for too_old");
            }
            match one_id(id) {
                Some(id) => Request::Mark {
                    id,
                    state,
                    reason: Reason::from_name(text(reason)),
                    year,
                },
                None => return err("ERR invalid id"),
            }
        }
        "REQUEUE" => {
            let (id, lane) = match rest {
                [id] => (id, LaneId::Main),
                [id, kw] if upper(kw) == "PRIORITY" => (id, LaneId::Priority),
                _ => return wrong_args(),
            };
            match one_id(id) {
                Some(id) => Request::Requeue { id, lane },
                None => return err("ERR invalid id"),
            }
        }
        "REQUEUETOOOLD" => {
            if rest.len() < 3 {
                return wrong_args();
            }
            let Some(cursor) = parse_u64(&rest[0]) else {
                return err("ERR invalid cursor");
            };
            let Some(count) = parse_u64(&rest[1]) else {
                return err("ERR count out of range");
            };
            if count == 0 || count > TOO_OLD_SCAN_MAX as u64 {
                return err("ERR count out of range");
            }
            let Ok(from_year) = text(&rest[2]).parse::<u16>() else {
                return err("ERR invalid year");
            };
            let mut include_unknown: bool = false;
            let mut dry_run: bool = false;
            for flag in &rest[3..] {
                match upper(flag).as_str() {
                    "UNKNOWN" => include_unknown = true,
                    "DRYRUN" => dry_run = true,
                    _ => return err("ERR syntax error"),
                }
            }
            Request::RequeueTooOld(TooOldScanArgs {
                cursor,
                count: count as usize,
                from_year,
                include_unknown,
                dry_run,
            })
        }
        "STATE" => {
            if rest.is_empty() {
                return wrong_args();
            }
            let enc: Vec<Option<u64>> =
                rest.iter().map(|b| q.codec.encode(text(b)).ok()).collect();
            let ids: Vec<u64> = enc.iter().flatten().copied().collect();
            let states: Vec<Option<State>> = if ids.is_empty() {
                Vec::new()
            } else {
                match q.ops.call(Request::State(ids)).await {
                    Reply::States(v) => v,
                    other => return reply_value(other, q.codec),
                }
            };
            let mut it = states.into_iter();
            let out: Vec<Value> = enc
                .iter()
                .map(|e| match e {
                    None => Value::Bulk(None),
                    Some(_) => match it.next().flatten() {
                        Some(s) => bulk(s.name()),
                        None => Value::Bulk(None),
                    },
                })
                .collect();
            return Value::Array(Some(out));
        }
        "INFO" if rest.is_empty() => Request::Info,
        "SNAPSHOT" if rest.is_empty() => Request::Snapshot,
        "INFO" | "SNAPSHOT" => return wrong_args(),
        _ => return err("ERR unknown command"),
    };
    let r: Reply = q.ops.call(req).await;
    reply_value(r, q.codec)
}

fn reply_value(r: Reply, codec: Codec) -> Value {
    match r {
        Reply::Added(v) => Value::Array(Some(
            v.into_iter().map(|b| Value::Int(i64::from(b))).collect(),
        )),
        Reply::Force(o) => Value::Simple(o.name().into()),
        Reply::Popped(items) => Value::Array(Some(
            items
                .into_iter()
                .map(|p| {
                    Value::Array(Some(vec![
                        bulk(&codec.decode(p.id)),
                        Value::Int(i64::from(p.force)),
                    ]))
                })
                .collect(),
        )),
        Reply::Bool(b) => Value::Int(i64::from(b)),
        Reply::Count(n) => Value::Int(n as i64),
        Reply::Ok => ok(),
        Reply::States(v) => Value::Array(Some(
            v.into_iter()
                .map(|s| match s {
                    Some(s) => bulk(s.name()),
                    None => Value::Bulk(None),
                })
                .collect(),
        )),
        Reply::Info(i) => info_value(&i),
        Reply::Path(p) => bulk(&p),
        Reply::TooOldScan(s) => {
            let mut out: Vec<Value> = vec![
                bulk(&s.next_cursor.to_string()),
                Value::Int(i64::from(s.done)),
                Value::Int(s.scanned as i64),
            ];
            for (year, n) in &s.by_year {
                let name: String = match year {
                    Some(y) => y.to_string(),
                    None => "unknown".to_string(),
                };
                out.push(bulk(&name));
                out.push(Value::Int(*n as i64));
            }
            Value::Array(Some(out))
        }
        Reply::Err(e) => Value::Error(format!("ERR io: {e}")),
        Reply::Loading(q) => {
            Value::Error(format!("LOADING backlog-server is loading {q}"))
        }
    }
}

fn info_value(i: &QueueInfo) -> Value {
    let mut out: Vec<Value> = Vec::new();
    for s in ALL_STATES {
        out.push(bulk(s.name()));
        out.push(Value::Int(i.counts[s as usize] as i64));
    }
    for (k, v) in [
        ("leased", i.leased),
        ("lane_main", i.lane_main),
        ("lane_priority", i.lane_priority),
        ("base_entries", i.base_entries),
        ("delta_entries", i.delta_entries),
        ("generation", i.generation),
    ] {
        out.push(bulk(k));
        out.push(Value::Int(v as i64));
    }
    Value::Array(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Fake {
        seen: Mutex<Vec<Request>>,
    }

    impl QueueOps for Fake {
        fn call(&self, req: Request) -> BoxReply<'_> {
            self.seen.lock().unwrap().push(req.clone());
            let r: Reply = match req {
                Request::Add { ids, .. } => {
                    Reply::Added(ids.iter().map(|i| i % 2 == 0).collect())
                }
                Request::Pop { .. } => Reply::Popped(vec![
                    PopItem {
                        id: 0,
                        force: false,
                    },
                    PopItem {
                        id: u64::MAX,
                        force: true,
                    },
                ]),
                Request::Complete(ids) => Reply::Count(ids.len() as u64),
                Request::Uploaded(ids) => Reply::Count(ids.len() as u64),
                Request::Info => Reply::Info(QueueInfo {
                    counts: [1, 2, 3, 4, 5, 6, 0],
                    ..QueueInfo::default()
                }),
                Request::RequeueTooOld(_) => Reply::TooOldScan(TooOldScan {
                    next_cursor: 11,
                    done: false,
                    scanned: 3,
                    by_year: [(Some(2019), 2), (None, 1)].into_iter().collect(),
                }),
                _ => Reply::Ok,
            };
            Box::pin(async move { r })
        }
    }

    fn ctx(password: Option<&str>) -> (Ctx, Arc<Fake>) {
        let fake: Arc<Fake> = Arc::new(Fake::default());
        let mut queues: HashMap<String, QueueEntry> = HashMap::new();
        queues.insert(
            "youtube:video".into(),
            QueueEntry::new(Codec::YoutubeVideo, fake.clone()),
        );
        (
            Ctx {
                queues,
                password: password.map(String::from),
            },
            fake,
        )
    }

    fn a(v: &[&str]) -> Vec<Vec<u8>> {
        v.iter().map(|s| s.as_bytes().to_vec()).collect()
    }

    async fn run(c: &Ctx, conn: &mut ConnState, v: &[&str]) -> Value {
        dispatch(&a(v), conn, c).await
    }

    fn bulk(s: &str) -> Value {
        Value::Bulk(Some(s.as_bytes().to_vec()))
    }

    #[tokio::test]
    async fn noauth_before_auth() {
        let (c, _) = ctx(Some("pw"));
        let mut conn: ConnState = ConnState::default();
        let v: Value =
            run(&c, &mut conn, &["BACKLOG.INFO", "youtube:video"]).await;
        assert_eq!(v, Value::Error("NOAUTH Authentication required.".into()));
        assert_eq!(
            run(&c, &mut conn, &["PING"]).await,
            Value::Simple("PONG".into())
        );
        assert_eq!(
            run(&c, &mut conn, &["AUTH", "pw"]).await,
            Value::Simple("OK".into())
        );
        assert!(matches!(
            run(&c, &mut conn, &["BACKLOG.INFO", "youtube:video"]).await,
            Value::Array(_)
        ));
    }

    #[tokio::test]
    async fn auth_wrong_password() {
        let (c, _) = ctx(Some("pw"));
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(&c, &mut conn, &["AUTH", "default", "nope"]).await;
        assert_eq!(
            v,
            Value::Error("WRONGPASS invalid username-password pair".into())
        );
        assert!(!conn.authed);
        let v: Value = run(&c, &mut conn, &["AUTH", "default", "pw"]).await;
        assert_eq!(v, Value::Simple("OK".into()));
        let mut conn3: ConnState = ConnState::default();
        let v: Value =
            run(&c, &mut conn3, &["HELLO", "3", "AUTH", "default", "pw"]).await;
        assert!(matches!(v, Value::Map(_)));
        assert!(conn3.authed);
    }

    #[tokio::test]
    async fn handshake_commands_ok() {
        let (c, _) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        for cmd in [
            &["CLIENT", "SETNAME", "x"][..],
            &["CLIENT", "SETINFO", "LIB-NAME", "redis-py"],
            &["client", "setinfo", "LIB-VER", "8.1.0"],
            &["SELECT", "0"],
        ] {
            assert_eq!(
                run(&c, &mut conn, cmd).await,
                Value::Simple("OK".into()),
                "{cmd:?}"
            );
        }
        assert!(matches!(
            run(&c, &mut conn, &["SELECT", "3"]).await,
            Value::Error(_)
        ));
        assert!(matches!(run(&c, &mut conn, &["HELLO", "4"]).await,
                         Value::Error(e) if e.starts_with("NOPROTO")));
        assert!(matches!(
            run(&c, &mut conn, &["HELLO", "2"]).await,
            Value::Map(_)
        ));
        assert_eq!(conn.proto, 2);
        let Value::Map(m) = run(&c, &mut conn, &["HELLO", "3"]).await else {
            panic!("not a map");
        };
        assert!(m.contains(&(bulk("proto"), Value::Int(3))));
        assert_eq!(conn.proto, 3);
    }

    #[test]
    fn loading_reply_bytes() {
        let v: Value =
            reply_value(Reply::Loading("q".into()), Codec::YoutubeVideo);
        let mut out: Vec<u8> = Vec::new();
        crate::resp::encode(&v, &mut out);
        assert_eq!(out, b"-LOADING backlog-server is loading q\r\n");
    }

    #[tokio::test]
    async fn add_priority_keyword_parses_lane() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.ADD",
                "youtube:video",
                "priority",
                "AAAAAAAAAAE",
                "AAAAAAAAAAI",
            ],
        )
        .await;
        let Value::Array(Some(items)) = v else {
            panic!("not an array: {v:?}");
        };
        assert_eq!(items.len(), 2);
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::Add {
                ids: vec![1, 2],
                lane: LaneId::Priority,
            }
        );
    }

    #[tokio::test]
    async fn add_without_keyword_uses_main() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        run(
            &c,
            &mut conn,
            &["BACKLOG.ADD", "youtube:video", "AAAAAAAAAAE"],
        )
        .await;
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::Add {
                ids: vec![1],
                lane: LaneId::Main,
            }
        );
    }

    #[tokio::test]
    async fn add_priority_without_ids_is_wrong_args() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value =
            run(&c, &mut conn, &["BACKLOG.ADD", "youtube:video", "PRIORITY"])
                .await;
        assert!(matches!(v, Value::Error(_)), "{v:?}");
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn add_reports_invalid_per_id() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        // AAAAAAAAAAA encodes to 0 (even -> added), AAAAAAAAAAE to 1.
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.ADD",
                "youtube:video",
                "AAAAAAAAAAA",
                "bad",
                "AAAAAAAAAAE",
            ],
        )
        .await;
        assert_eq!(
            v,
            Value::Array(Some(vec![
                Value::Int(1),
                Value::Int(-1),
                Value::Int(0),
            ]))
        );
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::Add {
                ids: vec![0, 1],
                lane: LaneId::Main,
            }
        );
        let e: &QueueEntry = &c.queues["youtube:video"];
        assert_eq!(e.invalid_ids.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn uploaded_command_parses_ids_and_counts() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.UPLOADED",
                "youtube:video",
                "AAAAAAAAAAA",
                "AAAAAAAAAAE",
            ],
        )
        .await;
        assert_eq!(v, Value::Int(2));
        assert_eq!(fake.seen.lock().unwrap()[0], Request::Uploaded(vec![0, 1]),);
    }

    #[tokio::test]
    async fn uploaded_command_without_ids_is_wrong_args() {
        let (c, _) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        assert_eq!(
            run(&c, &mut conn, &["BACKLOG.UPLOADED", "youtube:video"]).await,
            Value::Error("ERR wrong number of arguments".into()),
        );
    }

    #[tokio::test]
    async fn mark_rejects_uploaded() {
        let (c, _) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        assert_eq!(
            run(
                &c,
                &mut conn,
                &[
                    "BACKLOG.MARK",
                    "youtube:video",
                    "AAAAAAAAAAA",
                    "uploaded",
                    "none",
                ],
            )
            .await,
            Value::Error("ERR bad state".into()),
        );
    }

    #[tokio::test]
    async fn pop_reply_shape() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &["backlog.pop", "youtube:video", "2", "LEASE", "90"],
        )
        .await;
        assert_eq!(
            v,
            Value::Array(Some(vec![
                Value::Array(Some(vec![bulk("AAAAAAAAAAA"), Value::Int(0)])),
                Value::Array(Some(vec![bulk("__________8"), Value::Int(1)])),
            ]))
        );
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::Pop {
                n: 2,
                lease: Some(Duration::from_secs(90)),
            }
        );
    }

    #[tokio::test]
    async fn mark_and_requeue_parse() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.MARK",
                "youtube:video",
                "AAAAAAAAAAE",
                "failed",
                "weird_reason",
            ],
        )
        .await;
        assert_eq!(v, Value::Simple("OK".into()));
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.MARK",
                "youtube:video",
                "AAAAAAAAAAE",
                "scraped",
                "x",
            ],
        )
        .await;
        assert_eq!(v, Value::Error("ERR bad state".into()));
        run(
            &c,
            &mut conn,
            &[
                "BACKLOG.REQUEUE",
                "youtube:video",
                "AAAAAAAAAAE",
                "PRIORITY",
            ],
        )
        .await;
        let seen = fake.seen.lock().unwrap();
        assert_eq!(
            seen[0],
            Request::Mark {
                id: 1,
                state: State::Failed,
                reason: Reason::Other,
                year: None,
            }
        );
        assert_eq!(
            seen[1],
            Request::Requeue {
                id: 1,
                lane: LaneId::Priority
            }
        );
    }

    #[tokio::test]
    async fn mark_with_year_parses() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.MARK",
                "youtube:video",
                "AAAAAAAAAAE",
                "too_old",
                "too_old",
                "YEAR",
                "2019",
            ],
        )
        .await;
        assert_eq!(v, Value::Simple("OK".into()));
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::Mark {
                id: 1,
                state: State::TooOld,
                reason: Reason::TooOld,
                year: Some(2019),
            }
        );
    }

    #[tokio::test]
    async fn mark_year_bad_value_errors() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.MARK",
                "youtube:video",
                "AAAAAAAAAAE",
                "too_old",
                "too_old",
                "YEAR",
                "abc",
            ],
        )
        .await;
        assert_eq!(v, Value::Error("ERR invalid year".into()));
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn mark_year_wrong_state_errors() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.MARK",
                "youtube:video",
                "AAAAAAAAAAE",
                "failed",
                "other",
                "YEAR",
                "2019",
            ],
        )
        .await;
        assert_eq!(v, Value::Error("ERR year only for too_old".into()));
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn requeuetooold_parses_and_replies() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.REQUEUETOOOLD",
                "youtube:video",
                "10",
                "1000",
                "2015",
                "UNKNOWN",
                "DRYRUN",
            ],
        )
        .await;
        assert_eq!(
            v,
            Value::Array(Some(vec![
                bulk("11"),
                Value::Int(0),
                Value::Int(3),
                bulk("unknown"),
                Value::Int(1),
                bulk("2019"),
                Value::Int(2),
            ]))
        );
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::RequeueTooOld(TooOldScanArgs {
                cursor: 10,
                count: 1000,
                from_year: 2015,
                include_unknown: true,
                dry_run: true,
            })
        );
    }

    #[tokio::test]
    async fn requeuetooold_cursor_above_i64_max() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        run(
            &c,
            &mut conn,
            &[
                "BACKLOG.REQUEUETOOOLD",
                "youtube:video",
                "18446744073709551000",
                "1000",
                "0",
            ],
        )
        .await;
        assert_eq!(
            fake.seen.lock().unwrap()[0],
            Request::RequeueTooOld(TooOldScanArgs {
                cursor: 18_446_744_073_709_551_000,
                count: 1000,
                from_year: 0,
                include_unknown: false,
                dry_run: false,
            })
        );
        let v: Value = reply_value(
            Reply::TooOldScan(TooOldScan {
                next_cursor: u64::MAX - 1,
                done: true,
                scanned: 0,
                by_year: BTreeMap::new(),
            }),
            Codec::YoutubeVideo,
        );
        assert_eq!(
            v,
            Value::Array(Some(vec![
                bulk("18446744073709551614"),
                Value::Int(1),
                Value::Int(0),
            ]))
        );
    }

    #[tokio::test]
    async fn requeuetooold_count_zero_errors() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &["BACKLOG.REQUEUETOOOLD", "youtube:video", "0", "0", "2015"],
        )
        .await;
        assert_eq!(v, Value::Error("ERR count out of range".into()));
        assert!(fake.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn requeuetooold_count_over_cap_errors() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let v: Value = run(
            &c,
            &mut conn,
            &[
                "BACKLOG.REQUEUETOOOLD",
                "youtube:video",
                "0",
                "1000001",
                "2015",
            ],
        )
        .await;
        assert_eq!(v, Value::Error("ERR count out of range".into()));
        assert!(fake.seen.lock().unwrap().is_empty());
        let bad_cursor: Value = run(
            &c,
            &mut conn,
            &["BACKLOG.REQUEUETOOOLD", "youtube:video", "x", "1", "2015"],
        )
        .await;
        assert_eq!(bad_cursor, Value::Error("ERR invalid cursor".into()));
        let bad_year: Value = run(
            &c,
            &mut conn,
            &["BACKLOG.REQUEUETOOOLD", "youtube:video", "0", "1", "x"],
        )
        .await;
        assert_eq!(bad_year, Value::Error("ERR invalid year".into()));
    }

    #[tokio::test]
    async fn info_reply_pairs() {
        let (c, _) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        let Value::Array(Some(v)) =
            run(&c, &mut conn, &["BACKLOG.INFO", "youtube:video"]).await
        else {
            panic!("not an array");
        };
        assert_eq!(
            &v[..4],
            &[
                bulk("queued"),
                Value::Int(1),
                bulk("scraped"),
                Value::Int(2)
            ]
        );
        assert_eq!(v.len(), 26);
    }

    #[tokio::test]
    async fn unknown_queue_error() {
        let (c, _) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        assert_eq!(
            run(&c, &mut conn, &["BACKLOG.INFO", "tiktok:video"]).await,
            Value::Error("ERR unknown queue".into())
        );
        assert_eq!(
            run(&c, &mut conn, &["BACKLOG.ADD", "youtube:video"]).await,
            Value::Error("ERR wrong number of arguments".into())
        );
        assert_eq!(
            run(&c, &mut conn, &["FLUSHALL"]).await,
            Value::Error("ERR unknown command".into())
        );
    }
    #[tokio::test]
    async fn lease_out_of_range_rejected() {
        let (c, fake) = ctx(None);
        let mut conn: ConnState = ConnState::default();
        for cmd in [
            &[
                "BACKLOG.TOUCH",
                "youtube:video",
                "AAAAAAAAAAE",
                "18446744073709551615",
            ][..],
            &["BACKLOG.TOUCH", "youtube:video", "AAAAAAAAAAE", "0"],
            &["BACKLOG.POP", "youtube:video", "5", "LEASE", "604801"],
        ] {
            assert_eq!(
                run(&c, &mut conn, cmd).await,
                Value::Error("ERR lease out of range".into()),
                "{cmd:?}"
            );
        }
        assert!(fake.seen.lock().unwrap().is_empty());
    }
}
