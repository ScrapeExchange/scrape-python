//! Golden compatibility fixtures for the video store.
//!
//! Three checks pin today's externally visible behaviour before any
//! refactor:
//!
//! * [`replies_unchanged`] replays `tests/golden/replies.txt` against a
//!   server on an empty data directory and compares every reply.
//! * [`compaction_bytes_unchanged`] compacts a copy of
//!   `tests/golden/pre/` and compares the new generation with
//!   `tests/golden/post/`.
//! * [`force_compact_works`] drives `Running::force_compact` (feature
//!   `test-hooks`) and checks `INFO` reports the next generation.
//!
//! The fixtures are read-only inputs: both tests work on temp copies,
//! so running them twice changes nothing. `tests/golden/README.md`
//! documents how they were made and how to regenerate them with
//! [`regenerate_golden`] (ignored by default).

use std::path::{Path, PathBuf};
use std::time::Duration;
#[cfg(feature = "test-hooks")]
use std::time::Instant;

use backlog_server::compaction;
use backlog_server::config::ServeConfig;
use backlog_server::lane::LaneId;
use backlog_server::meta::{Reason, State};
use backlog_server::queue::{Queue, QueueParams};
use backlog_server::server::{self, Running};
use clap::Parser;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Password the capture server ran with. Not a secret: it only exists
/// so `AUTH x` has something to reject and `AUTH golden-password` has
/// something to accept.
const PASSWORD: &str = "golden-password";

/// Requests captured in `tests/golden/replies.txt`, in order. Kept in
/// code so [`regenerate_golden`] knows what to send; the test also
/// checks the fixture lists exactly these.
const REQUESTS: &[&str] = &[
    // Generic commands, before and after authentication.
    "PING",
    "BACKLOG.INFO youtube:video",
    "AUTH wrong-password",
    "AUTH golden-password",
    "HELLO 2",
    "HELLO 3",
    "CLIENT SETNAME golden",
    "CLIENT GETNAME",
    "COMMAND",
    "INFO",
    "SELECT 0",
    "SELECT 1",
    "FLUSHALL",
    "PING hello",
    // Wrong arity, one per BACKLOG command.
    "BACKLOG.ADD",
    "BACKLOG.ADD youtube:video",
    "BACKLOG.FORCE youtube:video",
    "BACKLOG.POP youtube:video",
    "BACKLOG.TOUCH youtube:video",
    "BACKLOG.COMPLETE youtube:video",
    "BACKLOG.UPLOADED youtube:video",
    "BACKLOG.MARK youtube:video",
    "BACKLOG.REQUEUE youtube:video",
    "BACKLOG.REQUEUETOOOLD youtube:video",
    "BACKLOG.STATE youtube:video",
    "BACKLOG.INFO",
    "BACKLOG.SNAPSHOT youtube:video extra",
    "BACKLOG.NOPE youtube:video",
    "BACKLOG.INFO tiktok:video",
    // Valid arguments, in one deterministic order.
    "BACKLOG.ADD youtube:video dQw4w9WgXcQ AAAAAAAAAAE",
    "BACKLOG.ADD youtube:video PRIORITY AAAAAAAAAAI",
    "BACKLOG.ADD youtube:video notanid",
    "BACKLOG.FORCE youtube:video AAAAAAAAAAI",
    "BACKLOG.POP youtube:video 1",
    "BACKLOG.POP youtube:video 10",
    "BACKLOG.TOUCH youtube:video dQw4w9WgXcQ",
    "BACKLOG.TOUCH youtube:video __________8",
    "BACKLOG.TOUCH youtube:video dQw4w9WgXcQ 0",
    "BACKLOG.COMPLETE youtube:video AAAAAAAAAAI",
    "BACKLOG.COMPLETE youtube:video notanid",
    "BACKLOG.UPLOADED youtube:video AAAAAAAAAAI",
    "BACKLOG.MARK youtube:video dQw4w9WgXcQ failed other",
    "BACKLOG.MARK youtube:video dQw4w9WgXcQ uploaded none",
    "BACKLOG.MARK youtube:video dQw4w9WgXcQ too_old too_old YEAR 2019",
    "BACKLOG.REQUEUE youtube:video dQw4w9WgXcQ PRIORITY",
    "BACKLOG.REQUEUE youtube:video dQw4w9WgXcQ",
    "BACKLOG.REQUEUETOOOLD youtube:video 0 10 2015 DRYRUN",
    "BACKLOG.REQUEUETOOOLD youtube:video 0 0 2015",
    "BACKLOG.STATE youtube:video dQw4w9WgXcQ AAAAAAAAAAE notanid",
    "BACKLOG.INFO youtube:video",
    "BACKLOG.SNAPSHOT youtube:video",
    // The metrics endpoint, and a path it must refuse.
    "HTTP /metrics",
    "HTTP /nope",
];

fn golden_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

fn params() -> QueueParams {
    QueueParams {
        lease_default: Duration::from_secs(60),
        pop_scan_limit: 100_000,
        compaction_interval: Duration::from_secs(3600),
        compaction_delta_entries: 10_000_000,
        compaction_pacing: Default::default(),
    }
}

#[derive(clap::Parser)]
struct Args {
    #[command(flatten)]
    cfg: ServeConfig,
}

fn cfg(data_dir: &Path) -> ServeConfig {
    let argv: Vec<String> = vec![
        "golden".to_string(),
        "--data-dir".to_string(),
        data_dir.display().to_string(),
        "--listen".to_string(),
        "127.0.0.1:0".to_string(),
        "--metrics-listen".to_string(),
        "127.0.0.1:0".to_string(),
        "--password".to_string(),
        PASSWORD.to_string(),
        "--fsync-interval-ms".to_string(),
        "20".to_string(),
        "--checkpoint-interval-secs".to_string(),
        "60".to_string(),
        "--compaction-interval-secs".to_string(),
        "3600".to_string(),
    ];
    Args::parse_from(argv).cfg
}

// ---- fixture encoding -------------------------------------------------

/// Escape one reply into a single fixture line: `\r`, `\n`, `\t`, `\\`
/// and every non-printable byte. The inverse is only needed by a
/// reader; the test escapes the live bytes and compares strings.
fn escape(bytes: &[u8]) -> String {
    let mut s: String = String::with_capacity(bytes.len());
    for &b in bytes {
        match b {
            b'\\' => s.push_str("\\\\"),
            b'\r' => s.push_str("\\r"),
            b'\n' => s.push_str("\\n"),
            b'\t' => s.push_str("\\t"),
            0x20..=0x7e => s.push(b as char),
            _ => s.push_str(&format!("\\x{b:02x}")),
        }
    }
    s
}

/// Replace every occurrence of *needle* in *hay* with *repl*.
fn replace_bytes(hay: &[u8], needle: &[u8], repl: &[u8]) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(hay.len());
    let mut i: usize = 0;
    while i < hay.len() {
        if hay[i..].starts_with(needle) {
            out.extend_from_slice(repl);
            i += needle.len();
        } else {
            out.push(hay[i]);
            i += 1;
        }
    }
    out
}

/// `<YYYYmmddTHHMMSSZ>` optionally followed by `-N`: the snapshot
/// directory name comes from the wall clock, so it is normalised.
fn replace_stamps(b: &[u8]) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut i: usize = 0;
    while i < b.len() {
        let stamp: bool = i + 16 <= b.len()
            && b[i..i + 8].iter().all(u8::is_ascii_digit)
            && b[i + 8] == b'T'
            && b[i + 9..i + 15].iter().all(u8::is_ascii_digit)
            && b[i + 15] == b'Z';
        if stamp {
            out.extend_from_slice(b"<STAMP>");
            i += 16;
            if i < b.len() && b[i] == b'-' {
                let mut j: usize = i + 1;
                while j < b.len() && b[j].is_ascii_digit() {
                    j += 1;
                }
                if j > i + 1 {
                    i = j;
                }
            }
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    out
}

fn line_ending(line: &[u8]) -> &'static [u8] {
    if line.ends_with(b"\r\n") {
        b"\r\n"
    } else if line.ends_with(b"\n") {
        b"\n"
    } else {
        b""
    }
}

/// Normalise one line of the HTTP response. Header byte counts
/// (`Content-Length`) and every metric value are volatile.
fn normalize_http_line(line: &[u8], in_body: bool) -> Vec<u8> {
    let ending: &[u8] = line_ending(line);
    let core: &[u8] = &line[..line.len() - ending.len()];
    let mut out: Vec<u8> = Vec::with_capacity(line.len());
    if !in_body {
        if core.starts_with(b"Content-Length:") {
            out.extend_from_slice(b"Content-Length: <N>");
            out.extend_from_slice(ending);
            return out;
        }
        out.extend_from_slice(line);
        return out;
    }
    if core.is_empty() || core.starts_with(b"#") {
        out.extend_from_slice(line);
        return out;
    }
    match core.iter().rposition(|&c| c == b' ') {
        Some(p) => {
            out.extend_from_slice(&core[..=p]);
            out.extend_from_slice(b"<N>");
            out.extend_from_slice(ending);
        }
        None => out.extend_from_slice(line),
    }
    out
}

/// Normalise a full HTTP response. Values are only volatile in a
/// `200` metrics body; an error page is compared verbatim.
fn normalize_http(b: &[u8]) -> Vec<u8> {
    let metrics: bool = b.starts_with(b"HTTP/1.1 200");
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut in_body: bool = false;
    let mut start: usize = 0;
    for i in 0..b.len() {
        if b[i] == b'\n' {
            let line: &[u8] = &b[start..=i];
            if in_body && metrics {
                out.extend_from_slice(&normalize_http_line(line, true));
            } else if in_body {
                out.extend_from_slice(line);
            } else {
                out.extend_from_slice(&normalize_http_line(line, false));
                if line == b"\r\n" {
                    in_body = true;
                }
            }
            start = i + 1;
        }
    }
    if start < b.len() {
        out.extend_from_slice(&b[start..]);
    }
    out
}

/// Normalise one reply: host paths, snapshot stamps, HTTP byte counts
/// and metric values. `INFO`'s numbers are counts and lane lengths,
/// fully determined by the request sequence, so they need no
/// normalisation here (see `tests/golden/README.md`).
fn normalize(reply: Vec<u8>, data_dir: &Path) -> Vec<u8> {
    let mut b: Vec<u8> = reply;
    let dir: Vec<u8> = data_dir.display().to_string().into_bytes();
    if !dir.is_empty() {
        b = replace_bytes(&b, &dir, b"<DATA>");
    }
    b = replace_stamps(&b);
    if b.starts_with(b"HTTP/1.1") {
        b = normalize_http(&b);
    }
    b
}

// ---- RESP client ------------------------------------------------------

async fn send_command(s: &mut TcpStream, request: &str) -> Vec<u8> {
    let args: Vec<&str> = request.split(' ').collect();
    let mut out: Vec<u8> = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a.as_bytes());
        out.extend_from_slice(b"\r\n");
    }
    s.write_all(&out).await.unwrap();
    read_reply(s).await
}

async fn read_line(s: &mut TcpStream, out: &mut Vec<u8>) {
    loop {
        let mut b: [u8; 1] = [0];
        let n: usize = s.read(&mut b).await.unwrap();
        assert!(n > 0, "connection closed in the middle of a reply");
        out.push(b[0]);
        if b[0] == b'\n' {
            return;
        }
    }
}

fn line_int(line: &[u8]) -> i64 {
    let text: &str =
        std::str::from_utf8(&line[1..line.len() - 2]).unwrap_or("");
    text.parse::<i64>().unwrap_or(0)
}

async fn read_reply_into(s: &mut TcpStream, out: &mut Vec<u8>) {
    let mut line: Vec<u8> = Vec::new();
    read_line(s, &mut line).await;
    out.extend_from_slice(&line);
    match line[0] {
        b'+' | b'-' | b':' | b'_' | b',' | b'#' => {}
        b'$' | b'=' => {
            let n: i64 = line_int(&line);
            if n >= 0 {
                let mut buf: Vec<u8> = vec![0; n as usize + 2];
                s.read_exact(&mut buf).await.unwrap();
                out.extend_from_slice(&buf);
            }
        }
        b'*' | b'~' | b'>' | b'%' => {
            let n: i64 = line_int(&line);
            let count: i64 = if line[0] == b'%' { n * 2 } else { n };
            for _ in 0..count {
                Box::pin(read_reply_into(s, out)).await;
            }
        }
        other => panic!("unexpected RESP type byte {other:?}"),
    }
}

async fn read_reply(s: &mut TcpStream) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::new();
    read_reply_into(s, &mut out).await;
    out
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> Vec<u8> {
    let mut s: TcpStream = TcpStream::connect(addr).await.unwrap();
    let req: String = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out: Vec<u8> = Vec::new();
    s.read_to_end(&mut out).await.unwrap();
    out
}

/// Decode a flat RESP array of bulk strings and integers into text
/// elements. Only used for `BACKLOG.INFO`, whose reply is that shape.
#[cfg(feature = "test-hooks")]
fn resp_elements(b: &[u8]) -> Vec<String> {
    let mut i: usize = 0;
    assert_eq!(b[0], b'*', "INFO reply is not an array");
    i += 1;
    let n: i64 = {
        let start: usize = i;
        while i + 1 < b.len() && !(b[i] == b'\r' && b[i + 1] == b'\n') {
            i += 1;
        }
        std::str::from_utf8(&b[start..i]).unwrap().parse().unwrap()
    };
    i += 2;
    let mut out: Vec<String> = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let kind: u8 = b[i];
        i += 1;
        let start: usize = i;
        while i + 1 < b.len() && !(b[i] == b'\r' && b[i + 1] == b'\n') {
            i += 1;
        }
        let line: &[u8] = &b[start..i];
        i += 2;
        match kind {
            b'$' => {
                let len: usize =
                    std::str::from_utf8(line).unwrap().parse().unwrap();
                out.push(String::from_utf8(b[i..i + len].to_vec()).unwrap());
                i += len + 2;
            }
            b':' => out.push(std::str::from_utf8(line).unwrap().to_string()),
            other => panic!("unexpected INFO element type {other:?}"),
        }
    }
    out
}

#[cfg(feature = "test-hooks")]
async fn info_generation(s: &mut TcpStream) -> u64 {
    let reply: Vec<u8> = send_command(s, "BACKLOG.INFO youtube:video").await;
    let els: Vec<String> = resp_elements(&reply);
    let mut i: usize = 0;
    while i + 1 < els.len() {
        if els[i] == "generation" {
            return els[i + 1].parse().unwrap();
        }
        i += 2;
    }
    panic!("INFO has no generation field");
}

// ---- fixture files ----------------------------------------------------

fn read_pairs() -> Vec<(String, String)> {
    let path: PathBuf = golden_dir().join("replies.txt");
    let body: String = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    let mut out: Vec<(String, String)> = Vec::new();
    for line in body.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (req, reply) = line
            .split_once('\t')
            .unwrap_or_else(|| panic!("bad fixture line {line:?}"));
        out.push((req.to_string(), reply.to_string()));
    }
    out
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let to: PathBuf = dst.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
}

fn dir_files(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out: Vec<(PathBuf, Vec<u8>)> = Vec::new();
    let mut stack: Vec<PathBuf> = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let entry = entry.unwrap();
            let p: PathBuf = entry.path();
            if entry.file_type().unwrap().is_dir() {
                stack.push(p);
            } else {
                let rel: PathBuf = p.strip_prefix(dir).unwrap().to_path_buf();
                out.push((rel, std::fs::read(&p).unwrap()));
            }
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// `pre/`: a queue after a fixed sequence of ADD/MARK calls with fixed
/// timestamps, and no compaction. Covers all seven states.
fn build_pre(dir: &Path) {
    let mut q: Queue = Queue::open(dir, params()).unwrap();
    const TS: u32 = 1_700_000_000;
    for id in [1u64, 2, 3, 4, 5, 6, 7] {
        let lane: LaneId = if id == 3 {
            LaneId::Priority
        } else {
            LaneId::Main
        };
        assert!(q.add_to(id, TS, lane).unwrap(), "id {id} is new");
    }
    q.complete(2, TS + 10).unwrap();
    q.uploaded(7, TS + 20).unwrap();
    q.force(3, TS + 30).unwrap();
    q.mark(4, State::Failed, Reason::Other, None, TS + 40)
        .unwrap();
    q.mark(5, State::Unavailable, Reason::Unavailable, None, TS + 50)
        .unwrap();
    q.mark(6, State::Removed, Reason::Operator, None, TS + 60)
        .unwrap();
    q.mark(1, State::TooOld, Reason::TooOld, Some(2019), TS + 70)
        .unwrap();
    q.sync().unwrap();
}

/// One direct compaction of an already-openable queue directory:
/// `start_compaction` + `compaction::run` + `finish_compaction`, with
/// the cleanup run so the old generation and WAL are gone.
fn compact_in_place(dir: &Path) {
    let mut q: Queue = Queue::open(dir, params()).unwrap();
    let job = q
        .start_compaction()
        .expect("the pre fixture has a non-empty delta");
    let out = compaction::run(job).unwrap();
    if let Some(cleanup) = q.finish_compaction(out).unwrap() {
        cleanup.run().unwrap();
    }
    q.sync().unwrap();
}

/// `post/`: a copy of `pre/` that went through [`compact_in_place`].
fn build_post(pre: &Path, post: &Path) {
    copy_dir(pre, post);
    compact_in_place(post);
}

// ---- tests ------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replies_unchanged() {
    let pairs: Vec<(String, String)> = read_pairs();
    let want: Vec<String> = REQUESTS.iter().map(|r| r.to_string()).collect();
    let got: Vec<String> = pairs.iter().map(|(r, _)| r.clone()).collect();
    assert_eq!(got, want, "replies.txt is stale; regenerate it");

    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let r: Running = server::start(cfg(d.path())).await.unwrap();
    let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
    for (request, expected) in &pairs {
        let reply: Vec<u8> = match request.strip_prefix("HTTP ") {
            Some(path) => http_get(r.metrics_addr, path).await,
            None => send_command(&mut s, request).await,
        };
        let got: String = escape(&normalize(reply, d.path()));
        assert_eq!(&got, expected, "reply to {request:?}");
    }
    drop(s);
    r.shutdown().await.unwrap();
}

#[test]
fn compaction_bytes_unchanged() {
    let golden: PathBuf = golden_dir();
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    copy_dir(&golden.join("pre"), d.path());
    compact_in_place(d.path());

    let want: Vec<(PathBuf, Vec<u8>)> = dir_files(&golden.join("post/base"));
    let got: Vec<(PathBuf, Vec<u8>)> = dir_files(&d.path().join("base"));
    let want_names: Vec<&PathBuf> = want.iter().map(|(p, _)| p).collect();
    let got_names: Vec<&PathBuf> = got.iter().map(|(p, _)| p).collect();
    assert_eq!(got_names, want_names, "generation file set");
    for ((name, want), (_, got)) in want.iter().zip(&got) {
        assert_eq!(got, want, "generation file {name:?}");
    }

    let want_ckpt: Vec<u8> =
        std::fs::read(golden.join("post/CHECKPOINT")).unwrap();
    let got_ckpt: Vec<u8> = std::fs::read(d.path().join("CHECKPOINT")).unwrap();
    assert_eq!(got_ckpt, want_ckpt, "CHECKPOINT");
}

#[cfg(feature = "test-hooks")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_compact_works() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let c: ServeConfig = cfg(d.path());
    copy_dir(&golden_dir().join("pre"), &c.queue_dir("youtube:video"));
    let r: Running = server::start(c).await.unwrap();
    let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
    let auth: Vec<u8> = send_command(&mut s, "AUTH golden-password").await;
    assert_eq!(auth, b"+OK\r\n");

    let before: u64 = info_generation(&mut s).await;
    r.force_compact("youtube:video").await.unwrap();
    let deadline: Instant = Instant::now() + Duration::from_secs(30);
    loop {
        let now: u64 = info_generation(&mut s).await;
        if now == before + 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "generation stayed {before}, then {now}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(info_generation(&mut s).await, before + 1);
    drop(s);
    r.shutdown().await.unwrap();
}

/// Rewrite `tests/golden/`: `replies.txt`, `pre/` and `post/`. Not run
/// by default; see `tests/golden/README.md`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "rewrites the golden fixtures; run manually to regenerate"]
async fn regenerate_golden() {
    let golden: PathBuf = golden_dir();
    let pre: PathBuf = golden.join("pre");
    let post: PathBuf = golden.join("post");
    for p in [&pre, &post] {
        match std::fs::remove_dir_all(p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => panic!("removing {}: {e}", p.display()),
        }
    }
    build_pre(&pre);

    let scratch: tempfile::TempDir = tempfile::tempdir().unwrap();
    build_post(&pre, scratch.path());
    copy_dir(scratch.path(), &post);

    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let r: Running = server::start(cfg(d.path())).await.unwrap();
    let mut s: TcpStream = TcpStream::connect(r.addr).await.unwrap();
    let mut body: String = String::from(
        "# Golden replies for backlog-server, captured on an empty data\n\
         # directory. Format: <request><TAB><escaped reply>. See\n\
         # tests/golden/README.md. Regenerate with:\n\
         #   cargo test --test golden_compat --features test-hooks \\\n\
         #     -- --ignored regenerate_golden\n",
    );
    for request in REQUESTS {
        let reply: Vec<u8> = match request.strip_prefix("HTTP ") {
            Some(path) => http_get(r.metrics_addr, path).await,
            None => send_command(&mut s, request).await,
        };
        body.push_str(request);
        body.push('\t');
        body.push_str(&escape(&normalize(reply, d.path())));
        body.push('\n');
    }
    drop(s);
    r.shutdown().await.unwrap();
    std::fs::write(golden.join("replies.txt"), body).unwrap();
}
