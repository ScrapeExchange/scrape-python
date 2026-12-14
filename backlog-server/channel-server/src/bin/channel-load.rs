//! Load generator and soak test for `channel-server`.
//!
//! Imports `--channels` synthetic channels in one `IMPORT`, then drives
//! `POP`, `UPDATETIER`, `GETMETA` and `SETMETA listing_resume` at
//! `--rate` operations per second for `--duration` seconds and reports
//! p50/p99 latency per command, delta/WAL fill and partition skew.
//!
//! Completed channels are re-scheduled with interval 0, so they are due
//! again at once and the pop stream never runs dry. No other crate is
//! used: the generator speaks RESP itself.
//!
//! For memory acceptance runs it also:
//!
//! - imports `--parked-percent` of the rows as `low_subs`, so a walk of
//!   the terminal states has work, and gives every row a few short blob
//!   fields;
//! - sends a large `listing_resume` (`--big-resume-*`) on a share of the
//!   SETMETA writes, so large payloads sit in the delta;
//! - with `--rss-seed-walk`, runs one more connection that pages through
//!   the store exactly as `reconcile --repair rss-seed` does, paced at
//!   `--scan-pages-per-sec`;
//! - runs a warm-up phase before the measured drive phase, then waits
//!   for the server to go quiet (`--metrics-url`) and drains;
//! - samples the server's `RssAnon` every second (`--server-pid`) and
//!   prints a final block of `key=value` lines.

use std::collections::HashMap;
use std::time::Duration;

use clap::Parser;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::JoinSet;

/// Base64url alphabet, as `ChannelId::parse`.
const ALPHABET: &[u8] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
/// `ChannelId::partition` mix; must stay in step with `id.rs`.
const PARTITION_MIX: u128 = 0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835;

#[derive(Parser, Debug, Clone)]
#[command(
    name = "channel-load",
    about = "Load generator and soak test for channel-server"
)]
struct Args {
    /// RESP address of a running channel-server.
    #[arg(long, default_value = "127.0.0.1:6391")]
    target: String,
    /// RESP password, when the server has one.
    #[arg(long)]
    password: Option<String>,
    /// Synthetic channels to import.
    #[arg(long, default_value_t = 1_000_000)]
    channels: usize,
    /// Operations per second across all connections.
    #[arg(long, default_value_t = 5_000)]
    rate: u64,
    /// Seconds to drive load.
    #[arg(long, default_value_t = 600)]
    duration: u64,
    /// Client connections that share the rate. Throughput is capped at
    /// about connections / latency, so a 5,000 ops/s target at 1 ms
    /// needs at least 8, and more when latency is higher.
    #[arg(long, default_value_t = 32)]
    connections: usize,
    /// Channels per POP. Each popped channel must be completed by an
    /// UPDATETIER to end its lease, so keep this at 1 unless the run
    /// deliberately accrues a backlog.
    #[arg(long, default_value_t = 1)]
    pop_batch: usize,
    /// Schedule tiers; must match the server's `--tiers`.
    #[arg(long, default_value_t = 5)]
    tiers: u8,
    /// Rows per IMPORT.BATCH.
    #[arg(long, default_value_t = 2_000)]
    import_batch: usize,
    /// Use the store as it is instead of importing.
    #[arg(long)]
    skip_import: bool,
    /// The p99 the run must stay under, in milliseconds.
    #[arg(long, default_value_t = 5.0)]
    p99_ms: f64,
    /// Percent of imported rows that are parked as `low_subs`.
    #[arg(long, default_value_t = 10.0)]
    parked_percent: f64,
    /// Percent of scheduled rows imported as due now; the rest are
    /// spread over the next `--due-spread-hours`. Production keeps most
    /// channels due hours or days ahead, so its near-term schedule (and
    /// with it each checkpoint) is a small part of the store.
    #[arg(long, default_value_t = 100.0)]
    due_now_percent: f64,
    /// Hours ahead over which the rows not due now are spread.
    #[arg(long, default_value_t = 168)]
    due_spread_hours: u64,
    /// Percent of SETMETA writes that carry a large listing_resume.
    #[arg(long, default_value_t = 3.0)]
    big_resume_percent: f64,
    /// Smallest large listing_resume, in bytes.
    #[arg(long, default_value_t = 102_400)]
    big_resume_min: usize,
    /// Largest large listing_resume, in bytes (the server caps a blob
    /// at 1 MiB).
    #[arg(long, default_value_t = 1_040_000)]
    big_resume_max: usize,
    /// Walk the store as `reconcile --repair rss-seed` does.
    #[arg(long)]
    rss_seed_walk: bool,
    /// Records per ITERSTATE page.
    #[arg(long, default_value_t = 1_000)]
    scan_page: usize,
    /// ITERSTATE pages per second for the walker.
    #[arg(long, default_value_t = 5.0)]
    scan_pages_per_sec: f64,
    /// Seconds of load before the measured drive phase (no walker).
    #[arg(long, default_value_t = 300)]
    warmup_seconds: u64,
    /// Seconds without load after the server went quiet, before the
    /// final memory reading.
    #[arg(long, default_value_t = 900)]
    drain_seconds: u64,
    /// PID of the server, to sample its RssAnon every second.
    #[arg(long)]
    server_pid: Option<u32>,
    /// The server's /metrics URL (`http://127.0.0.1:9397/metrics`), to
    /// wait for quiet after the load and to read the delta and
    /// allocator gauges.
    #[arg(long)]
    metrics_url: Option<String>,
}

// ── RESP client ─────────────────────────────────────────────────────

#[derive(Debug)]
enum Reply {
    Simple(String),
    Int(i64),
    Bulk(String),
    Array(Vec<Reply>),
    Null,
    Error(String),
}

impl Reply {
    fn int(&self) -> i64 {
        match self {
            Reply::Int(value) => *value,
            _ => 0,
        }
    }

    fn items(&self) -> &[Reply] {
        match self {
            Reply::Array(items) => items,
            _ => &[],
        }
    }

    fn text(&self) -> String {
        match self {
            Reply::Bulk(text) | Reply::Simple(text) => text.clone(),
            Reply::Int(value) => value.to_string(),
            _ => String::new(),
        }
    }

    fn error(&self) -> Option<&str> {
        match self {
            Reply::Error(message) => Some(message),
            _ => None,
        }
    }
}

struct Client {
    stream: BufReader<TcpStream>,
}

impl Client {
    async fn connect(
        target: &str,
        password: Option<&str>,
    ) -> std::io::Result<Self> {
        let socket: TcpStream = TcpStream::connect(target).await?;
        socket.set_nodelay(true)?;
        let mut client = Client {
            stream: BufReader::new(socket),
        };
        if let Some(password) = password {
            let reply: Reply = client.call(&["AUTH", password]).await?;
            if let Some(error) = reply.error() {
                return Err(std::io::Error::other(format!(
                    "AUTH failed: {error}"
                )));
            }
        }
        Ok(client)
    }

    async fn call(&mut self, args: &[&str]) -> std::io::Result<Reply> {
        let mut request: Vec<u8> = Vec::with_capacity(64);
        request.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            request.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            request.extend_from_slice(arg.as_bytes());
            request.extend_from_slice(b"\r\n");
        }
        self.stream.get_mut().write_all(&request).await?;
        read_reply(&mut self.stream).await
    }
}

async fn read_line(
    stream: &mut BufReader<TcpStream>,
) -> std::io::Result<String> {
    let mut line: Vec<u8> = Vec::with_capacity(32);
    let mut byte: [u8; 1] = [0];
    loop {
        let read: usize = stream.read(&mut byte).await?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "server closed the connection",
            ));
        }
        if byte[0] == b'\r' {
            stream.read_exact(&mut [0u8; 1]).await?;
            break;
        }
        line.push(byte[0]);
    }
    Ok(String::from_utf8_lossy(&line).into_owned())
}

async fn read_bulk(
    stream: &mut BufReader<TcpStream>,
    len: usize,
) -> std::io::Result<String> {
    let mut body: Vec<u8> = vec![0; len + 2];
    stream.read_exact(&mut body).await?;
    body.truncate(len);
    Ok(String::from_utf8_lossy(&body).into_owned())
}

async fn read_reply(
    stream: &mut BufReader<TcpStream>,
) -> std::io::Result<Reply> {
    let line: String = read_line(stream).await?;
    let (kind, body): (&str, &str) = line.split_at(1);
    Ok(match kind {
        "+" => Reply::Simple(body.to_string()),
        "-" => Reply::Error(body.to_string()),
        ":" => Reply::Int(body.parse().unwrap_or(0)),
        "$" => {
            let len: i64 = body.parse().unwrap_or(-1);
            if len < 0 {
                Reply::Null
            } else {
                Reply::Bulk(read_bulk(stream, len as usize).await?)
            }
        }
        "*" | "~" | ">" => {
            let count: i64 = body.parse().unwrap_or(0);
            let mut items: Vec<Reply> =
                Vec::with_capacity(count.max(0) as usize);
            for _ in 0..count.max(0) {
                items.push(Box::pin(read_reply(stream)).await?);
            }
            Reply::Array(items)
        }
        "%" => {
            // A map is read as key/value pairs in flat order.
            let count: i64 = body.parse().unwrap_or(0);
            let mut items: Vec<Reply> =
                Vec::with_capacity(count.max(0) as usize * 2);
            for _ in 0..count.max(0) * 2 {
                items.push(Box::pin(read_reply(stream)).await?);
            }
            Reply::Array(items)
        }
        _ => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unknown RESP reply {line:?}"),
            ));
        }
    })
}

// ── Synthetic channels ──────────────────────────────────────────────

/// The channel ID for index *i*: deterministic, valid, and spread over
/// the whole 128-bit range.
fn channel_id(index: usize) -> String {
    let value: u128 = (index as u128)
        .wrapping_mul(PARTITION_MIX)
        .wrapping_add(0x9E37_79B9_7F4A_7C15);
    encode_id(value)
}

/// `ChannelId::Display`: `UC` plus 22 base64url characters, the last
/// one carrying only the low two bits.
fn encode_id(value: u128) -> String {
    let mut out: String = String::with_capacity(24);
    out.push_str("UC");
    let mut rest: u128 = value >> 2;
    let mut payload: [u8; 21] = [0; 21];
    for slot in payload.iter_mut().rev() {
        *slot = ALPHABET[(rest & 0x3F) as usize];
        rest >>= 6;
    }
    for byte in payload {
        out.push(char::from(byte));
    }
    out.push(char::from(ALPHABET[((value & 3) as usize) << 4]));
    out
}

fn partition(value: u128) -> u8 {
    (value.wrapping_mul(PARTITION_MIX) >> 120) as u8
}

/// The index behind `channel_id`, for the partition histogram.
fn id_value(index: usize) -> u128 {
    (index as u128)
        .wrapping_mul(PARTITION_MIX)
        .wrapping_add(0x9E37_79B9_7F4A_7C15)
}

// ── Import ──────────────────────────────────────────────────────────

fn row(channel: &str, tier: u8, due: u64) -> String {
    format!(
        "{{\"id\":\"{channel}\",\"state\":\"scheduled\",\"tier\":{tier},\
         \"due\":{due},\"fields\":{{\"subscriber_count\":\"1000\"}},\
         \"blobs\":{}}}",
        short_blobs(channel)
    )
}

/// A parked (`low_subs`) row: no tier queue, no due time.
fn parked_row(channel: &str) -> String {
    format!(
        "{{\"id\":\"{channel}\",\"state\":\"low_subs\",\"tier\":0,\
         \"due\":null,\"fields\":{{\"subscriber_count\":\"10\"}},\
         \"blobs\":{}}}",
        short_blobs(channel)
    )
}

/// Two to four short blob fields of 20-200 bytes, derived from the ID
/// so the same index always gets the same blobs.
fn short_blobs(channel: &str) -> String {
    let mut rng: XorShift = XorShift::new(channel.bytes().map(u64::from).sum());
    let fields: [&str; 4] = ["channel_title", "name", "handle", "source"];
    let count: usize = 2 + rng.below(3) as usize;
    let parts: Vec<String> = fields[..count]
        .iter()
        .map(|field| {
            let len: usize = 20 + rng.below(181) as usize;
            format!("\"{field}\":\"{}\"", "x".repeat(len))
        })
        .collect();
    format!("{{{}}}", parts.join(","))
}

/// A small deterministic generator; the load tool takes no RNG crate.
struct XorShift(u64);

impl XorShift {
    fn new(seed: u64) -> XorShift {
        XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// Uniform in `0..n` (n > 0).
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// True with probability *percent* / 100.
    fn chance(&mut self, percent: f64) -> bool {
        (self.below(1_000_000) as f64) < percent * 10_000.0
    }
}

async fn import(client: &mut Client, args: &Args) -> std::io::Result<()> {
    let started: std::time::Instant = std::time::Instant::now();
    let reply: Reply = client.call(&["CHANNEL.IMPORT.BEGIN"]).await?;
    if let Some(error) = reply.error() {
        return Err(std::io::Error::other(error.to_string()));
    }
    let now: u64 = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut batch: Vec<String> = Vec::with_capacity(args.import_batch);
    let mut rng: XorShift = XorShift::new(17);
    for index in 0..args.channels {
        let tier: u8 = (u16::from(partition(id_value(index)))
            % u16::from(args.tiers)) as u8;
        if rng.chance(args.parked_percent) {
            batch.push(parked_row(&channel_id(index)));
        } else {
            let due: u64 = if rng.chance(args.due_now_percent) {
                now.saturating_sub(60)
            } else {
                now + 3_600 + rng.below(args.due_spread_hours.max(1) * 3_600)
            };
            batch.push(row(&channel_id(index), tier, due));
        }
        if batch.len() == args.import_batch {
            send_batch(client, &mut batch).await?;
        }
    }
    if !batch.is_empty() {
        send_batch(client, &mut batch).await?;
    }
    let reply: Reply = client.call(&["CHANNEL.IMPORT.END"]).await?;
    if let Some(error) = reply.error() {
        return Err(std::io::Error::other(error.to_string()));
    }
    println!(
        "import: {} channels in {:.1}s",
        args.channels,
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn send_batch(
    client: &mut Client,
    batch: &mut Vec<String>,
) -> std::io::Result<()> {
    let mut call: Vec<&str> = Vec::with_capacity(batch.len() + 1);
    call.push("CHANNEL.IMPORT.BATCH");
    for row in batch.iter() {
        call.push(row);
    }
    let reply: Reply = client.call(&call).await?;
    batch.clear();
    if let Some(error) = reply.error() {
        return Err(std::io::Error::other(error.to_string()));
    }
    Ok(())
}

// ── Workload ────────────────────────────────────────────────────────

#[derive(Default, Clone, Copy)]
struct Ops {
    pop: u64,
    updatetier: u64,
    getmeta: u64,
    setmeta: u64,
    /// Errors per command, in the order pop, getmeta, setmeta,
    /// updatetier.
    errors: [u64; 4],
    /// UPDATETIER and SETMETA sent.
    writes_attempted: u64,
    /// UPDATETIER and SETMETA that did not answer an error.
    writes_ok: u64,
    /// POPs that handed out at least one channel.
    pops_with_items: u64,
    /// POPs that answered `[retry_after > 0, []]`.
    pop_retries: u64,
    /// GETMETAs that did not answer an error.
    getmeta_ok: u64,
    /// `-BUSY` replies to any command.
    busy_replies: u64,
}

/// What one POP reply meant.
#[derive(Debug, PartialEq, Eq)]
enum PopOutcome {
    /// Channels handed out.
    Items(usize),
    /// Nothing due now; retry after that many seconds.
    Retry,
    /// Nothing handed out and no retry hint.
    Empty,
    Busy,
    Error,
}

fn classify_pop(reply: &Reply) -> PopOutcome {
    if let Some(error) = reply.error() {
        return if error.starts_with("BUSY") {
            PopOutcome::Busy
        } else {
            PopOutcome::Error
        };
    }
    let items: usize = reply.items().get(1).map_or(0, |r| r.items().len());
    let retry_after: i64 = reply.items().first().map_or(0, Reply::int);
    if items > 0 {
        PopOutcome::Items(items)
    } else if retry_after > 0 {
        PopOutcome::Retry
    } else {
        PopOutcome::Empty
    }
}

/// What one write reply meant.
#[derive(Debug, PartialEq, Eq)]
enum WriteOutcome {
    Ok,
    Busy,
    Error,
}

fn classify_write(reply: &Reply) -> WriteOutcome {
    match reply.error() {
        None => WriteOutcome::Ok,
        Some(error) if error.starts_with("BUSY") => WriteOutcome::Busy,
        Some(_) => WriteOutcome::Error,
    }
}

impl Ops {
    fn add(&mut self, other: &Ops) {
        self.pop += other.pop;
        self.updatetier += other.updatetier;
        self.getmeta += other.getmeta;
        self.setmeta += other.setmeta;
        for (slot, count) in self.errors.iter_mut().zip(other.errors) {
            *slot += count;
        }
        self.writes_attempted += other.writes_attempted;
        self.writes_ok += other.writes_ok;
        self.pops_with_items += other.pops_with_items;
        self.pop_retries += other.pop_retries;
        self.getmeta_ok += other.getmeta_ok;
        self.busy_replies += other.busy_replies;
    }

    fn write(&mut self, reply: &Reply) {
        self.writes_attempted += 1;
        match classify_write(reply) {
            WriteOutcome::Ok => self.writes_ok += 1,
            WriteOutcome::Busy => self.busy_replies += 1,
            WriteOutcome::Error => {}
        }
    }

    fn popped(&mut self, reply: &Reply) {
        match classify_pop(reply) {
            PopOutcome::Items(_) => self.pops_with_items += 1,
            PopOutcome::Retry => self.pop_retries += 1,
            PopOutcome::Busy => self.busy_replies += 1,
            PopOutcome::Empty | PopOutcome::Error => {}
        }
    }

    fn got(&mut self, reply: &Reply) {
        match classify_write(reply) {
            WriteOutcome::Ok => self.getmeta_ok += 1,
            WriteOutcome::Busy => self.busy_replies += 1,
            WriteOutcome::Error => {}
        }
    }
}

/// The index of *command* in [`Ops::errors`].
fn command_slot(command: &str) -> usize {
    match command {
        "pop" => 0,
        "getmeta" => 1,
        "setmeta" => 2,
        _ => 3,
    }
}

struct Sample {
    pop: Vec<u32>,
    updatetier: Vec<u32>,
    getmeta: Vec<u32>,
    setmeta: Vec<u32>,
    errors: Vec<String>,
}

/// Most error messages kept per worker; the rest are only counted.
const ERRORS_KEPT: usize = 5;

/// Timer overshoot tolerated before it counts as lateness: tokio wakes
/// a sleeping task up to about a millisecond late, and charging that to
/// the server would tighten the latency gate by that much.
const LATENESS_GRACE: Duration = Duration::from_millis(1);

/// How far behind schedule a worker may fall before it drops the
/// backlog and starts again from now. At an unattainable rate, lateness
/// would otherwise grow for the whole run, so p99 would measure how far
/// behind the schedule had drifted rather than how slow an operation is.
const BEHIND_RESYNC: Duration = Duration::from_secs(1);

impl Sample {
    fn new() -> Self {
        Sample {
            pop: Vec::new(),
            updatetier: Vec::new(),
            getmeta: Vec::new(),
            setmeta: Vec::new(),
            errors: Vec::new(),
        }
    }

    fn merge(&mut self, other: Sample) {
        self.pop.extend(other.pop);
        self.updatetier.extend(other.updatetier);
        self.getmeta.extend(other.getmeta);
        self.setmeta.extend(other.setmeta);
        self.errors.extend(other.errors);
    }

    /// An `-ERR` or `-BUSY` reply is a failed operation, not a slow
    /// one: count it and keep the first few messages.
    fn failed(&mut self, ops: &mut Ops, command: &str, reply: &Reply) -> bool {
        let Some(error) = reply.error() else {
            return false;
        };
        ops.errors[command_slot(command)] += 1;
        if self.errors.len() < ERRORS_KEPT {
            self.errors.push(format!("{command}: {error}"));
        }
        true
    }
}

/// Drive the mixed workload until *deadline*. Only operations sent at
/// or after *count_from* are counted and timed, so a warm-up phase
/// loads the server without entering the results.
async fn run_worker(
    args: Args,
    worker: usize,
    count_from: std::time::Instant,
    deadline: std::time::Instant,
) -> std::io::Result<(Ops, Sample)> {
    let mut client: Client =
        Client::connect(&args.target, args.password.as_deref()).await?;
    let per_worker: u64 = (args.rate / args.connections as u64).max(1);
    let step: Duration = Duration::from_nanos(1_000_000_000 / per_worker);
    let mut ops: Ops = Ops::default();
    let mut sample: Sample = Sample::new();
    // The channel this worker holds: popped (leased), read and moved
    // while it still holds the lease, then completed - the scraper's
    // order.
    let mut current: Option<(String, u8)> = None;
    let mut leased: bool = false;
    let mut next: tokio::time::Instant = tokio::time::Instant::now();
    let mut counter: u64 = worker as u64;
    let mut rng: XorShift = XorShift::new(worker as u64 + 1);
    // Results of the warm-up go to throw-away counters.
    let mut warm_ops: Ops = Ops::default();
    let mut warm_sample: Sample = Sample::new();
    let stop: tokio::time::Instant = tokio::time::Instant::from_std(deadline);
    while tokio::time::Instant::now() < stop {
        let (ops, sample): (&mut Ops, &mut Sample) =
            if std::time::Instant::now() >= count_from {
                (&mut ops, &mut sample)
            } else {
                (&mut warm_ops, &mut warm_sample)
            };
        // Latency is the service time plus any real lateness: the time
        // between the instant the operation was due and the instant the
        // send started, beyond the timer's own slop. A worker that falls
        // behind shows it instead of hiding it behind the sleep.
        let scheduled: std::time::Instant = next.into_std();
        tokio::time::sleep_until(next).await;
        next += step;
        let lateness: Duration = scheduled
            .elapsed()
            .saturating_sub(LATENESS_GRACE)
            .min(BEHIND_RESYNC);
        if scheduled.elapsed() > BEHIND_RESYNC {
            // The rate is beyond what the server and this worker can
            // hold: resynchronise so one slow phase does not make every
            // later operation look late.
            next = tokio::time::Instant::now();
        }
        let sent: std::time::Instant = std::time::Instant::now();
        match counter % 4 {
            0 => {
                if leased && current.is_some() {
                    let (id, _) = current.clone().unwrap();
                    let reply: Reply =
                        client.call(&["CHANNEL.GETMETA", &id]).await?;
                    sample.failed(ops, "getmeta", &reply);
                    ops.got(&reply);
                    sample
                        .getmeta
                        .push((sent.elapsed() + lateness).as_micros() as u32);
                    ops.getmeta += 1;
                } else {
                    let tiers: String = (0..args.tiers)
                        .map(|tier| tier.to_string())
                        .collect::<Vec<String>>()
                        .join(",");
                    let reply: Reply = client
                        .call(&[
                            "CHANNEL.POP",
                            &args.pop_batch.to_string(),
                            &tiers,
                        ])
                        .await?;
                    sample.failed(ops, "pop", &reply);
                    ops.popped(&reply);
                    for item in
                        reply.items().get(1).map(|r| r.items()).unwrap_or(&[])
                    {
                        let fields: &[Reply] = item.items();
                        if let (Some(id), Some(tier)) =
                            (fields.first(), fields.get(1))
                        {
                            current = Some((id.text(), tier.int() as u8));
                            leased = true;
                        }
                    }
                    sample
                        .pop
                        .push((sent.elapsed() + lateness).as_micros() as u32);
                    ops.pop += 1;
                }
            }
            1 => {
                if let Some((id, _)) = current.clone() {
                    let reply: Reply =
                        client.call(&["CHANNEL.GETMETA", &id]).await?;
                    sample.failed(ops, "getmeta", &reply);
                    ops.got(&reply);
                    sample
                        .getmeta
                        .push((sent.elapsed() + lateness).as_micros() as u32);
                    ops.getmeta += 1;
                }
            }
            2 => {
                if let Some((id, _)) = current.clone() {
                    let resume: String = if rng.chance(args.big_resume_percent)
                    {
                        let span: u64 = (args
                            .big_resume_max
                            .saturating_sub(args.big_resume_min)
                            + 1) as u64;
                        let len: usize =
                            args.big_resume_min + rng.below(span) as usize;
                        big_resume(len)
                    } else {
                        format!("{{\"videos\":\"token-{counter}\"}}")
                    };
                    let reply: Reply = client
                        .call(&[
                            "CHANNEL.SETMETA",
                            &id,
                            "listing_resume",
                            &resume,
                        ])
                        .await?;
                    sample.failed(ops, "setmeta", &reply);
                    ops.write(&reply);
                    sample
                        .setmeta
                        .push((sent.elapsed() + lateness).as_micros() as u32);
                    ops.setmeta += 1;
                }
            }
            _ => {
                if let Some((id, tier)) = current.clone() {
                    let reply: Reply = client
                        .call(&[
                            "CHANNEL.UPDATETIER",
                            &id,
                            "-",
                            "-",
                            "-",
                            &tier.to_string(),
                            "0",
                            "-1",
                            "0",
                            "-1",
                            "0",
                            "1",
                            "0",
                            "0",
                        ])
                        .await?;
                    sample.failed(ops, "updatetier", &reply);
                    ops.write(&reply);
                    sample
                        .updatetier
                        .push((sent.elapsed() + lateness).as_micros() as u32);
                    // Done: the worker no longer holds this channel, so
                    // an empty pop must not leave it acting on a
                    // completed one.
                    current = None;
                    leased = false;
                    ops.updatetier += 1;
                }
            }
        }
        counter += 1;
    }
    // End the lease of anything still in hand, so the store is usable
    // for the next run instead of waiting out the lease timeout.
    if leased && let Some((id, tier)) = current {
        let reply: Reply = client
            .call(&[
                "CHANNEL.UPDATETIER",
                &id,
                "-",
                "-",
                "-",
                &tier.to_string(),
                "0",
                "-1",
                "0",
                "-1",
                "0",
                "1",
                "0",
                "0",
            ])
            .await?;
        sample.failed(&mut ops, "updatetier", &reply);
        ops.write(&reply);
    }
    Ok((ops, sample))
}

/// A `listing_resume` value of exactly *len* bytes (len >= 16).
fn big_resume(len: usize) -> String {
    let wrapper: usize = "{\"videos\":\"\"}".len();
    format!("{{\"videos\":\"{}\"}}", "v".repeat(len.max(wrapper) - wrapper))
}

fn percentile(values: &mut [u32], percent: f64) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    values.sort_unstable();
    let index: usize = ((values.len() as f64 - 1.0) * percent).round() as usize;
    f64::from(values[index]) / 1000.0
}

fn number(fields: &HashMap<String, String>, key: &str) -> Option<u64> {
    fields.get(key).and_then(|value| value.parse().ok())
}

// ── Reconcile-shaped walker ─────────────────────────────────────────

/// The ITERSTATE request `iter_scheduled` sends for one tier's page.
fn scheduled_page_args(cursor: &str, page: usize, tier: u8) -> Vec<String> {
    [
        "CHANNEL.ITERSTATE",
        "scheduled",
        cursor,
        &page.to_string(),
        "TIER",
        &tier.to_string(),
        "FIELDS",
        "next_due",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect()
}

/// The ITERSTATE request `iter_parked` sends for one state's page.
fn state_page_args(state: &str, cursor: &str, page: usize) -> Vec<String> {
    ["CHANNEL.ITERSTATE", state, cursor, &page.to_string()]
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// The terminal states `reconcile --repair rss-seed` walks after the
/// scheduled tiers: every state but `pending_resolution` and
/// `scheduled`, as `ChannelState.terminal_states()` in Python.
fn terminal_states() -> Vec<&'static str> {
    use channel_server::record::State;
    State::STATES
        .iter()
        .filter(|s| !matches!(s, State::PendingResolution | State::Scheduled))
        .map(|s| s.name())
        .collect()
}

/// Pages a walker paced at *rate* per second should have sent after
/// *elapsed* seconds.
fn pages_due(rate: f64, elapsed: f64) -> u64 {
    (rate * elapsed).floor().max(0.0) as u64
}

#[derive(Default)]
struct WalkStats {
    pages_ok: u64,
    errors: u64,
    latencies: Vec<u32>,
    first_error: Option<String>,
}

/// One walk position: a scheduled tier or a terminal state, and the
/// cursor within it.
enum WalkStep {
    Tier(u8),
    State(usize),
}

/// Page through the store from *start* to *deadline* at the configured
/// rate, restarting the walk when it ends.
async fn run_walker(
    args: Args,
    start: std::time::Instant,
    deadline: std::time::Instant,
) -> std::io::Result<WalkStats> {
    let mut client: Client =
        Client::connect(&args.target, args.password.as_deref()).await?;
    let states: Vec<&'static str> = terminal_states();
    let mut stats: WalkStats = WalkStats::default();
    let mut step: WalkStep = WalkStep::Tier(0);
    let mut cursor: String = "0".to_string();
    let mut sent: u64 = 0;
    while std::time::Instant::now() < deadline {
        let due: u64 = pages_due(
            args.scan_pages_per_sec,
            start.elapsed().as_secs_f64(),
        );
        if sent >= due {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        }
        sent += 1;
        let request: Vec<String> = match step {
            WalkStep::Tier(tier) => {
                scheduled_page_args(&cursor, args.scan_page, tier)
            }
            WalkStep::State(index) => {
                state_page_args(states[index], &cursor, args.scan_page)
            }
        };
        let call: Vec<&str> = request.iter().map(String::as_str).collect();
        let started: std::time::Instant = std::time::Instant::now();
        let reply: Reply = client.call(&call).await?;
        let micros: u128 = started.elapsed().as_micros();
        stats.latencies.push(micros.min(u128::from(u32::MAX)) as u32);
        let parts: &[Reply] = reply.items();
        if reply.error().is_some() || parts.len() < 2 {
            stats.errors += 1;
            if stats.first_error.is_none() {
                stats.first_error = Some(format!("{reply:?}"));
            }
            continue;
        }
        stats.pages_ok += 1;
        let next: String = parts[0].text();
        if next.is_empty() || next == "0" || next == cursor {
            // This tier or state is done: move on, then start over.
            cursor = "0".to_string();
            step = match step {
                WalkStep::Tier(tier) if tier + 1 < args.tiers => {
                    WalkStep::Tier(tier + 1)
                }
                WalkStep::Tier(_) => WalkStep::State(0),
                WalkStep::State(index) if index + 1 < states.len() => {
                    WalkStep::State(index + 1)
                }
                WalkStep::State(_) => WalkStep::Tier(0),
            };
        } else {
            cursor = next;
        }
    }
    Ok(stats)
}

// ── Memory sampling and server metrics ──────────────────────────────

/// `RssAnon` of *pid* every second: `(seconds since start, bytes)`.
type RssLog = std::sync::Arc<std::sync::Mutex<Vec<(f64, u64)>>>;

fn spawn_rss_sampler(pid: u32, start: std::time::Instant) -> RssLog {
    let log: RssLog = RssLog::default();
    let writer: RssLog = std::sync::Arc::clone(&log);
    tokio::spawn(async move {
        let mut tick: tokio::time::Interval =
            tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            let anon: Option<u64> =
                channel_server::memstats::proc_memory(Some(pid)).anon;
            if let (Some(anon), Ok(mut log)) = (anon, writer.lock()) {
                log.push((start.elapsed().as_secs_f64(), anon));
            }
        }
    });
    log
}

/// The latest sample at or before *at* seconds, and the peak between
/// *from* and *to* seconds.
fn rss_at(log: &RssLog, at: f64) -> u64 {
    let log = log.lock().expect("rss log");
    log.iter()
        .take_while(|(t, _)| *t <= at)
        .last()
        .map_or(0, |(_, anon)| *anon)
}

fn rss_peak(log: &RssLog, from: f64, to: f64) -> u64 {
    let log = log.lock().expect("rss log");
    log.iter()
        .filter(|(t, _)| *t >= from && *t <= to)
        .map(|(_, anon)| *anon)
        .max()
        .unwrap_or(0)
}

/// Unlabelled metric values from a `/metrics` URL
/// (`http://host:port/path`).
async fn scrape_metrics(url: &str) -> std::io::Result<HashMap<String, f64>> {
    let rest: &str = url.strip_prefix("http://").unwrap_or(url);
    let (host, path) = match rest.find('/') {
        Some(slash) => (&rest[..slash], &rest[slash..]),
        None => (rest, "/metrics"),
    };
    let mut stream: TcpStream = TcpStream::connect(host).await?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.0\r\nHost: {host}\r\n\r\n").as_bytes(),
        )
        .await?;
    let mut body: String = String::new();
    stream.read_to_string(&mut body).await?;
    Ok(parse_metrics(&body))
}

fn parse_metrics(body: &str) -> HashMap<String, f64> {
    let mut values: HashMap<String, f64> = HashMap::new();
    for line in body.lines() {
        if line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        if let (Some(name), Some(value)) = (parts.next(), parts.next())
            && let Ok(value) = value.parse::<f64>()
        {
            // Histogram sums and counts come with an empty label set.
            let name: &str = name.strip_suffix("{}").unwrap_or(name);
            if !name.contains('{') {
                values.insert(name.to_string(), value);
            }
        }
    }
    values
}

/// Wait until any checkpoint held or running at the end of the load has
/// finished and a later one ran (the checkpoint count rose by two), and
/// the delta stopped growing (no reading 30 s apart above the one
/// before; merges may still be shrinking it, which the drain covers).
/// Gives up
/// after an hour. Returns the seconds waited and whether it went quiet.
async fn quiesce(url: &str) -> (f64, bool) {
    let started: std::time::Instant = std::time::Instant::now();
    let read = |m: &HashMap<String, f64>, key: &str| -> f64 {
        m.get(key).copied().unwrap_or(-1.0)
    };
    let first: HashMap<String, f64> =
        scrape_metrics(url).await.unwrap_or_default();
    let checkpoints: f64 = read(&first, "channel_checkpoint_run_seconds_count");
    let mut last_delta: f64 = read(&first, "channel_delta_bytes");
    while started.elapsed() < Duration::from_secs(3_600) {
        tokio::time::sleep(Duration::from_secs(30)).await;
        let now: HashMap<String, f64> =
            scrape_metrics(url).await.unwrap_or_default();
        let delta: f64 = read(&now, "channel_delta_bytes");
        let done: f64 = read(&now, "channel_checkpoint_run_seconds_count");
        if done >= checkpoints + 2.0 && delta >= 0.0 && delta <= last_delta {
            return (started.elapsed().as_secs_f64(), true);
        }
        last_delta = delta;
    }
    (started.elapsed().as_secs_f64(), false)
}

// ── Report ──────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args: Args = Args::parse();
    if args.connections == 0 || args.rate == 0 || args.duration == 0 {
        eprintln!("--connections, --rate and --duration must be positive");
        std::process::exit(2);
    }
    let mut probe: Client =
        Client::connect(&args.target, args.password.as_deref()).await?;
    if !args.skip_import {
        import(&mut probe, &args).await?;
    }
    let before: HashMap<String, String> = info(&mut probe).await?;
    let t0: std::time::Instant = std::time::Instant::now();
    let rss: Option<RssLog> =
        args.server_pid.map(|pid| spawn_rss_sampler(pid, t0));
    let warm: Duration = Duration::from_secs(args.warmup_seconds);
    let started: std::time::Instant = t0 + warm;
    let deadline: std::time::Instant =
        started + Duration::from_secs(args.duration);
    let mut tasks: JoinSet<std::io::Result<(Ops, Sample)>> = JoinSet::new();
    for worker in 0..args.connections {
        tasks.spawn(run_worker(args.clone(), worker, started, deadline));
    }
    let walker: Option<tokio::task::JoinHandle<std::io::Result<WalkStats>>> =
        args.rss_seed_walk.then(|| {
            let args: Args = args.clone();
            tokio::spawn(async move {
                tokio::time::sleep_until(started.into()).await;
                run_walker(args, started, deadline).await
            })
        });
    if warm > Duration::ZERO {
        println!("warm-up: {}s", args.warmup_seconds);
    }
    let mut metrics_pre: HashMap<String, f64> = HashMap::new();
    let mut delta_peak: f64 = 0.0;
    if let Some(url) = &args.metrics_url {
        tokio::time::sleep_until(started.into()).await;
        metrics_pre = scrape_metrics(url).await.unwrap_or_default();
        while std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_secs(5)).await;
            if let Ok(m) = scrape_metrics(url).await {
                delta_peak = delta_peak.max(
                    m.get("channel_delta_bytes").copied().unwrap_or(0.0),
                );
            }
        }
    }
    let mut total: Ops = Ops::default();
    let mut sample: Sample = Sample::new();
    while let Some(result) = tasks.join_next().await {
        let (ops, part): (Ops, Sample) =
            result.map_err(std::io::Error::other)??;
        total.add(&ops);
        sample.merge(part);
    }
    let mut walk: WalkStats = match walker {
        Some(handle) => handle.await.map_err(std::io::Error::other)??,
        None => WalkStats::default(),
    };
    let elapsed: f64 = started.elapsed().as_secs_f64();
    let after: HashMap<String, String> = info(&mut probe).await?;
    let ops_total: u64 =
        total.pop + total.updatetier + total.getmeta + total.setmeta;
    println!(
        "run: {ops_total} ops in {elapsed:.1}s ({:.0} ops/s)",
        ops_total as f64 / elapsed.max(0.001)
    );
    let mut all: Vec<u32> = sample
        .pop
        .iter()
        .chain(&sample.updatetier)
        .chain(&sample.getmeta)
        .chain(&sample.setmeta)
        .copied()
        .collect();
    let p99_all: f64 = percentile(&mut all, 0.99);
    for (name, count, errors, values) in [
        ("pop", total.pop, total.errors[0], &mut sample.pop),
        (
            "getmeta",
            total.getmeta,
            total.errors[1],
            &mut sample.getmeta,
        ),
        (
            "setmeta",
            total.setmeta,
            total.errors[2],
            &mut sample.setmeta,
        ),
        (
            "updatetier",
            total.updatetier,
            total.errors[3],
            &mut sample.updatetier,
        ),
    ] {
        println!(
            "{name:<10} n={:<8} err={:<6} p50={:>6.2}ms p99={:>6.2}ms",
            count,
            errors,
            percentile(values, 0.50),
            percentile(values, 0.99)
        );
    }
    println!(
        "delta: {} of {} (before {}), WAL: {} of {}",
        after.get("delta_bytes").cloned().unwrap_or_default(),
        after.get("delta_cap").cloned().unwrap_or_default(),
        before.get("delta_bytes").cloned().unwrap_or_default(),
        after.get("wal_bytes").cloned().unwrap_or_default(),
        after.get("wal_cap").cloned().unwrap_or_default(),
    );
    let drive_end: f64 = (args.warmup_seconds + args.duration) as f64;
    let (quiesce_seconds, quiesced): (f64, bool) = match &args.metrics_url {
        Some(url) => quiesce(url).await,
        None => (0.0, true),
    };
    if args.drain_seconds > 0 && (rss.is_some() || args.metrics_url.is_some())
    {
        println!("drain: {}s", args.drain_seconds);
        tokio::time::sleep(Duration::from_secs(args.drain_seconds)).await;
    }
    let metrics_drained: HashMap<String, f64> = match &args.metrics_url {
        Some(url) => scrape_metrics(url).await.unwrap_or_default(),
        None => HashMap::new(),
    };
    let gauge = |m: &HashMap<String, f64>, key: &str| -> u64 {
        m.get(key).copied().unwrap_or(0.0).max(0.0) as u64
    };
    let warm_end: f64 = args.warmup_seconds as f64;
    let (anon_pre, anon_peak, anon_end, anon_drained): (u64, u64, u64, u64) =
        match &rss {
            Some(log) => (
                rss_at(log, warm_end),
                rss_peak(log, warm_end, drive_end),
                rss_at(log, drive_end),
                rss_at(log, t0.elapsed().as_secs_f64()),
            ),
            None => (0, 0, 0, 0),
        };
    let drive_seconds: f64 = args.duration as f64;
    let scan_pages_target: u64 = if args.rss_seed_walk {
        pages_due(args.scan_pages_per_sec, drive_seconds)
    } else {
        0
    };
    let report: Vec<(&str, String)> = vec![
        ("anon_pre", anon_pre.to_string()),
        ("anon_peak", anon_peak.to_string()),
        ("anon_end", anon_end.to_string()),
        ("anon_drained", anon_drained.to_string()),
        ("growth", anon_peak.saturating_sub(anon_pre).to_string()),
        ("residual", anon_drained.saturating_sub(anon_pre).to_string()),
        (
            "delta_pre",
            gauge(&metrics_pre, "channel_delta_bytes").to_string(),
        ),
        ("delta_peak", (delta_peak.max(0.0) as u64).to_string()),
        (
            "delta_drained",
            gauge(&metrics_drained, "channel_delta_bytes").to_string(),
        ),
        (
            "alloc_allocated",
            gauge(&metrics_drained, "channel_allocator_allocated_bytes")
                .to_string(),
        ),
        (
            "alloc_active",
            gauge(&metrics_drained, "channel_allocator_active_bytes")
                .to_string(),
        ),
        (
            "alloc_resident",
            gauge(&metrics_drained, "channel_allocator_resident_bytes")
                .to_string(),
        ),
        ("quiesce_seconds", format!("{quiesce_seconds:.0}")),
        ("quiesced", quiesced.to_string()),
        ("scan_pages_ok", walk.pages_ok.to_string()),
        ("scan_pages_target", scan_pages_target.to_string()),
        ("scan_errors", walk.errors.to_string()),
        ("writes_attempted", total.writes_attempted.to_string()),
        ("writes_ok", total.writes_ok.to_string()),
        ("pops_with_items", total.pops_with_items.to_string()),
        ("pop_retries", total.pop_retries.to_string()),
        ("getmeta_ok", total.getmeta_ok.to_string()),
        ("busy_replies", total.busy_replies.to_string()),
        ("errors", total.errors.iter().sum::<u64>().to_string()),
        (
            "writes_ok_per_s",
            format!("{:.1}", total.writes_ok as f64 / drive_seconds.max(1.0)),
        ),
        ("p99_all_ms", format!("{p99_all:.3}")),
        (
            "p99_scan_ms",
            format!("{:.3}", percentile(&mut walk.latencies, 0.99)),
        ),
    ];
    for (key, value) in &report {
        println!("{key}={value}");
    }
    if let Some(message) = &walk.first_error {
        println!("first scan error: {message}");
    }
    let delta_ok: bool =
        match (number(&after, "delta_bytes"), number(&after, "delta_cap")) {
            (Some(bytes), Some(cap)) => bytes < cap,
            _ => false,
        };
    let wal_ok: bool =
        match (number(&after, "wal_bytes"), number(&after, "wal_cap")) {
            (Some(bytes), Some(cap)) => bytes < cap,
            _ => false,
        };
    let p99_ok: bool = ops_total > 0 && p99_all < args.p99_ms;
    let errors_total: u64 = total.errors.iter().sum();
    let errors_ok: bool = errors_total == 0;
    let mut checks: Vec<(&str, bool, String)> = vec![
        (
            "errors",
            errors_ok,
            format!(
                "{}{}",
                errors_total,
                if sample.errors.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", sample.errors.join("; "))
                }
            ),
        ),
        (
            "p99",
            p99_ok,
            format!("{p99_all:.2} ms against {:.2} ms", args.p99_ms),
        ),
        (
            "delta under its cap",
            delta_ok,
            format!(
                "{} of {}",
                after.get("delta_bytes").cloned().unwrap_or_default(),
                after.get("delta_cap").cloned().unwrap_or_default()
            ),
        ),
        (
            "WAL under its cap",
            wal_ok,
            format!(
                "{} of {}",
                after.get("wal_bytes").cloned().unwrap_or_default(),
                after.get("wal_cap").cloned().unwrap_or_default()
            ),
        ),
    ];
    let mut failures: usize = 0;
    for (name, ok, detail) in checks.iter_mut() {
        println!(
            "check {name}: {} ({detail})",
            if *ok { "PASS" } else { "FAIL" }
        );
        if !*ok {
            failures += 1;
        }
    }
    println!("RESULT: {}", if failures == 0 { "PASS" } else { "FAIL" });
    if failures > 0 {
        std::process::exit(1);
    }
    Ok(())
}

async fn info(client: &mut Client) -> std::io::Result<HashMap<String, String>> {
    let reply: Reply = client.call(&["CHANNEL.INFO"]).await?;
    let mut fields: HashMap<String, String> = HashMap::new();
    let items: &[Reply] = reply.items();
    for pair in items.chunks(2) {
        if let (Some(key), Some(value)) = (pair.first(), pair.get(1)) {
            fields.insert(key.text(), value.text());
        }
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn walker_pages_match_reconcile() {
        assert_eq!(
            scheduled_page_args("0", 1000, 3),
            [
                "CHANNEL.ITERSTATE",
                "scheduled",
                "0",
                "1000",
                "TIER",
                "3",
                "FIELDS",
                "next_due"
            ]
        );
        assert_eq!(
            state_page_args("low_subs", "abc", 500),
            ["CHANNEL.ITERSTATE", "low_subs", "abc", "500"]
        );
        let states: Vec<&str> = terminal_states();
        assert!(!states.contains(&"scheduled"));
        assert!(!states.contains(&"pending_resolution"));
        assert!(states.contains(&"low_subs"));
    }

    #[test]
    fn pages_due_follows_the_rate() {
        assert_eq!(pages_due(5.0, 0.0), 0);
        assert_eq!(pages_due(5.0, 0.19), 0);
        assert_eq!(pages_due(5.0, 0.2), 1);
        assert_eq!(pages_due(5.0, 1800.0), 9000);
        assert_eq!(pages_due(0.0, 100.0), 0);
    }

    #[test]
    fn pop_and_write_replies_are_classified() {
        let bulk = |s: &str| Reply::Bulk(s.to_string());
        let handed: Reply = Reply::Array(vec![
            Reply::Int(0),
            Reply::Array(vec![bulk("a"), bulk("b")]),
        ]);
        assert!(matches!(classify_pop(&handed), PopOutcome::Items(2)));
        let retry: Reply =
            Reply::Array(vec![Reply::Int(30), Reply::Array(vec![])]);
        assert!(matches!(classify_pop(&retry), PopOutcome::Retry));
        let empty: Reply =
            Reply::Array(vec![Reply::Int(0), Reply::Array(vec![])]);
        assert!(matches!(classify_pop(&empty), PopOutcome::Empty));
        let busy: Reply = Reply::Error("BUSY checkpoint".to_string());
        assert!(matches!(classify_pop(&busy), PopOutcome::Busy));
        let error: Reply = Reply::Error("ERR bad".to_string());
        assert!(matches!(classify_pop(&error), PopOutcome::Error));
        assert!(matches!(classify_write(&bulk("OK")), WriteOutcome::Ok));
        assert!(matches!(classify_write(&busy), WriteOutcome::Busy));
        assert!(matches!(classify_write(&error), WriteOutcome::Error));
    }

    #[test]
    fn metrics_parse_skips_comments_and_labels() {
        let body: &str = "HTTP/1.0 200 OK\r\n\r\n# HELP x\n\
            channel_delta_bytes 1234\n\
            channel_checkpoint_run_seconds_count{} 7\n\
            channel_checkpoint_run_seconds_bucket{le=\"1\"} 3\n";
        let m: HashMap<String, f64> = parse_metrics(body);
        assert_eq!(m.get("channel_delta_bytes"), Some(&1234.0));
        assert_eq!(m.get("channel_checkpoint_run_seconds_count"), Some(&7.0));
        assert!(!m.keys().any(|k| k.contains("bucket")));
    }

    #[test]
    fn generated_ids_are_valid() {
        for index in [0usize, 1, 999_999, usize::MAX / 2] {
            let id: String = channel_id(index);
            assert_eq!(id.len(), 24, "{id}");
            assert!(id.starts_with("UC"), "{id}");
            let last: u8 = id.as_bytes()[23];
            assert!(b"AQgw".contains(&last), "{id}");
            for byte in &id.as_bytes()[2..] {
                assert!(ALPHABET.contains(byte), "{id}");
            }
        }
    }

    #[test]
    fn error_replies_are_counted_per_command() {
        let mut ops: Ops = Ops::default();
        let mut sample: Sample = Sample::new();
        let busy: Reply = Reply::Error("BUSY store full".to_string());
        assert!(sample.failed(&mut ops, "pop", &busy));
        assert!(sample.failed(&mut ops, "pop", &busy));
        assert!(sample.failed(&mut ops, "setmeta", &busy));
        let ok: Reply = Reply::Simple("OK".to_string());
        assert!(!sample.failed(&mut ops, "getmeta", &ok));
        assert_eq!(ops.errors, [2, 0, 1, 0]);
        assert_eq!(sample.errors.len(), 3);
        assert!(sample.errors[0].contains("BUSY store full"));
    }

    #[test]
    fn ids_are_unique_and_partitions_spread() {
        let mut seen: HashSet<String> = HashSet::new();
        let mut histogram: [u32; 256] = [0; 256];
        let count: u32 = 100_000;
        for index in 0..count as usize {
            assert!(seen.insert(channel_id(index)));
            histogram[usize::from(partition(id_value(index)))] += 1;
        }
        let expected: u32 = count / 256;
        let min: u32 = *histogram.iter().min().expect("histogram");
        let max: u32 = *histogram.iter().max().expect("histogram");
        assert!(max < expected * 2, "max {max}");
        assert!(min > expected / 2, "min {min}");
    }
}
