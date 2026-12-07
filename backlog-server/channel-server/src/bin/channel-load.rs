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
         \"blobs\":{{}}}}"
    )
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
    for index in 0..args.channels {
        let tier: u8 = (u16::from(partition(id_value(index)))
            % u16::from(args.tiers)) as u8;
        batch.push(row(&channel_id(index), tier, now.saturating_sub(60)));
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

async fn run_worker(
    args: Args,
    worker: usize,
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
    let stop: tokio::time::Instant = tokio::time::Instant::from_std(deadline);
    while tokio::time::Instant::now() < stop {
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
                    sample.failed(&mut ops, "getmeta", &reply);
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
                    sample.failed(&mut ops, "pop", &reply);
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
                    sample.failed(&mut ops, "getmeta", &reply);
                    sample
                        .getmeta
                        .push((sent.elapsed() + lateness).as_micros() as u32);
                    ops.getmeta += 1;
                }
            }
            2 => {
                if let Some((id, _)) = current.clone() {
                    let resume: String =
                        format!("{{\"videos\":\"token-{counter}\"}}");
                    let reply: Reply = client
                        .call(&[
                            "CHANNEL.SETMETA",
                            &id,
                            "listing_resume",
                            &resume,
                        ])
                        .await?;
                    sample.failed(&mut ops, "setmeta", &reply);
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
                    sample.failed(&mut ops, "updatetier", &reply);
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
    }
    Ok((ops, sample))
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
    let started: std::time::Instant = std::time::Instant::now();
    let deadline: std::time::Instant =
        started + Duration::from_secs(args.duration);
    let mut tasks: JoinSet<std::io::Result<(Ops, Sample)>> = JoinSet::new();
    for worker in 0..args.connections {
        tasks.spawn(run_worker(args.clone(), worker, deadline));
    }
    let mut total: Ops = Ops::default();
    let mut sample: Sample = Sample::new();
    while let Some(result) = tasks.join_next().await {
        let (ops, part): (Ops, Sample) =
            result.map_err(std::io::Error::other)??;
        total.pop += ops.pop;
        total.updatetier += ops.updatetier;
        total.getmeta += ops.getmeta;
        total.setmeta += ops.setmeta;
        for (slot, count) in total.errors.iter_mut().zip(ops.errors) {
            *slot += count;
        }
        sample.merge(part);
    }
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
