use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use backlog_server::config::{ServeConfig, queue_dir_name};
use backlog_server::import::ImportArgs;
use backlog_server::mark_uploaded::MarkUploadedArgs;
use backlog_server::meta::ALL_STATES;
use backlog_server::queue::{Queue, QueueInfo};

#[derive(Parser)]
#[command(name = "backlog-server", version, about = "Scrape backlog server")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve the RESP protocol and /metrics.
    Serve(ServeConfig),
    /// Build a queue directory offline from export files.
    Import(ImportArgs),
    /// Check a stopped queue directory and print its counts as JSON.
    Verify(VerifyArgs),
    /// Mark exported IDs `uploaded` in a stopped queue directory.
    MarkUploaded(MarkUploadedArgs),
    /// Time how long a stopped queue directory takes to open.
    BenchOpen(BenchOpenArgs),
    /// Panic on purpose. Used by `tests/panic_abort.rs` to check that
    /// `panic = "abort"` in the release profile takes the process down.
    #[cfg(feature = "test-panic")]
    #[command(hide = true)]
    DebugPanic,
}

#[derive(clap::Args)]
struct BenchOpenArgs {
    /// Queue directory, e.g. /data/youtube_video. The server must not
    /// be running on it.
    #[arg(long)]
    dir: std::path::PathBuf,
}

fn bench_open(a: &BenchOpenArgs) -> anyhow::Result<()> {
    if !a.dir.join("CHECKPOINT").exists() {
        anyhow::bail!("no queue at {:?}", a.dir);
    }
    let started: std::time::Instant = std::time::Instant::now();
    let q: Queue = Queue::open(&a.dir, default_params())?;
    let seconds: f64 = started.elapsed().as_secs_f64();
    println!("replayed={} seconds={seconds:.1}", q.replayed());
    Ok(())
}

fn default_params() -> backlog_server::queue::QueueParams {
    backlog_server::queue::QueueParams {
        lease_default: std::time::Duration::from_secs(1800),
        pop_scan_limit: 100_000,
        compaction_interval: std::time::Duration::from_secs(3600),
        compaction_delta_entries: 10_000_000,
        compaction_pacing: Default::default(),
    }
}

#[derive(clap::Args)]
struct VerifyArgs {
    #[arg(long, env = "BACKLOG_DATA_DIR")]
    data_dir: std::path::PathBuf,
    #[arg(long, default_value = "youtube:video")]
    queue: String,
}

fn verify(a: &VerifyArgs) -> anyhow::Result<()> {
    let dir = a.data_dir.join(queue_dir_name(&a.queue));
    if !dir.join("CHECKPOINT").exists() {
        anyhow::bail!("no queue at {dir:?}");
    }
    let q: Queue = Queue::open(&dir, default_params())?;
    q.verify_base()?;
    let i: QueueInfo = q.info();
    let mut out = serde_json::Map::new();
    for s in ALL_STATES {
        out.insert(s.name().into(), i.counts[s as usize].into());
    }
    for (k, v) in [
        ("lane_main", i.lane_main),
        ("lane_priority", i.lane_priority),
        ("base_entries", i.base_entries),
        ("delta_entries", i.delta_entries),
        ("generation", i.generation),
        ("replayed", q.replayed() as u64),
    ] {
        out.insert(k.into(), v.into());
    }
    println!("{}", serde_json::Value::Object(out));
    Ok(())
}

fn exit(r: anyhow::Result<()>) -> ExitCode {
    match r {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = format!("{e:#}"), "fatal");
            ExitCode::FAILURE
        }
    }
}

/// JSON logs; to stdout for `serve` (container logs), to stderr for
/// the CLI commands whose stdout carries their JSON result.
fn init_logging(level: &str, to_stderr: bool) {
    let b = tracing_subscriber::fmt()
        .json()
        .with_env_filter(EnvFilter::new(level))
        .with_current_span(false);
    if to_stderr {
        b.with_writer(std::io::stderr).init();
    } else {
        b.init();
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli: Cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve(cfg) => {
            init_logging(&cfg.log_level, false);
            exit(backlog_server::server::run(cfg).await)
        }
        Cmd::Import(a) => {
            init_logging("info", true);
            exit(backlog_server::import::run(&a).and_then(|r| {
                println!("{}", serde_json::to_string_pretty(&r)?);
                Ok(())
            }))
        }
        Cmd::Verify(a) => {
            init_logging("info", true);
            exit(verify(&a))
        }
        Cmd::BenchOpen(a) => {
            init_logging("info", true);
            exit(bench_open(&a))
        }
        Cmd::MarkUploaded(a) => {
            init_logging("info", true);
            exit(backlog_server::mark_uploaded::run(&a).and_then(|r| {
                println!("{}", serde_json::to_string_pretty(&r)?);
                Ok(())
            }))
        }
        #[cfg(feature = "test-panic")]
        Cmd::DebugPanic => {
            panic!("debug-panic: deliberate panic");
        }
    }
}
