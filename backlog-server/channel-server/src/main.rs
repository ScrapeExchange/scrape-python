use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use channel_server::config::ServeConfig;
use channel_server::memstats;

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc's built-in options: purge freed pages on background
/// threads, so RSS follows what the process holds. `_RJEM_MALLOC_CONF`
/// overrides it at run time.
#[allow(non_upper_case_globals)]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static malloc_conf: Option<&'static u8> =
    Some(&b"background_thread:true\0"[0]);

#[derive(Parser)]
#[command(name = "channel-server", version, about = "Channel state server")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve the RESP protocol and /metrics.
    Serve(ServeConfig),
}

fn main() -> ExitCode {
    let cli: Cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve(cfg) => {
            init_logging(&cfg.log_level);
            if memstats::jemalloc_config_ok() {
                memstats::enable_allocator_stats();
            } else {
                tracing::error!(
                    "jemalloc runs without background purging or stats; \
                     allocator gauges are off"
                );
            }
            match run(cfg) {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    tracing::error!(error = format!("{err:#}"), "fatal");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

fn init_logging(level: &str) {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(EnvFilter::new(level))
        .with_current_span(false)
        .init();
}

/// Build the runtime and run [`channel_server::server::run`] on it.
fn run(cfg: ServeConfig) -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(channel_server::server::run(cfg))
}

#[cfg(test)]
mod tests {
    #[test]
    fn jemalloc_is_configured() {
        // This test binary runs on jemalloc with the binary's
        // `malloc_conf`; a build without background threads or stats
        // fails here.
        assert!(channel_server::memstats::jemalloc_config_ok());
    }
}
