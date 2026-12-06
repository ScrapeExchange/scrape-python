use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "channel-server", version, about = "Channel state server")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Serve the RESP protocol and /metrics.
    Serve,
}

fn main() -> ExitCode {
    let cli: Cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve => {
            eprintln!("channel-server serve is not implemented yet");
            ExitCode::FAILURE
        }
    }
}
