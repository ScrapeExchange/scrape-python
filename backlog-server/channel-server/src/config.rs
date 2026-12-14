//! `serve` settings, from the command line or `CHANNEL_SERVER_*` env
//! vars, in the style of the video server's config.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Result, bail};

use crate::backpressure::{
    Caps, DEFAULT_DELTA_HARD_BYTES, DEFAULT_RESERVE_FRACTION,
    DEFAULT_RETRY_AFTER_SECONDS, DEFAULT_WAL_HARD_BYTES,
};

/// Default RESP listen address (loopback, as the video server; set
/// `CHANNEL_SERVER_LISTEN=0.0.0.0:6391` with a password to serve other
/// hosts or a published container port).
pub const DEFAULT_LISTEN: &str = "127.0.0.1:6391";
/// Default metrics listen address.
pub const DEFAULT_METRICS_LISTEN: &str = "127.0.0.1:9397";
/// Default number of schedule tiers (the Python tier spec has five).
pub const DEFAULT_TIERS: u8 = 5;
/// Default lease timeout in seconds.
pub const DEFAULT_LEASE_TIMEOUT: u64 = 1_800;

/// How long a scan may run before the connection layer gives up
/// on it, unless `--scan-wait-secs` says otherwise.
pub const DEFAULT_SCAN_WAIT_SECS: u64 = 30 * 60;
/// Default merge scheduler period.
pub const DEFAULT_MERGE_INTERVAL: u64 = 60;
/// Default checkpoint period.
pub const DEFAULT_CHECKPOINT_INTERVAL: u64 = 60;
/// Default seconds a snapshot directory may live under `snapshots/`
/// before the reclaim sweep removes it.
pub const DEFAULT_SNAPSHOT_MAX_AGE: u64 = 3_600;
/// Default free-space reserve for other stores' merges and backups.
pub const DEFAULT_DISK_RESERVE_BYTES: u64 = 10 * 1024 * 1024 * 1024;
/// Default limit on the partitions merges may rewrite while a snapshot
/// is pinned (Task 18).
pub const DEFAULT_BACKUP_MERGE_FRACTION: f64 = 0.1;
/// Default most concurrent client connections.
pub const DEFAULT_MAX_CONNECTIONS: usize = 4_096;

/// `serve` settings.
#[derive(clap::Args, Debug, Clone)]
pub struct ServeConfig {
    /// Directory holding the store.
    #[arg(long, env = "CHANNEL_SERVER_DATA_DIR")]
    pub data_dir: PathBuf,
    /// Address for RESP clients.
    #[arg(long, env = "CHANNEL_SERVER_LISTEN", default_value = DEFAULT_LISTEN)]
    pub listen: SocketAddr,
    /// Address for the Prometheus /metrics endpoint.
    #[arg(
        long,
        env = "CHANNEL_SERVER_METRICS_LISTEN",
        default_value = DEFAULT_METRICS_LISTEN
    )]
    pub metrics_listen: SocketAddr,
    /// Password clients AUTH with. Required unless listening on
    /// loopback.
    #[arg(long, env = "CHANNEL_SERVER_PASSWORD", hide_env_values = true)]
    pub password: Option<String>,
    /// Number of schedule tiers.
    #[arg(
        long,
        env = "CHANNEL_SERVER_TIERS",
        default_value_t = DEFAULT_TIERS
    )]
    pub tiers: u8,
    /// Lease timeout in seconds.
    #[arg(
        long,
        env = "CHANNEL_SERVER_LEASE_TIMEOUT",
        default_value_t = DEFAULT_LEASE_TIMEOUT
    )]
    pub lease_timeout: u64,
    /// How long `SCHEDSTATS` and the other scans may run before the
    /// connection layer gives up on them. A schedule scan reads every
    /// entry and looks up every record, so a store of tens of millions
    /// of channels needs more than the 30-minute default.
    #[arg(
        long,
        env = "CHANNEL_SERVER_SCAN_WAIT_SECS",
        default_value_t = DEFAULT_SCAN_WAIT_SECS
    )]
    pub scan_wait_secs: u64,
    /// Delta hard cap in bytes.
    #[arg(
        long,
        env = "CHANNEL_SERVER_DELTA_CAP",
        default_value_t = DEFAULT_DELTA_HARD_BYTES
    )]
    pub delta_cap: u64,
    /// WAL hard cap in bytes.
    #[arg(
        long,
        env = "CHANNEL_SERVER_WAL_CAP",
        default_value_t = DEFAULT_WAL_HARD_BYTES
    )]
    pub wal_cap: u64,
    /// Reserved quota as a fraction of each hard cap.
    #[arg(
        long,
        env = "CHANNEL_SERVER_RESERVE_FRACTION",
        default_value_t = DEFAULT_RESERVE_FRACTION
    )]
    pub reserve_fraction: f64,
    /// Merge scheduler period in seconds.
    #[arg(
        long,
        env = "CHANNEL_SERVER_MERGE_INTERVAL",
        default_value_t = DEFAULT_MERGE_INTERVAL
    )]
    pub merge_interval: u64,
    /// Checkpoint period in seconds.
    #[arg(
        long,
        env = "CHANNEL_SERVER_CHECKPOINT_INTERVAL",
        default_value_t = DEFAULT_CHECKPOINT_INTERVAL
    )]
    pub checkpoint_interval: u64,
    /// Seconds a snapshot directory may live under `snapshots/` before
    /// the reclaim sweep removes it. The effective copy budget is this
    /// minus the checkpoint time, because the name is stamped at link
    /// time. The floor is ten times the time the backup's copy takes
    /// (about one minute today).
    #[arg(
        long,
        env = "CHANNEL_SERVER_SNAPSHOT_MAX_AGE",
        default_value_t = DEFAULT_SNAPSHOT_MAX_AGE
    )]
    pub snapshot_max_age: u64,
    /// Free space below which merges are skipped.
    #[arg(
        long,
        env = "CHANNEL_SERVER_DISK_RESERVE_BYTES",
        default_value_t = DEFAULT_DISK_RESERVE_BYTES
    )]
    pub disk_reserve_bytes: u64,
    /// Most partitions merges may rewrite while a snapshot is pinned.
    #[arg(
        long,
        env = "CHANNEL_SERVER_BACKUP_MERGE_FRACTION",
        default_value_t = DEFAULT_BACKUP_MERGE_FRACTION
    )]
    pub backup_merge_fraction: f64,
    /// Most concurrent client connections.
    #[arg(
        long,
        env = "CHANNEL_SERVER_MAX_CONNECTIONS",
        default_value_t = DEFAULT_MAX_CONNECTIONS
    )]
    pub max_connections: usize,
    #[arg(long, env = "CHANNEL_SERVER_LOG_LEVEL", default_value = "info")]
    pub log_level: String,
    /// Test-only knobs; skipped by the parser and default in release.
    #[cfg(test)]
    #[arg(skip)]
    pub hooks: crate::app::TestHooks,
}

impl ServeConfig {
    /// The back-pressure caps derived from the byte settings; the soft
    /// cap is half the hard cap, as in the Python default tier spec.
    pub fn caps(&self) -> Caps {
        Caps {
            delta_soft: self.delta_cap / 2,
            delta_hard: self.delta_cap,
            wal_soft: self.wal_cap / 2,
            wal_hard: self.wal_cap,
            reserve_fraction: self.reserve_fraction,
            retry_after_seconds: DEFAULT_RETRY_AFTER_SECONDS,
        }
    }

    /// Lease timeout as the owner's `u32`.
    pub fn lease_seconds(&self) -> u32 {
        u32::try_from(self.lease_timeout).unwrap_or(u32::MAX)
    }

    pub fn merge_period(&self) -> Duration {
        Duration::from_secs(self.merge_interval)
    }

    pub fn checkpoint_period(&self) -> Duration {
        Duration::from_secs(self.checkpoint_interval)
    }

    /// Check the settings.
    pub fn validate(&self) -> Result<()> {
        if self.tiers == 0 {
            bail!("CHANNEL_SERVER_TIERS must be 1..=255");
        }
        if self.delta_cap == 0 || self.wal_cap == 0 {
            bail!("CHANNEL_SERVER_DELTA_CAP and WAL cap must be positive");
        }
        if !(0.0..1.0).contains(&self.reserve_fraction) {
            bail!("CHANNEL_SERVER_RESERVE_FRACTION must be in [0, 1)");
        }
        if !(0.0..1.0).contains(&self.backup_merge_fraction) {
            bail!("CHANNEL_SERVER_BACKUP_MERGE_FRACTION must be in [0, 1)");
        }
        if self.lease_timeout == 0 {
            bail!("CHANNEL_SERVER_LEASE_TIMEOUT must be positive");
        }
        if self.lease_timeout > u64::from(u32::MAX) {
            bail!("CHANNEL_SERVER_LEASE_TIMEOUT must fit in u32 seconds");
        }
        if self.merge_interval == 0 {
            bail!("CHANNEL_SERVER_MERGE_INTERVAL must be positive");
        }
        if self.checkpoint_interval == 0 {
            bail!("CHANNEL_SERVER_CHECKPOINT_INTERVAL must be positive");
        }
        if self.snapshot_max_age == 0 {
            bail!("CHANNEL_SERVER_SNAPSHOT_MAX_AGE must be positive");
        }
        if self.max_connections == 0 {
            bail!("CHANNEL_SERVER_MAX_CONNECTIONS must be positive");
        }
        if !self.listen.ip().is_loopback() && self.password().is_none() {
            bail!(
                "CHANNEL_SERVER_PASSWORD is required when listening on {}",
                self.listen
            );
        }
        Ok(())
    }

    /// The password clients must send, or `None` when the server takes
    /// unauthenticated clients. An empty value (compose passes an unset
    /// variable through as one) counts as missing, so a server started
    /// from an empty variable is either refused or open, never a server
    /// that accepts AUTH and then refuses every command.
    pub fn password(&self) -> Option<&str> {
        self.password.as_deref().filter(|value| !value.is_empty())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Mutex;

    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Wrap {
        #[command(flatten)]
        cfg: ServeConfig,
    }

    pub(crate) fn test_config(extra: &[&str]) -> ServeConfig {
        let _guard = ENV_LOCK.lock().unwrap();
        let mut argv: Vec<&str> = vec!["x", "--data-dir", "/nonexistent"];
        argv.extend_from_slice(extra);
        Wrap::try_parse_from(argv).unwrap().cfg
    }

    /// Serialises every parse in the crate: one test sets an env var
    /// that clap would otherwise see from a parse running alongside.
    pub(crate) static ENV_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn defaults_match_the_plan() {
        let c: ServeConfig = test_config(&[]);
        assert_eq!(c.listen, "127.0.0.1:6391".parse().unwrap());
        assert_eq!(c.metrics_listen, "127.0.0.1:9397".parse().unwrap());
        assert_eq!(c.tiers, 5);
        assert_eq!(c.lease_timeout, 1_800);
        assert_eq!(c.delta_cap, 2 * 1024 * 1024 * 1024);
        assert_eq!(c.wal_cap, 4 * 1024 * 1024 * 1024);
        assert_eq!(c.reserve_fraction, 0.1);
        assert_eq!(c.merge_interval, 60);
        assert_eq!(c.checkpoint_interval, 60);
        assert_eq!(c.snapshot_max_age, 3_600);
        assert_eq!(c.disk_reserve_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(c.backup_merge_fraction, 0.1);
        assert_eq!(c.max_connections, 4_096);
        let caps: Caps = c.caps();
        assert_eq!(caps.delta_soft, caps.delta_hard / 2);
        assert_eq!(caps.wal_soft, caps.wal_hard / 2);
        c.validate().unwrap();
    }

    #[test]
    fn config_reads_snapshot_max_age() {
        let _guard = ENV_LOCK.lock().unwrap();
        // SAFETY: every parse in this crate holds ENV_LOCK, so no
        // other test parses while the variable is set.
        unsafe {
            std::env::set_var("CHANNEL_SERVER_SNAPSHOT_MAX_AGE", "42");
        }
        let parsed: ServeConfig =
            Wrap::try_parse_from(["x", "--data-dir", "/nonexistent"])
                .unwrap()
                .cfg;
        // SAFETY: see above.
        unsafe {
            std::env::remove_var("CHANNEL_SERVER_SNAPSHOT_MAX_AGE");
        }
        assert_eq!(parsed.snapshot_max_age, 42);
    }

    #[test]
    fn public_listen_needs_password() {
        let open: ServeConfig = test_config(&["--listen", "0.0.0.0:6391"]);
        assert!(open.validate().is_err());
        let locked: ServeConfig =
            test_config(&["--listen", "0.0.0.0:6391", "--password", "pw"]);
        locked.validate().unwrap();
    }

    #[test]
    fn an_empty_password_counts_as_missing() {
        // Compose passes an unset variable through as an empty string;
        // that must not start a server that refuses every AUTH.
        let empty: ServeConfig =
            test_config(&["--listen", "0.0.0.0:6391", "--password", ""]);
        assert!(empty.password().is_none());
        assert!(empty.validate().is_err());
        let loopback: ServeConfig = test_config(&["--password", ""]);
        assert!(loopback.password().is_none());
        loopback.validate().unwrap();
    }

    #[test]
    fn rejects_bad_values() {
        assert!(test_config(&["--tiers", "0"]).validate().is_err());
        assert!(test_config(&["--delta-cap", "0"]).validate().is_err());
        assert!(test_config(&["--wal-cap", "0"]).validate().is_err());
        assert!(
            test_config(&["--reserve-fraction", "1"])
                .validate()
                .is_err()
        );
        assert!(
            test_config(&["--reserve-fraction=-0.1"])
                .validate()
                .is_err()
        );
        assert!(
            test_config(&["--backup-merge-fraction", "1.5"])
                .validate()
                .is_err()
        );
        assert!(test_config(&["--lease-timeout", "0"]).validate().is_err());
        assert!(test_config(&["--merge-interval", "0"]).validate().is_err());
        assert!(
            test_config(&["--checkpoint-interval", "0"])
                .validate()
                .is_err()
        );
        assert!(
            test_config(&["--snapshot-max-age", "0"]).validate().is_err()
        );
        assert!(test_config(&["--max-connections", "0"]).validate().is_err());
        assert!(test_config(&["--tiers", "255"]).validate().is_ok());
        assert!(
            test_config(&[
                "--reserve-fraction",
                "0",
                "--backup-merge-fraction",
                "0"
            ])
            .validate()
            .is_ok()
        );
    }
}
