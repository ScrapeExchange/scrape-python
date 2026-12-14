//! Process and allocator memory readings for `/metrics`.
//!
//! The readings come from `/proc` and from jemalloc's `mallctl`, both
//! of which can block or cost a syscall, so they are never taken on
//! the owner task. [`spawn_sampler`] reads them on a blocking thread
//! once a second (the allocator every fifth second) and stores them in
//! a shared [`MemReadings`] that `refresh_views` only copies.
//!
//! The allocator gauges exist only in the `channel-server` binary,
//! which installs jemalloc as its global allocator and then calls
//! [`enable_allocator_stats`]. Library callers, tests and
//! `channel-load` never enable them, so [`allocator_stats`] answers
//! `None` there whatever features were compiled in.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tikv_jemalloc_ctl::{epoch, opt, raw, stats};

/// How often the sampler reads `/proc`, the fds and the snapshots.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);
/// The allocator stats are read on every n-th sample.
const ALLOCATOR_EVERY: u64 = 5;

/// Resident memory of a process, in bytes. A field is `None` when its
/// `/proc` line was missing or did not parse.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProcMemory {
    /// `RssAnon`: anonymous pages (heap, stacks).
    pub anon: Option<u64>,
    /// `RssFile`: file-backed pages (mapped generation files, code).
    pub file: Option<u64>,
}

/// jemalloc's own accounting, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllocatorStats {
    /// Bytes the process holds in live allocations.
    pub allocated: u64,
    /// Bytes in pages that hold live allocations.
    pub active: u64,
    /// Bytes resident in jemalloc's mappings, including metadata and
    /// unused pages it has not returned yet.
    pub resident: u64,
}

/// The cached readings `/metrics` renders.
#[derive(Debug, Clone, Default)]
pub struct MemReadings {
    /// This process's resident memory.
    pub proc: ProcMemory,
    /// jemalloc stats, when the binary enabled them.
    pub alloc: Option<AllocatorStats>,
    /// Snapshot directories under the data directory.
    pub snapshots: u64,
    /// Age in seconds of the oldest snapshot directory, 0 when none.
    pub oldest_snapshot_age: u64,
    /// Open file descriptors.
    pub open_fds: u64,
    /// `RLIMIT_NOFILE` soft limit.
    pub fd_limit: u64,
}

static ALLOCATOR_STATS: AtomicBool = AtomicBool::new(false);

/// Read `RssAnon` and `RssFile` from the text of a `/proc/<pid>/status`
/// file. Values there are in kB.
pub fn parse_proc_status(text: &str) -> ProcMemory {
    let mut mem: ProcMemory = ProcMemory::default();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("RssAnon:") {
            mem.anon = parse_kb(rest);
        } else if let Some(rest) = line.strip_prefix("RssFile:") {
            mem.file = parse_kb(rest);
        }
    }
    mem
}

fn parse_kb(rest: &str) -> Option<u64> {
    let mut parts = rest.split_whitespace();
    let value: u64 = parts.next()?.parse().ok()?;
    match parts.next() {
        Some("kB") => value.checked_mul(1024),
        _ => None,
    }
}

/// Resident memory of this process (`None`) or of process *pid*. Both
/// fields are `None` when the status file cannot be read.
pub fn proc_memory(pid: Option<u32>) -> ProcMemory {
    let path: String = match pid {
        Some(pid) => format!("/proc/{pid}/status"),
        None => "/proc/self/status".to_string(),
    };
    match std::fs::read_to_string(path) {
        Ok(text) => parse_proc_status(&text),
        Err(_) => ProcMemory::default(),
    }
}

/// Turn the allocator gauges on. Only the `channel-server` binary
/// calls this, after installing jemalloc as its global allocator.
pub fn enable_allocator_stats() {
    ALLOCATOR_STATS.store(true, Ordering::Relaxed);
}

/// jemalloc's allocated, active and resident bytes, or `None` when the
/// gauges are off or a read fails.
pub fn allocator_stats() -> Option<AllocatorStats> {
    if !ALLOCATOR_STATS.load(Ordering::Relaxed) {
        return None;
    }
    epoch::advance().ok()?;
    Some(AllocatorStats {
        allocated: stats::allocated::read().ok()? as u64,
        active: stats::active::read().ok()? as u64,
        resident: stats::resident::read().ok()? as u64,
    })
}

/// Whether jemalloc runs with background purging and was built with
/// statistics: `opt.background_thread` and `config.stats` both true.
pub fn jemalloc_config_ok() -> bool {
    let background: bool = opt::background_thread::read().unwrap_or(false);
    // SAFETY: `config.stats` is a documented read-only bool mallctl.
    let stats: bool =
        unsafe { raw::read::<bool>(b"config.stats\0") }.unwrap_or(false);
    background && stats
}

/// One full reading. `with_allocator` adds the jemalloc stats.
fn sample(dir: &std::path::Path, with_allocator: bool) -> MemReadings {
    let now: u64 = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let fds = crate::metrics::process_stats(0, 0);
    MemReadings {
        proc: proc_memory(None),
        alloc: if with_allocator {
            allocator_stats()
        } else {
            None
        },
        snapshots: crate::snapshot::count(dir),
        oldest_snapshot_age: crate::snapshot::oldest_age(dir, now),
        open_fds: fds.open_fds,
        fd_limit: fds.fd_limit,
    }
}

/// Start the sampler: every second, on a blocking thread, read this
/// process's memory, fds and the snapshots under *dir* into
/// *readings*; every fifth second the allocator stats too (the last
/// allocator reading is kept in between).
pub fn spawn_sampler(dir: PathBuf, readings: Arc<Mutex<MemReadings>>) {
    tokio::spawn(async move {
        let mut tick: tokio::time::Interval =
            tokio::time::interval(SAMPLE_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut n: u64 = 0;
        loop {
            tick.tick().await;
            let with_allocator: bool = n.is_multiple_of(ALLOCATOR_EVERY);
            n = n.wrapping_add(1);
            let dir: PathBuf = dir.clone();
            let mut fresh: MemReadings =
                match tokio::task::spawn_blocking(move || {
                    sample(&dir, with_allocator)
                })
                .await
                {
                    Ok(fresh) => fresh,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "memory sample failed; gauges keep the last \
                             reading"
                        );
                        continue;
                    }
                };
            if let Ok(mut cached) = readings.lock() {
                if !with_allocator {
                    fresh.alloc = cached.alloc;
                }
                *cached = fresh;
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proc_status_reads_anon_and_file() {
        let m: ProcMemory = parse_proc_status(
            "VmRSS:\t 300 kB\nRssAnon:\t 200 kB\nRssFile:\t 100 kB\n",
        );
        assert_eq!(m.anon, Some(200 * 1024));
        assert_eq!(m.file, Some(100 * 1024));
    }

    #[test]
    fn parse_proc_status_omits_what_it_cannot_read() {
        let m: ProcMemory = parse_proc_status("RssAnon:\t garbage kB\n");
        assert_eq!(m.anon, None);
        assert_eq!(m.file, None);
    }

    #[test]
    fn proc_memory_of_self_is_nonzero() {
        assert!(proc_memory(None).anon > Some(0));
    }

    #[test]
    fn allocator_stats_are_off_unless_enabled() {
        // The library's tests never call `enable_allocator_stats`.
        assert!(allocator_stats().is_none());
    }

    #[tokio::test]
    async fn sampler_fills_the_readings() {
        let dir: tempfile::TempDir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(
            dir.path().join(crate::snapshot::SNAPSHOTS_DIR).join("s1"),
        )
        .unwrap();
        let readings: Arc<Mutex<MemReadings>> = Arc::default();
        spawn_sampler(dir.path().to_path_buf(), Arc::clone(&readings));
        let deadline: std::time::Instant =
            std::time::Instant::now() + Duration::from_secs(3);
        loop {
            let r: MemReadings = readings.lock().unwrap().clone();
            if r.snapshots == 1 && r.open_fds > 0 && r.proc.anon.is_some() {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "{r:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
