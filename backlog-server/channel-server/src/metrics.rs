//! Prometheus metrics for the channel server, in the text exposition
//! format.
//!
//! The owner loop owns a [`ChannelMetrics`] and refreshes the rendered
//! body at most once a second (like INFO), so `/metrics` never touches
//! the owner's state: [`ChannelMetrics::render`] reads a [`Snapshot`]
//! the owner built plus the counters kept here.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::counts::STATE_COUNT;
use crate::memstats::MemReadings;
use crate::record::State;

const MERGE_BUCKETS: &[f64] =
    &[0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0, 60.0, 300.0, 900.0];
/// Checkpoint step durations: the owner-side finish should stay in
/// the millisecond buckets, the background run may take seconds.
const CHECKPOINT_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0,
];
/// Group-commit batch sizes: 1, then powers of two to the batch cap.
const BATCH_BUCKETS: &[f64] =
    &[1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0];

/// A histogram with fixed buckets.
#[derive(Debug, Clone)]
struct Histogram {
    bounds: &'static [f64],
    counts: Vec<u64>,
    sum: f64,
    count: u64,
}

impl Histogram {
    fn new(bounds: &'static [f64]) -> Histogram {
        Histogram {
            bounds,
            counts: vec![0; bounds.len()],
            sum: 0.0,
            count: 0,
        }
    }

    fn observe(&mut self, value: f64) {
        for (i, bound) in self.bounds.iter().enumerate() {
            if value <= *bound {
                self.counts[i] += 1;
            }
        }
        self.sum += value;
        self.count += 1;
    }

    fn render(&self, out: &mut String, name: &str, labels: &str) {
        for (bound, count) in self.bounds.iter().zip(&self.counts) {
            let _ = writeln!(
                out,
                "{name}_bucket{{{labels}le=\"{bound}\"}} {count}"
            );
        }
        write_inf_bucket(out, name, labels, self.count);
        let _ = writeln!(out, "{name}_sum{{{labels}}} {}", self.sum);
        let _ = writeln!(out, "{name}_count{{{labels}}} {}", self.count);
    }
}

/// The `+Inf` bucket, with a leading comma only when labels exist.
fn write_inf_bucket(out: &mut String, name: &str, labels: &str, n: u64) {
    if labels.is_empty() {
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {n}");
    } else {
        let _ = writeln!(out, "{name}_bucket{{{labels}le=\"+Inf\"}} {n}");
    }
}

/// The counters and histograms the owner loop updates.
#[derive(Debug)]
struct Counters {
    merge: Histogram,
    checkpoint_run: Histogram,
    checkpoint_finish: Histogram,
    batch: Histogram,
    skipped: BTreeMap<&'static str, u64>,
}

/// Runtime metrics, shared between the owner loop (writes) and the
/// cached `/metrics` body (reads).
#[derive(Debug)]
pub struct ChannelMetrics {
    inner: Mutex<Counters>,
    merge_failures: AtomicU64,
    checkpoint_failures: AtomicU64,
    snapshots_reclaimed: AtomicU64,
    scans_running: Arc<AtomicUsize>,
    fs_free_bytes: AtomicU64,
}

impl Default for ChannelMetrics {
    fn default() -> ChannelMetrics {
        ChannelMetrics::new()
    }
}

impl ChannelMetrics {
    pub fn new() -> ChannelMetrics {
        ChannelMetrics {
            inner: Mutex::new(Counters {
                merge: Histogram::new(MERGE_BUCKETS),
                checkpoint_run: Histogram::new(CHECKPOINT_BUCKETS),
                checkpoint_finish: Histogram::new(CHECKPOINT_BUCKETS),
                batch: Histogram::new(BATCH_BUCKETS),
                skipped: BTreeMap::new(),
            }),
            merge_failures: AtomicU64::new(0),
            checkpoint_failures: AtomicU64::new(0),
            snapshots_reclaimed: AtomicU64::new(0),
            scans_running: Arc::new(AtomicUsize::new(0)),
            fs_free_bytes: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Counters> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The number of scans currently running, shared with the owner.
    pub fn scans_running(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.scans_running)
    }

    /// Record one command batch's size.
    pub fn observe_batch(&self, size: usize) {
        self.lock().batch.observe(size as f64);
    }

    /// Record a finished merge's duration.
    pub fn observe_merge(&self, seconds: f64) {
        self.lock().merge.observe(seconds);
    }

    /// Record a checkpoint's background run (file rewrite) duration.
    pub fn observe_checkpoint_run(&self, seconds: f64) {
        self.lock().checkpoint_run.observe(seconds);
    }

    /// Record a checkpoint's owner-side finish (publish) duration.
    pub fn observe_checkpoint_finish(&self, seconds: f64) {
        self.lock().checkpoint_finish.observe(seconds);
    }

    /// Count a checkpoint that failed or was discarded.
    pub fn checkpoint_failed(&self) {
        self.checkpoint_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a failed merge.
    pub fn merge_failed(&self) {
        self.merge_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Count *n* snapshot directories removed by the reclaim sweep.
    pub fn snapshots_reclaimed(&self, n: u64) {
        self.snapshots_reclaimed.fetch_add(n, Ordering::Relaxed);
    }

    /// Count a merge the scheduler did not start, by reason.
    pub fn merge_skipped(&self, reason: &'static str) {
        *self.lock().skipped.entry(reason).or_insert(0) += 1;
    }

    /// Record the data directory's free space at the last check.
    pub fn set_fs_free(&self, bytes: u64) {
        self.fs_free_bytes.store(bytes, Ordering::Relaxed);
    }

    /// Render the whole `/metrics` body.
    pub fn render(
        &self,
        snap: &Snapshot,
        proc: &ProcessStats,
        mem: &MemReadings,
    ) -> String {
        let mut out: String = String::new();
        let g = self.lock();
        family(
            &mut out,
            "channel_state_count",
            "gauge",
            "Known channels per state",
        );
        for state in State::STATES {
            let count: u64 = snap.state_counts[state as usize];
            let _ = writeln!(
                out,
                "channel_state_count{{state=\"{}\"}} {count}",
                state.name()
            );
        }
        family(
            &mut out,
            "channel_queued",
            "gauge",
            "Queued channels per tier (due minus leased)",
        );
        for (tier, count) in snap.queued_by_tier.iter().enumerate() {
            let _ = writeln!(out, "channel_queued{{tier=\"{tier}\"}} {count}");
        }
        family(
            &mut out,
            "channel_leases",
            "gauge",
            "Held leases and the cumulative number expired",
        );
        let _ = writeln!(
            out,
            "channel_leases{{kind=\"held\"}} {}",
            snap.held_leases
        );
        let _ = writeln!(
            out,
            "channel_leases{{kind=\"expired_total\"}} {}",
            snap.expired_total
        );
        family(
            &mut out,
            "channel_near_heap",
            "gauge",
            "Live schedule entries in each tier's near heap",
        );
        for (tier, count) in snap.near_heap.iter().enumerate() {
            let _ =
                writeln!(out, "channel_near_heap{{tier=\"{tier}\"}} {count}");
        }
        simple_gauge(
            &mut out,
            "channel_wal_bytes",
            "WAL bytes on disk",
            snap.wal_bytes,
        );
        simple_gauge(
            &mut out,
            "channel_delta_bytes",
            "Estimated delta bytes in RAM",
            snap.delta_bytes,
        );
        simple_gauge(
            &mut out,
            "channel_delta_cap_bytes",
            "Configured delta hard cap",
            snap.delta_cap,
        );
        simple_gauge(
            &mut out,
            "channel_wal_cap_bytes",
            "Configured WAL hard cap",
            snap.wal_cap,
        );
        simple_gauge(
            &mut out,
            "channel_busy_replies_total",
            "Commands refused for back-pressure",
            snap.busy_replies,
        );
        simple_gauge(
            &mut out,
            "channel_fs_free_bytes",
            "Free bytes on the data directory's file system",
            self.fs_free_bytes.load(Ordering::Relaxed),
        );
        simple_gauge(
            &mut out,
            "channel_snapshots",
            "Snapshot directories under the data directory",
            snap.snapshots,
        );
        simple_gauge(
            &mut out,
            "channel_snapshot_oldest_age_seconds",
            "Age of the oldest snapshot directory",
            snap.oldest_snapshot_age,
        );
        simple_gauge(
            &mut out,
            "channel_scans_running",
            "Background scans currently running",
            self.scans_running.load(Ordering::Relaxed) as u64,
        );
        family(
            &mut out,
            "channel_merge_failures_total",
            "counter",
            "Merges that failed and were retried",
        );
        let _ = writeln!(
            out,
            "channel_merge_failures_total {}",
            self.merge_failures.load(Ordering::Relaxed)
        );
        family(
            &mut out,
            "channel_checkpoint_failures_total",
            "counter",
            "Checkpoints that failed and were retried",
        );
        let _ = writeln!(
            out,
            "channel_checkpoint_failures_total {}",
            self.checkpoint_failures.load(Ordering::Relaxed)
        );
        family(
            &mut out,
            "channel_snapshots_reclaimed_total",
            "counter",
            "Snapshot directories removed by the reclaim sweep",
        );
        let _ = writeln!(
            out,
            "channel_snapshots_reclaimed_total {}",
            self.snapshots_reclaimed.load(Ordering::Relaxed)
        );
        family(
            &mut out,
            "channel_merge_skipped_total",
            "counter",
            "Merges not started, by reason",
        );
        for (reason, count) in &g.skipped {
            let _ = writeln!(
                out,
                "channel_merge_skipped_total{{reason=\"{reason}\"}} {count}"
            );
        }
        family(
            &mut out,
            "channel_merge_seconds",
            "histogram",
            "Duration of a partition merge",
        );
        g.merge.render(&mut out, "channel_merge_seconds", "");
        family(
            &mut out,
            "channel_checkpoint_run_seconds",
            "histogram",
            "Duration of a checkpoint's background file rewrite",
        );
        g.checkpoint_run
            .render(&mut out, "channel_checkpoint_run_seconds", "");
        family(
            &mut out,
            "channel_checkpoint_finish_seconds",
            "histogram",
            "Time a checkpoint holds the owner task to publish",
        );
        g.checkpoint_finish.render(
            &mut out,
            "channel_checkpoint_finish_seconds",
            "",
        );
        family(
            &mut out,
            "channel_group_commit_batch",
            "histogram",
            "Commands per group-commit batch",
        );
        g.batch.render(&mut out, "channel_group_commit_batch", "");
        drop(g);
        family(
            &mut out,
            "channel_connections",
            "gauge",
            "Open RESP client connections",
        );
        let _ = writeln!(out, "channel_connections {}", proc.connections);
        family(
            &mut out,
            "channel_connection_limit",
            "gauge",
            "Configured maximum connections",
        );
        let _ =
            writeln!(out, "channel_connection_limit {}", proc.connection_limit);
        family(
            &mut out,
            "channel_open_fds",
            "gauge",
            "Open file descriptors in this process",
        );
        let _ = writeln!(out, "channel_open_fds {}", proc.open_fds);
        family(
            &mut out,
            "channel_fd_limit",
            "gauge",
            "RLIMIT_NOFILE soft limit",
        );
        let _ = writeln!(out, "channel_fd_limit {}", proc.fd_limit);
        render_memory(&mut out, mem);
        out
    }
}

/// The process and allocator memory gauges; each only when present.
fn render_memory(out: &mut String, mem: &MemReadings) {
    if let Some(anon) = mem.proc.anon {
        simple_gauge(
            out,
            "channel_process_resident_anon_bytes",
            "Anonymous resident memory (RssAnon) of this process",
            anon,
        );
    }
    if let Some(file) = mem.proc.file {
        simple_gauge(
            out,
            "channel_process_resident_file_bytes",
            "File-backed resident memory (RssFile) of this process",
            file,
        );
    }
    let Some(alloc) = mem.alloc else {
        return;
    };
    simple_gauge(
        out,
        "channel_allocator_allocated_bytes",
        "Bytes the process holds in live allocations (jemalloc)",
        alloc.allocated,
    );
    simple_gauge(
        out,
        "channel_allocator_active_bytes",
        "Bytes in pages holding live allocations (jemalloc)",
        alloc.active,
    );
    simple_gauge(
        out,
        "channel_allocator_resident_bytes",
        "Bytes resident in jemalloc mappings; resident minus active is \
         allocator overhead plus unused pages jemalloc keeps",
        alloc.resident,
    );
}

/// One gauge with no labels.
fn simple_gauge(out: &mut String, name: &str, help: &str, value: u64) {
    family(out, name, "gauge", help);
    let _ = writeln!(out, "{name} {value}");
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

pub use backlog_core::metrics::{ProcessStats, process_stats};

/// The owner's point-in-time numbers the renderer needs.
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// Record counts indexed by `State as usize`.
    pub state_counts: [u64; STATE_COUNT],
    /// Queued channels per tier.
    pub queued_by_tier: Vec<u64>,
    /// Leases held right now.
    pub held_leases: u64,
    /// Leases that have expired since start.
    pub expired_total: u64,
    /// Near-heap entries per tier.
    pub near_heap: Vec<u64>,
    /// WAL bytes on disk.
    pub wal_bytes: u64,
    /// Estimated delta bytes in RAM.
    pub delta_bytes: u64,
    /// Delta hard cap.
    pub delta_cap: u64,
    /// WAL hard cap.
    pub wal_cap: u64,
    /// Commands refused for back-pressure.
    pub busy_replies: u64,
    /// Snapshot directories under the data directory.
    pub snapshots: u64,
    /// Age in seconds of the oldest snapshot directory, 0 when none.
    pub oldest_snapshot_age: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot() -> Snapshot {
        let mut state_counts: [u64; STATE_COUNT] = [0; STATE_COUNT];
        state_counts[State::Scheduled as usize] = 3;
        state_counts[State::NotFound as usize] = 1;
        Snapshot {
            state_counts,
            queued_by_tier: vec![2, 1],
            held_leases: 1,
            expired_total: 4,
            near_heap: vec![5, 0],
            wal_bytes: 100,
            delta_bytes: 200,
            delta_cap: 300,
            wal_cap: 400,
            busy_replies: 7,
            snapshots: 2,
            oldest_snapshot_age: 0,
        }
    }

    #[test]
    fn render_lists_snapshot_age_and_reclaims() {
        let m: ChannelMetrics = ChannelMetrics::new();
        m.snapshots_reclaimed(3);
        let mut snap: Snapshot = snapshot();
        snap.oldest_snapshot_age = 1_234;
        let proc: ProcessStats = ProcessStats {
            connections: 1,
            connection_limit: 4096,
            open_fds: 40,
            fd_limit: 65_536,
        };
        let s: String = m.render(&snap, &proc, &MemReadings::default());
        assert!(s.contains("channel_snapshot_oldest_age_seconds 1234"));
        assert!(s.contains("channel_snapshots_reclaimed_total 3"));
    }

    #[test]
    fn render_emits_present_memory_gauges_only() {
        use crate::memstats::{AllocatorStats, ProcMemory};
        let m: ChannelMetrics = ChannelMetrics::new();
        let proc: ProcessStats = ProcessStats {
            connections: 1,
            connection_limit: 4096,
            open_fds: 40,
            fd_limit: 65_536,
        };
        let mem: MemReadings = MemReadings {
            proc: ProcMemory {
                anon: Some(5),
                file: None,
            },
            alloc: Some(AllocatorStats {
                allocated: 1,
                active: 2,
                resident: 3,
            }),
            ..MemReadings::default()
        };
        let s: String = m.render(&snapshot(), &proc, &mem);
        assert!(s.contains("channel_process_resident_anon_bytes 5"));
        assert!(s.contains("channel_allocator_allocated_bytes 1"));
        assert!(s.contains("channel_allocator_active_bytes 2"));
        assert!(s.contains("channel_allocator_resident_bytes 3"));
        assert!(!s.contains("channel_process_resident_file_bytes"));

        let s: String = m.render(&snapshot(), &proc, &MemReadings::default());
        assert!(!s.contains("channel_process_resident_"));
        assert!(!s.contains("channel_allocator_"));
    }

    #[test]
    fn renders_every_family() {
        let m: ChannelMetrics = ChannelMetrics::new();
        m.observe_batch(3);
        m.observe_batch(1);
        m.observe_merge(0.5);
        m.merge_failed();
        m.merge_skipped("reserve");
        m.observe_checkpoint_run(1.5);
        m.observe_checkpoint_finish(0.003);
        m.checkpoint_failed();
        m.set_fs_free(5_000);
        m.scans_running().store(2, Ordering::Relaxed);
        let proc: ProcessStats = ProcessStats {
            connections: 1,
            connection_limit: 4096,
            open_fds: 40,
            fd_limit: 65_536,
        };
        let s: String =
            m.render(&snapshot(), &proc, &MemReadings::default());
        assert!(s.contains("channel_state_count{state=\"scheduled\"} 3"));
        assert!(s.contains("channel_queued{tier=\"0\"} 2"));
        assert!(s.contains("channel_leases{kind=\"held\"} 1"));
        assert!(s.contains("channel_leases{kind=\"expired_total\"} 4"));
        assert!(s.contains("channel_near_heap{tier=\"0\"} 5"));
        assert!(s.contains("channel_wal_bytes 100"));
        assert!(s.contains("channel_delta_cap_bytes 300"));
        assert!(s.contains("channel_busy_replies_total 7"));
        assert!(s.contains("channel_fs_free_bytes 5000"));
        assert!(s.contains("channel_snapshots 2"));
        assert!(s.contains("channel_scans_running 2"));
        assert!(s.contains("channel_merge_failures_total 1"));
        assert!(
            s.contains("channel_merge_skipped_total{reason=\"reserve\"} 1")
        );
        assert!(s.contains("channel_merge_seconds_bucket{le=\"+Inf\"} 1"));
        assert!(
            s.contains("channel_checkpoint_run_seconds_bucket{le=\"2\"} 1")
        );
        assert!(s.contains(
            "channel_checkpoint_finish_seconds_bucket{le=\"0.005\"} 1"
        ));
        assert!(s.contains("channel_checkpoint_failures_total 1"));
        assert!(s.contains("channel_group_commit_batch_count{} 2"));
        assert!(s.contains("channel_connections 1"));
        assert_eq!(s.matches("# TYPE channel_wal_bytes gauge").count(), 1);
    }
}
