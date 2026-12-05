//! Merge a base generation with a frozen delta into the next
//! generation. Runs off the owner task; reads only immutable inputs.

use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use crate::base::{
    Base, BaseInfo, BaseScan, BaseWriter, write_terminal_pairs_paced,
};
use crate::meta::Meta;
use crate::pacing::WritePacing;
use crate::terminal_filter::TerminalFilter;

pub struct CompactionJob {
    /// The queue's `base/` directory.
    pub dir: PathBuf,
    pub base: Arc<Base>,
    pub frozen: Arc<HashMap<u64, Meta>>,
    pub terminal: HashMap<u64, u32>,
    pub generation: u64,
    pub wal_cut: u64,
    /// Bounds on the dirty pages and write rate of the new generation.
    pub pacing: WritePacing,
}

/// What [`run`] produced: the new generation's header and the
/// terminal pairs it dropped because their meta is `too_old`.
pub struct CompactionOutput {
    pub info: BaseInfo,
    pub dropped: Vec<(u64, u32)>,
}

/// Write generation `job.generation`: a streaming merge of the base
/// with the frozen entries (frozen wins), plus the terminal sidecar.
///
/// Takes the job by value so its terminal map can be moved into the
/// [`TerminalFilter`] rather than copied.
pub fn run(job: CompactionJob) -> io::Result<CompactionOutput> {
    let mut delta: Vec<(u64, Meta)> =
        job.frozen.iter().map(|(k, v)| (*k, *v)).collect();
    delta.sort_unstable_by_key(|(id, _)| *id);
    let mut filter: TerminalFilter = TerminalFilter::new(job.terminal);
    let mut w: BaseWriter = BaseWriter::create_paced(
        &job.dir,
        job.generation,
        job.wal_cut,
        job.pacing,
    )?;
    let mut scan: BaseScan = job.base.scan(&job.dir)?;
    let mut base: Option<(u64, Meta)> = scan.next_entry()?;
    let mut delta = delta.into_iter().peekable();
    loop {
        let (id, meta) = match (base, delta.peek()) {
            (None, None) => break,
            (Some(b), None) => {
                base = scan.next_entry()?;
                b
            }
            (None, Some(_)) => delta.next().expect("peeked"),
            (Some(b), Some((d, _))) => {
                if b.0 < *d {
                    base = scan.next_entry()?;
                    b
                } else {
                    if b.0 == *d {
                        base = scan.next_entry()?;
                    }
                    delta.next().expect("peeked")
                }
            }
        };
        w.push(id, meta)?;
        filter.observe(id, meta);
    }
    let info: BaseInfo = w.finish()?;
    let (kept, dropped) = filter.finish();
    write_terminal_pairs_paced(&job.dir, job.generation, &kept, job.pacing)?;
    Ok(CompactionOutput { info, dropped })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::base::BaseWriter;
    use crate::base::tests::rng;
    use crate::meta::{ALL_STATES, Reason, State};
    use crate::pacing::WritePacing;
    use crate::queue::{Queue, QueueParams};
    use std::time::{Duration, Instant};

    fn params() -> QueueParams {
        QueueParams {
            lease_default: Duration::from_secs(60),
            pop_scan_limit: 100_000,
            compaction_interval: Duration::from_secs(3600),
            compaction_delta_entries: 10_000_000,
            compaction_pacing: Default::default(),
        }
    }

    fn compact(q: &mut Queue) {
        let job: CompactionJob = q.start_compaction().unwrap();
        let out: CompactionOutput = run(job).unwrap();
        if let Some(c) = q.finish_compaction(out).unwrap() {
            c.run().unwrap();
        }
    }

    #[test]
    fn compaction_preserves_state() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        let mut model: HashMap<u64, State> = HashMap::new();
        let mut next = rng(7);
        for round in 0..3 {
            for _ in 0..3000 {
                let id: u64 = next() % 5000;
                match next() % 3 {
                    0 => {
                        if q.add(id, 0).unwrap() {
                            model.insert(id, State::Queued);
                        }
                    }
                    1 => {
                        q.complete(id, 0).unwrap();
                        model.insert(id, State::Scraped);
                    }
                    _ => {
                        let s: State = ALL_STATES[2 + (id % 3) as usize];
                        q.mark(id, s, Reason::Other, None, round).unwrap();
                        model.insert(id, s);
                    }
                }
            }
            compact(&mut q);
            assert_eq!(q.info().generation, round as u64 + 1);
            assert_eq!(q.info().delta_entries, 0);
        }
        let mut want: [u64; 7] = [0; 7];
        for (id, s) in &model {
            assert_eq!(q.state(*id), Some(*s), "{id}");
            want[*s as usize] += 1;
        }
        assert_eq!(q.info().counts, want);
        drop(q);
        let q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.info().counts, want);
        assert_eq!(q.replayed(), 0);
    }

    #[test]
    fn too_old_survives_base_compaction_and_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut queue: Queue = Queue::open(d.path(), params()).unwrap();
        queue.add(123, 0).unwrap();
        queue
            .mark(123, State::TooOld, Reason::TooOld, None, 1)
            .unwrap();
        compact(&mut queue);
        assert_eq!(queue.info().counts[6], 1);
        drop(queue);
        let mut queue: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(queue.state(123), Some(State::TooOld));
        assert!(!queue.add(123, 2).unwrap());
    }

    #[test]
    fn compaction_drops_legacy_too_old_pairs() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = Queue::open(d.path(), params()).unwrap();
            q.add(5, 0).unwrap();
            q.mark(5, State::TooOld, Reason::TooOld, None, 1).unwrap();
            q.add(6, 0).unwrap();
            q.mark(6, State::Failed, Reason::Other, None, 1).unwrap();
            compact(&mut q);
        }
        // Put back a sidecar that still holds the legacy too_old pair,
        // the way a queue written before this change has one.
        let bdir = d.path().join("base");
        let legacy: HashMap<u64, u32> =
            [(5u64, 1u32), (6, 1)].into_iter().collect();
        crate::base::write_terminal(&bdir, 1, &legacy).unwrap();
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        let job: CompactionJob = q.start_base_rewrite().unwrap();
        let out: CompactionOutput = run(job).unwrap();
        assert_eq!(out.dropped, vec![(5, 1)]);
        let g: u64 = out.info.generation;
        let kept: HashMap<u64, u32> =
            crate::base::read_terminal(&bdir, g).unwrap();
        assert_eq!(kept, [(6u64, 1u32)].into_iter().collect());
        q.finish_base_rewrite(out).unwrap().unwrap().run().unwrap();
    }

    #[test]
    fn paced_compaction_matches_unpaced() {
        // A tiny window forces many writeback + throttle rounds.
        let paced_params: QueueParams = QueueParams {
            compaction_pacing: WritePacing {
                sync_bytes: 64,
                max_bytes_per_sec: 50_000_000,
            },
            ..params()
        };
        let mut results = Vec::new();
        for p in [params(), paced_params] {
            let d: tempfile::TempDir = tempfile::tempdir().unwrap();
            let mut q: Queue = Queue::open(d.path(), p).unwrap();
            let mut next = rng(11);
            for _ in 0..4000 {
                let id: u64 = next() % 3000;
                match next() % 3 {
                    0 => {
                        q.add(id, 0).unwrap();
                    }
                    1 => {
                        q.complete(id, 0).unwrap();
                    }
                    _ => {
                        q.mark(id, State::Failed, Reason::Other, None, 5)
                            .unwrap();
                    }
                }
            }
            compact(&mut q);
            q.verify_base().unwrap();
            results.push((q.info().counts, q.info().base_entries));
        }
        assert_eq!(results[0], results[1]);
    }

    #[test]
    fn finish_defers_deletes_to_cleanup() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        let bdir = d.path().join("base");
        for id in 0..20 {
            q.add(id, 0).unwrap();
        }
        compact(&mut q);
        for id in 20..40 {
            q.add(id, 0).unwrap();
        }
        let job: CompactionJob = q.start_compaction().unwrap();
        let out: CompactionOutput = run(job).unwrap();
        let cleanup = q.finish_compaction(out).unwrap().expect("cleanup");
        // Generation 2 is serving; generation 1 is only deleted by the
        // cleanup, which the owner leaves to another thread.
        assert_eq!(q.info().generation, 2);
        assert_eq!(q.state(39), Some(State::Queued));
        assert!(crate::base::ids_path(&bdir, 1).exists());
        assert!(crate::base::ids_path(&bdir, 2).exists());
        cleanup.run().unwrap();
        assert!(!crate::base::ids_path(&bdir, 1).exists());
        assert!(!crate::base::state_path(&bdir, 1).exists());
        assert!(crate::base::ids_path(&bdir, 2).exists());
        assert_eq!(q.state(5), Some(State::Queued));
    }

    #[test]
    fn crash_before_cleanup_recovers() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let bdir = d.path().join("base");
        {
            let mut q: Queue = Queue::open(d.path(), params()).unwrap();
            for id in 0..20 {
                q.add(id, 0).unwrap();
            }
            compact(&mut q);
            for id in 20..40 {
                q.add(id, 0).unwrap();
            }
            let job: CompactionJob = q.start_compaction().unwrap();
            let out: CompactionOutput = run(job).unwrap();
            // The process dies before the cleanup runs.
            let _lost = q.finish_compaction(out).unwrap();
            q.sync().unwrap();
        }
        assert!(crate::base::ids_path(&bdir, 1).exists());
        let q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.info().generation, 2);
        assert_eq!(q.info().counts[0], 40);
        assert!(!crate::base::ids_path(&bdir, 1).exists());
    }

    #[test]
    fn writes_during_compaction_survive() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = Queue::open(d.path(), params()).unwrap();
            for id in 0..100 {
                q.add(id, 0).unwrap();
            }
            let job: CompactionJob = q.start_compaction().unwrap();
            for id in 100..150 {
                q.add(id, 0).unwrap();
            }
            q.complete(5, 0).unwrap();
            let out: CompactionOutput = run(job).unwrap();
            if let Some(c) = q.finish_compaction(out).unwrap() {
                c.run().unwrap();
            }
            assert_eq!(q.state(149), Some(State::Queued));
            q.sync().unwrap();
        }
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.info().counts, [149, 1, 0, 0, 0, 0, 0]);
        let got = q.pop(1000, Duration::from_secs(9), Instant::now()).unwrap();
        assert_eq!(got.len(), 149);
    }

    #[test]
    fn crash_before_finish_recovers() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = Queue::open(d.path(), params()).unwrap();
            for id in 0..10 {
                q.add(id, 0).unwrap();
            }
            q.write_checkpoint().unwrap();
            let job: CompactionJob = q.start_compaction().unwrap();
            run(job).unwrap();
        }
        let q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.info().generation, 0);
        assert_eq!(q.info().counts, [10, 0, 0, 0, 0, 0, 0]);
        let bdir = d.path().join("base");
        assert!(crate::base::list_generations(&bdir).unwrap().is_empty());
    }

    #[test]
    fn wal_truncated_after_finish() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        {
            let mut q: Queue = Queue::open(d.path(), params()).unwrap();
            for id in 0..10 {
                q.add(id, 0).unwrap();
            }
            compact(&mut q);
            q.add(10, 0).unwrap();
            q.sync().unwrap();
        }
        let c = crate::checkpoint::read(d.path()).unwrap().unwrap();
        assert_eq!((c.generation, c.replay_from_lsn), (1, 10));
        let q: Queue = Queue::open(d.path(), params()).unwrap();
        assert_eq!(q.replayed(), 1);
        assert_eq!(q.info().counts[0], 11);
    }

    #[test]
    fn abort_restores_delta() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        q.add(1, 0).unwrap();
        let _job: CompactionJob = q.start_compaction().unwrap();
        assert!(q.start_compaction().is_none());
        q.complete(2, 0).unwrap();
        q.abort_compaction(Instant::now());
        assert_eq!(q.info().delta_entries, 2);
        assert_eq!(q.state(1), Some(State::Queued));
        compact(&mut q);
        assert_eq!(q.info().counts, [1, 1, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn should_compact_triggers() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let p: QueueParams = QueueParams {
            compaction_delta_entries: 3,
            ..params()
        };
        let mut q: Queue = Queue::open(d.path(), p).unwrap();
        let now: Instant = Instant::now();
        assert!(!q.should_compact(now));
        q.add(1, 0).unwrap();
        assert!(!q.should_compact(now));
        assert!(q.should_compact(now + Duration::from_secs(3601)));
        q.add(2, 0).unwrap();
        q.add(3, 0).unwrap();
        assert!(q.should_compact(now));
    }

    #[test]
    fn failed_compaction_backs_off_and_cleans_up() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut q: Queue = Queue::open(d.path(), params()).unwrap();
        q.add(1, 0).unwrap();
        let job: CompactionJob = q.start_compaction().unwrap();
        // A merge that died part-way leaves temp files behind.
        drop(BaseWriter::create(&job.dir, job.generation, 0).unwrap());
        let tmp = crate::fsutil::tmp_path(&crate::base::ids_path(
            &job.dir,
            job.generation,
        ));
        assert!(tmp.exists());
        let t0: Instant = Instant::now();
        q.abort_compaction(t0);
        assert!(!tmp.exists(), "temp files removed on abort");
        let past_interval: Instant = t0 + Duration::from_secs(3601);
        assert!(!q.should_compact(t0 + Duration::from_secs(30)));
        assert!(q.should_compact(t0 + Duration::from_secs(61)));
        // A second failure doubles the wait.
        let t1: Instant = t0 + Duration::from_secs(61);
        q.start_compaction().unwrap();
        q.abort_compaction(t1);
        assert!(!q.should_compact(t1 + Duration::from_secs(100)));
        assert!(q.should_compact(t1 + Duration::from_secs(121)));
        // Success resets the backoff.
        compact(&mut q);
        q.add(2, 0).unwrap();
        assert!(q.should_compact(past_interval + Duration::from_secs(3601)));
    }
}
