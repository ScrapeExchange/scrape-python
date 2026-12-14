//! Cost measurements for the delta map. Both tests are `#[ignore]`d:
//! run them in release mode with
//!
//! ```text
//! cargo test --release -p channel_server --test delta_cost -- \
//!     --ignored --nocapture --test-threads 1
//! ```
//!
//! `entry_overhead` compares the store's per-entry estimate
//! (`channel_bytes`) with the bytes a `DeltaMap` really allocates and
//! prints `node_entry_bytes`, the cost per entry without blobs.
//! `get_insert_latency` compares `OrdMap` with `BTreeMap` lookups and
//! inserts, with and without a clone of each map held.
//!
//! Results on the development workstation (imbl 7.0.2, release):
//!
//! - `entry_overhead`: with `ENTRY_OVERHEAD` = 140 and
//!   `BLOB_FIELD_OVERHEAD` = 100 the estimate is 1.007-1.024x the
//!   measured bytes for every size and mix; `node_entry_bytes` = 267.
//! - `get_insert_latency` (10 M entries): `OrdMap` p99 is 1.18-1.35x
//!   `BTreeMap` over five runs (~1.2 µs vs ~1.6 µs, cache-miss bound),
//!   straddling the 1.3x target; with a clone held, insert p99 is
//!   ~3.4 µs (path copy). The end-to-end owner latency gate in the
//!   acceptance runs decides.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Instant;

use channel_server::blobs::{BlobField, Blobs};
use channel_server::id::ChannelId;
use channel_server::record::Record;
use channel_server::store::Channel;
use channel_server::{DeltaMap, channel_bytes};

/// Net bytes outstanding through the global allocator.
struct Counting;

static NET: AtomicI64 = AtomicI64::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        NET.fetch_add(layout.size() as i64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        NET.fetch_sub(layout.size() as i64, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(
        &self,
        ptr: *mut u8,
        layout: Layout,
        new_size: usize,
    ) -> *mut u8 {
        NET.fetch_add(
            new_size as i64 - layout.size() as i64,
            Ordering::Relaxed,
        );
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn net() -> i64 {
    NET.load(Ordering::Relaxed)
}

/// The blob mixes the estimate must cover.
#[derive(Clone, Copy, Debug)]
enum Mix {
    None,
    Short,
    ShortAndResume,
}

const SHORT_FIELDS: [BlobField; 4] = [
    BlobField::ChannelTitle,
    BlobField::Name,
    BlobField::Handle,
    BlobField::SourceLabel,
];

fn channel(rng: &mut fastrand::Rng, i: usize, mix: Mix) -> Channel {
    let mut blobs: Blobs = Blobs::new();
    if !matches!(mix, Mix::None) {
        for field in SHORT_FIELDS.iter().take(rng.usize(2..=4)) {
            blobs.set(*field, &"x".repeat(rng.usize(20..=200))).unwrap();
        }
    }
    if matches!(mix, Mix::ShortAndResume) && i.is_multiple_of(50) {
        blobs
            .set(BlobField::ListingResume, &"r".repeat(100 * 1024))
            .unwrap();
    }
    Channel {
        rec: Record::default(),
        blobs,
    }
}

/// Net bytes a map of *n* entries holds, and the store's estimate.
fn measure(n: usize, mix: Mix) -> (i64, u64) {
    let mut rng: fastrand::Rng = fastrand::Rng::with_seed(n as u64);
    let before: i64 = net();
    let mut map: DeltaMap = DeltaMap::new();
    let mut estimate: u64 = 0;
    for i in 0..n {
        let c: Channel = channel(&mut rng, i, mix);
        estimate += channel_bytes(&c);
        map.insert(ChannelId(i as u128 * 7_919 + 1), c);
    }
    let held: i64 = net() - before;
    drop(map);
    (held, estimate)
}

#[test]
#[ignore]
fn entry_overhead() {
    println!("entries  mix             measured/entry  estimate/entry  ratio");
    let mut worst: f64 = f64::MAX;
    let mut best: f64 = 0.0;
    for n in [4_000usize, 40_000, 400_000] {
        for mix in [Mix::None, Mix::Short, Mix::ShortAndResume] {
            let (held, estimate) = measure(n, mix);
            let ratio: f64 = estimate as f64 / held as f64;
            println!(
                "{n:>7}  {:<14}  {:>14.1}  {:>14.1}  {ratio:.3}",
                format!("{mix:?}"),
                held as f64 / n as f64,
                estimate as f64 / n as f64,
            );
            worst = worst.min(ratio);
            best = best.max(ratio);
            if matches!(mix, Mix::None) && n == 400_000 {
                println!("node_entry_bytes={:.1}", held as f64 / n as f64);
            }
        }
    }
    println!("estimate/measured: min {worst:.3} max {best:.3}");
    assert!(worst >= 1.0, "the estimate is below the real bytes");
    assert!(best <= 1.25, "the estimate is more than 25% high");
}

fn p99(mut samples: Vec<u64>) -> u64 {
    samples.sort_unstable();
    samples[samples.len() * 99 / 100]
}

/// p99 nanoseconds of `get` and `insert` on 256 maps of `per_map`
/// entries, optionally with a clone of every map held.
fn latencies<M>(
    per_map: usize,
    hold: bool,
    new: impl Fn() -> M,
    get: impl Fn(&M, ChannelId) -> bool,
    insert: impl Fn(&mut M, ChannelId, Channel),
) -> (u64, u64)
where
    M: Clone,
{
    let mut runs: Vec<(u64, u64)> = (0..3)
        .map(|_| latencies_once(per_map, hold, &new, &get, &insert))
        .collect();
    let mut gets: Vec<u64> = runs.iter().map(|r| r.0).collect();
    gets.sort_unstable();
    runs.sort_unstable_by_key(|r| r.1);
    (gets[1], runs[1].1)
}

fn latencies_once<M>(
    per_map: usize,
    hold: bool,
    new: impl Fn() -> M,
    get: impl Fn(&M, ChannelId) -> bool,
    insert: impl Fn(&mut M, ChannelId, Channel),
) -> (u64, u64)
where
    M: Clone,
{
    let mut maps: Vec<M> = (0..256).map(|_| new()).collect();
    for (p, map) in maps.iter_mut().enumerate() {
        for i in 0..per_map {
            let id: ChannelId = ChannelId((i * 256 + p) as u128);
            insert(map, id, Channel {
                rec: Record::default(),
                blobs: Blobs::new(),
            });
        }
    }
    let mut rng: fastrand::Rng = fastrand::Rng::with_seed(3);
    let ops: usize = 200_000;
    let mut gets: Vec<u64> = Vec::with_capacity(ops);
    for _ in 0..ops {
        let p: usize = rng.usize(0..256);
        let id: ChannelId =
            ChannelId((rng.usize(0..per_map) * 256 + p) as u128);
        let started: Instant = Instant::now();
        let found: bool = get(&maps[p], id);
        gets.push(started.elapsed().as_nanos() as u64);
        assert!(found);
    }
    let mut held: Vec<M> = Vec::new();
    let mut inserts: Vec<u64> = Vec::with_capacity(ops);
    for round in 0..ops {
        if hold && round % 1_000 == 0 {
            held = maps.clone();
        }
        let p: usize = rng.usize(0..256);
        let id: ChannelId =
            ChannelId((rng.usize(0..per_map) * 256 + p) as u128);
        let c: Channel = Channel {
            rec: Record::default(),
            blobs: Blobs::new(),
        };
        let started: Instant = Instant::now();
        insert(&mut maps[p], id, c);
        inserts.push(started.elapsed().as_nanos() as u64);
    }
    drop(held);
    (p99(gets), p99(inserts))
}

#[test]
#[ignore]
fn get_insert_latency() {
    // 10 M entries over 256 partitions; each figure is the median of
    // three runs, since a single p99 of ~1 µs operations is noisy.
    let per_map: usize = 10_000_000 / 256;
    println!("map       held  get_p99_ns  insert_p99_ns");
    let mut results: Vec<(&str, bool, u64, u64)> = Vec::new();
    // A held BTreeMap clone is a deep copy of every map, which is the
    // cost this change removes; only OrdMap is measured with one.
    let (g, i) = latencies(
        per_map,
        false,
        BTreeMap::<ChannelId, Channel>::new,
        |m, id| m.contains_key(&id),
        |m, id, c| {
            m.insert(id, c);
        },
    );
    results.push(("BTreeMap", false, g, i));
    for hold in [false, true] {
        let (g, i) = latencies(
            per_map,
            hold,
            DeltaMap::new,
            |m, id| m.contains_key(&id),
            |m, id, c| {
                m.insert(id, c);
            },
        );
        results.push(("OrdMap", hold, g, i));
    }
    for (name, hold, g, i) in &results {
        println!("{name:<8}  {hold:<5} {g:>10}  {i:>13}");
    }
    // Without a held clone, OrdMap must stay within 30% of BTreeMap.
    let btree = results.iter().find(|r| r.0 == "BTreeMap" && !r.1).unwrap();
    let ord = results.iter().find(|r| r.0 == "OrdMap" && !r.1).unwrap();
    assert!(ord.2 as f64 <= 1.3 * btree.2 as f64, "get p99 {ord:?}");
    assert!(ord.3 as f64 <= 1.3 * btree.3 as f64, "insert p99 {ord:?}");
}
