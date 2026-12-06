//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), the fixed record (`record`), the variable blob fields
//! (`blobs`), the partition counters (`counts`), the base generation
//! files and their sparse index (`base`), the change log (`wal`), the
//! store manifest (`manifest`), the store itself (`store`) and the
//! the one-partition merge (`merge`) and the near-heap/hour-file
//! schedule (`schedule`). Leases and the RESP command layer arrive in
//! later tasks.

pub mod base;
pub mod blobs;
pub mod counts;
pub mod id;
pub mod manifest;
pub mod merge;
pub mod record;
pub mod schedule;
pub mod store;
pub mod wal;

pub use schedule::{NEAR_HEAP_CAP, Schedule, ScheduleConfig};

pub use store::{Channel, MergeDone, MergeJob, Store, StoreConfig, StoreError};
