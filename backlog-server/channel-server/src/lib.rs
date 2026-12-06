//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), the fixed record (`record`), the variable blob fields
//! (`blobs`), the partition counters (`counts`), the base generation
//! files and their sparse index (`base`), the change log (`wal`), the
//! store manifest (`manifest`), the store itself (`store`) and the
//! one-partition merge (`merge`). The schedule, leases and the RESP
//! command layer arrive in later tasks.

pub mod base;
pub mod blobs;
pub mod counts;
pub mod id;
pub mod manifest;
pub mod merge;
pub mod record;
pub mod store;
pub mod wal;

pub use store::{Channel, MergeDone, MergeJob, Store, StoreConfig, StoreError};
