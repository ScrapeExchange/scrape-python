//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), the fixed record (`record`), the variable blob fields
//! (`blobs`), the partition counters (`counts`), the base generation
//! files and their sparse index (`base`), and (in later tasks) the
//! WAL, store, schedule, leases and the RESP command layer.

pub mod base;
pub mod blobs;
pub mod counts;
pub mod id;
pub mod record;
pub mod wal;
