//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), the fixed record (`record`), the variable blob fields
//! (`blobs`), and (in later tasks) the WAL, store, schedule, leases
//! and the RESP command layer.

pub mod blobs;
pub mod id;
pub mod record;
pub mod wal;
