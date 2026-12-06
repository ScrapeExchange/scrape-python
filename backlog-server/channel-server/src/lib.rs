//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), and (in later tasks) the record, blobs, WAL, store,
//! schedule, leases and the RESP command layer.

pub mod id;
pub mod record;
