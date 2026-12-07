//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), the fixed record (`record`), the variable blob fields
//! (`blobs`), the partition counters (`counts`), the base generation
//! files and their sparse index (`base`), the change log (`wal`), the
//! store manifest (`manifest`), the store itself (`store`), the
//! one-partition merge (`merge`), the near-heap/hour-file schedule
//! (`schedule`), the durable leases (`leases`) and the RESP command
//! layer (`commands`, with the tier and progress commands in
//! `ops_tier`).

pub mod app;
pub mod backpressure;
pub mod base;
pub mod blobs;
pub mod commands;
pub mod counts;
pub mod id;
pub mod leases;
pub mod manifest;
pub mod merge;
pub mod ops_terminal;
pub mod ops_tier;
pub mod owner;
pub mod record;
pub mod scan;
pub mod schedule;
pub mod store;
pub mod wal;

pub use app::{ChannelApp, spawn_owner};
pub use backpressure::{Admission, Caps, CommandKind, admit, over_soft};
pub use commands::{EnqueueMode, Reply, Request, SourceSpec};
pub use leases::{LeaseToken, Leases, requeue_expired};
pub use ops_tier::UpdateTierArgs;
pub use owner::{DEFAULT_LEASE_SECONDS, Owner, OwnerConfig};
pub use scan::{Cursor, MetaField, ScanJob, ScanOutcome, glob_match};
pub use schedule::{NEAR_HEAP_CAP, Schedule, ScheduleConfig};

pub use store::{
    Channel, MergeDone, MergeJob, ScanView, Store, StoreConfig, StoreError,
};
