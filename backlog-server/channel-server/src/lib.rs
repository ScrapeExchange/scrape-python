//! Channel state server: disk-backed channel scrape state.
//!
//! The crate is split into the channel ID codec and partition hash
//! (`id`), the fixed record (`record`), the variable blob fields
//! (`blobs`), the partition counters (`counts`), the base generation
//! files and their sparse index (`base`), the change log (`wal`), the
//! store manifest (`manifest`), the store itself (`store`), the
//! one-partition merge (`merge`), the near-heap/hour-file schedule
//! (`schedule`), the durable leases (`leases`), the RESP command
//! layer (`commands`, with the tier and progress commands in
//! `ops_tier`), and the server process (`config`, `metrics`,
//! `server`) built on the owner loop in `app`.

pub mod app;
pub mod backpressure;
pub mod base;
pub mod blobs;
pub mod commands;
pub mod config;
pub mod counts;
pub mod id;
pub mod import;
pub mod leases;
pub mod manifest;
pub mod memstats;
pub mod merge;
pub mod metrics;
pub mod ops_terminal;
pub mod ops_tier;
pub mod owner;
pub mod record;
pub mod scan;
pub mod schedule;
pub mod server;
pub mod snapshot;
pub mod store;
pub mod wal;

pub use app::{
    ChannelApp, OwnerRuntime, OwnerTask, spawn_owner, spawn_owner_with,
};
pub use backpressure::{Admission, Caps, CommandKind, admit, over_soft};
pub use commands::{EnqueueMode, Reply, Request, SourceSpec};
pub use config::ServeConfig;
pub use leases::{LeaseToken, Leases, requeue_expired};
pub use ops_tier::UpdateTierArgs;
pub use owner::{DEFAULT_LEASE_SECONDS, Owner, OwnerConfig};
pub use scan::{Cursor, MetaField, ScanJob, ScanOutcome, glob_match};
pub use schedule::{NEAR_HEAP_CAP, Schedule, ScheduleConfig};

pub use store::{
    Channel, MergeDone, MergeJob, ScanView, Store, StoreConfig, StoreError,
    SyncMode,
};

/// Items the cost measurements in `tests/delta_cost.rs` build on.
#[doc(hidden)]
pub use store::{DeltaMap, channel_bytes};
