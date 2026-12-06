//! Shared storage and connection primitives for the backlog servers.
//!
//! This crate holds what the video `backlog-server` and the channel
//! server have in common: the on-disk file header, filesystem helpers,
//! write pacing, the RESP codec, WAL segment framing, snapshot linking,
//! process metrics and the connection layer. Queue-specific records
//! and command dispatch stay in the server crates.

pub mod conn;
pub mod fileformat;
pub mod fsutil;
pub mod metrics;
pub mod pacing;
pub mod resp;
pub mod snapshot;
pub mod walseg;
