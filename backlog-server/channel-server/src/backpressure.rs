//! Back-pressure admission: which commands may run at a given store
//! fill (P9).
//!
//! The store has a soft and a hard cap on the delta's memory use and on
//! the WAL size. Admission is decided from the store's *current* fill
//! before a command runs, so a command that pushes the fill past a cap
//! still completes and the next one is refused:
//!
//! - below the hard cap every command is accepted;
//! - at the hard cap new work ([`CommandKind::NewWork`]) and
//!   [`CommandKind::Pop`] are refused, commands that finish a popped
//!   channel ([`CommandKind::Finish`]) run from the reserve, and reads
//!   keep working;
//! - once the reserve is used up every write is refused and reads keep
//!   working.
//!
//! The soft caps do not affect admission; [`over_soft`] lets the merge
//! scheduler (Task 17) run merges continuously past them. Admin
//! commands (snapshots and imports) write generation files directly,
//! never the delta or the WAL, so they are admitted at any fill.

use crate::commands::Request;

/// What a command does to the store. Every [`Request`] maps to exactly
/// one kind; Admin exists for the Task 18 snapshot and import
/// commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandKind {
    /// Commands that add work: `ENQUEUE`, `PROMOTE`, `FORCE`.
    NewWork,
    /// `POP`.
    Pop,
    /// Commands that finish or reschedule a popped channel.
    Finish,
    /// Commands that only read.
    Read,
    /// Snapshot and import commands.
    Admin,
}

/// The admission decision for one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// Run it: below the hard cap, or a read, or an admin command.
    Accept,
    /// Run it from the reserved quota because the store is full.
    Reserve,
    /// Refuse it: the store is full and the reserve is gone.
    Refuse,
}

const GIB: u64 = 1024 * 1024 * 1024;

/// Default delta hard cap: 2 GiB.
pub const DEFAULT_DELTA_HARD_BYTES: u64 = 2 * GIB;
/// Default WAL hard cap: 4 GiB.
pub const DEFAULT_WAL_HARD_BYTES: u64 = 4 * GIB;
/// Default reserved quota as a fraction of each cap.
pub const DEFAULT_RESERVE_FRACTION: f64 = 0.1;
/// Default POP retry-after at the cap, in seconds.
pub const DEFAULT_RETRY_AFTER_SECONDS: u32 = 30;

/// The back-pressure caps and the reserved quota.
///
/// A store is *full* at `delta_hard` or `wal_hard`; the reserve is used
/// up at each hard cap times `1 + reserve_fraction`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Caps {
    /// Delta fill at which merges run continuously; admission ignores
    /// it.
    pub delta_soft: u64,
    /// Delta fill at which the store is full.
    pub delta_hard: u64,
    /// WAL size at which merges run continuously; admission ignores
    /// it.
    pub wal_soft: u64,
    /// WAL size at which the store is full.
    pub wal_hard: u64,
    /// The reserved quota as a fraction of each hard cap.
    pub reserve_fraction: f64,
    /// The retry-after a refused POP replies with.
    pub retry_after_seconds: u32,
}

impl Default for Caps {
    fn default() -> Caps {
        Caps {
            delta_soft: DEFAULT_DELTA_HARD_BYTES / 2,
            delta_hard: DEFAULT_DELTA_HARD_BYTES,
            wal_soft: DEFAULT_WAL_HARD_BYTES / 2,
            wal_hard: DEFAULT_WAL_HARD_BYTES,
            reserve_fraction: DEFAULT_RESERVE_FRACTION,
            retry_after_seconds: DEFAULT_RETRY_AFTER_SECONDS,
        }
    }
}

/// The fill at which the reserve is used up for one hard cap.
fn reserve_limit(hard: u64, fraction: f64) -> u64 {
    let extra: u64 = (hard as f64 * fraction.max(0.0)) as u64;
    hard.saturating_add(extra)
}

/// Whether the store is past either soft cap.
pub fn over_soft(delta_bytes: u64, wal_bytes: u64, caps: &Caps) -> bool {
    delta_bytes >= caps.delta_soft || wal_bytes >= caps.wal_soft
}

/// Decide whether one command may run from the store's current fill.
pub fn admit(
    kind: CommandKind,
    delta_bytes: u64,
    wal_bytes: u64,
    caps: &Caps,
) -> Admission {
    let full: bool =
        delta_bytes >= caps.delta_hard || wal_bytes >= caps.wal_hard;
    if !full {
        return Admission::Accept;
    }
    let reserve_gone: bool = delta_bytes
        >= reserve_limit(caps.delta_hard, caps.reserve_fraction)
        || wal_bytes >= reserve_limit(caps.wal_hard, caps.reserve_fraction);
    match kind {
        CommandKind::Read | CommandKind::Admin => Admission::Accept,
        _ if reserve_gone => Admission::Refuse,
        CommandKind::Finish => Admission::Reserve,
        CommandKind::NewWork | CommandKind::Pop => Admission::Refuse,
    }
}

impl Request {
    /// The back-pressure kind of this command. The match is exhaustive
    /// on purpose: a new command cannot be added without a kind.
    pub fn kind(&self) -> CommandKind {
        match self {
            Request::Enqueue { .. }
            | Request::Promote { .. }
            | Request::Force { .. } => CommandKind::NewWork,
            Request::Pop { .. } => CommandKind::Pop,
            Request::Release { .. }
            | Request::Touch { .. }
            | Request::SetMeta { .. }
            | Request::DelMeta { .. }
            | Request::UpdateTier(_)
            | Request::Progress { .. }
            | Request::RetryMissing { .. }
            | Request::Backoff { .. }
            | Request::Mark { .. }
            | Request::Unmark { .. }
            | Request::ClearForce { .. }
            | Request::MarkPartial { .. }
            | Request::MarkSoft { .. }
            | Request::ReapSoft
            | Request::NotFoundConfirmed { .. }
            | Request::UpdateParked { .. } => CommandKind::Finish,
            Request::GetMeta { .. }
            | Request::GetState { .. }
            | Request::MGetMeta { .. }
            | Request::Counts
            | Request::Info
            | Request::SchedStats
            | Request::IterState { .. }
            | Request::TopState { .. }
            | Request::SearchMeta { .. } => CommandKind::Read,
            Request::Snapshot
            | Request::ImportBegin
            | Request::ImportBatch { .. }
            | Request::ImportEnd
            | Request::ImportAbort => CommandKind::Admin,
        }
    }
}

#[cfg(test)]
#[path = "backpressure_tests.rs"]
mod tests;
