//! Fixed per-channel record, layout version 1.
//!
//! Every channel has one 112-byte record. The fields are packed
//! little-endian in the order of [`Record`], zero-padded to
//! [`RECORD_LEN`]. Integers are unsigned; timestamps are Unix seconds
//! and `0` means "unset" unless a field is documented otherwise.
//! Optional counts use [`Opt32`]/[`Opt64`], whose sentinel values are
//! `u32::MAX`/`u64::MAX`.
//!
//! The wire names of the enums are the values the Python queue
//! (`scrape_exchange/channel_scrape_queue.py`) and its callers write
//! into the channel meta hash. Sources:
//!
//! - [`State`][]: `ChannelState` (line 640) and
//!   `ChannelState.terminal_states()` (line 658).
//! - [`Source`][]: the `source=` arguments of `enqueue_scheduled`,
//!   `enqueue_new` and `enqueue_unresolved`: `cli`
//!   (`tools/yt_channel_queue.py:248`), `migration` (line 1334),
//!   `rss_backfill` (line 327), `reconcile` (line 394),
//!   `priority_directory` (`tools/yt_channel_scrape.py:1370`),
//!   `discovered_link` (line 2255), `channel_redirect` (line 2548),
//!   `channel` (`scrape_exchange/youtube/channel_video_refresh.py:380`),
//!   `discovered_popular` (`tools/yt_discover_search.py:629`) and
//!   `rss_discover`. `Unknown` is the sentinel for an absent source;
//!   open-ended labels (`3rdparty:<source>` from the import tool, a
//!   custom `DISCOVER_SOURCE`) are stored as `Other`, with the label
//!   text kept as a blob (Task 6).
//! - [`ForceMode`][]: `'default' | 'full' | 'metadata'`
//!   (`channel_scrape_queue.py:2016`); `default` means "no force
//!   fields", which the Python code expresses by deleting them.
//! - [`ForceSource`][]: `cli` (`channel_scrape_queue.py:2013`),
//!   `missing_subscriber_count` (the Lua scripts at lines 178 and
//!   1656) and `scrape_upload_corrupt_channel_file`
//!   (`tools/scrape_upload.py:849`).
//! - [`ErrorCode`][]: the fixed `last_error` messages the channel code
//!   writes: `invalid_channel_handle`
//!   (`tools/yt_channel_scrape.py:1846`), `InnerTube returned no id`
//!   (line 1910), the `no handle in creator_map` prefix
//!   (`scrape_exchange/channel_queue_reconcile.py:84`) and the
//!   generated `channel classified as <state>` (line 2914). Free-form
//!   `str(exc)` text stays in the `last_error` blob.
//! - [`ReconcileReason`][]: the `reconcile_reason` values written by
//!   `scrape_exchange/channel_queue_reconcile.py`: lines 1757, 1796
//!   and 2047.
//! - [`ListingStatus`][]: `LISTING_STATUSES`
//!   (`channel_scrape_queue.py:48`), recounted by
//!   `_RECOUNT_LISTING_LUA` (lines 60-101).
//!
//! The channel meta fields that are not fixed values are blobs and
//! live in [`BLOB_FIELDS`] (Task 6), not in [`FIELD_MAP`]:
//! `listing_resume`, `channel_title`, `name`, `handle`,
//! `channel_handle`, `redirected_to`, `moved_to`, `note`,
//! `last_error` and `last_partial_error`.
//!
//! `resolve_attempts` is also written to a meta hash
//! (`tools/yt_channel_scrape.py:1877`), but only for `h:` handle
//! members, which the design keeps in Redis; it has no record field.

use std::cmp::Ordering;

/// Length of one fixed record in bytes.
pub const RECORD_LEN: usize = 112;
/// Version of the record layout, stored in each partition header.
pub const RECORD_LAYOUT_VERSION: u16 = 1;

/// Fields of the read view that only the state commands may change.
pub const RESERVED_FIELDS: &[&str] = &["state", "tier", "next_due"];
/// Fields derived from other data and never stored.
pub const DERIVED_FIELDS: &[&str] = &["listing_bucket", "channel_id"];
/// Free-text fields stored in the per-channel blob part (Task 6).
pub const BLOB_FIELDS: &[&str] = &[
    "listing_resume",
    "channel_title",
    "name",
    "handle",
    "channel_handle",
    "redirected_to",
    "moved_to",
    "note",
    "last_error",
    "last_partial_error",
];

/// A Python channel state.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum State {
    PendingResolution = 0,
    Scheduled = 1,
    NotFound = 2,
    InvalidHandle = 3,
    InconsistentIdentity = 4,
    Terminated = 5,
    Unresolved = 6,
    Removed = 7,
    SoftUnavailable = 8,
    HardUnavailable = 9,
    Topic = 10,
    NoVideos = 11,
    LowSubs = 12,
    Moved = 13,
}

impl State {
    /// Every state, in discriminant order. Handy for metrics and
    /// exhaustive reporting.
    pub const STATES: [State; 14] = [
        State::PendingResolution,
        State::Scheduled,
        State::NotFound,
        State::InvalidHandle,
        State::InconsistentIdentity,
        State::Terminated,
        State::Unresolved,
        State::Removed,
        State::SoftUnavailable,
        State::HardUnavailable,
        State::Topic,
        State::NoVideos,
        State::LowSubs,
        State::Moved,
    ];

    /// The state for a Python `ChannelState` wire name.
    pub fn from_name(name: &str) -> Option<State> {
        Some(match name {
            "pending_resolution" => State::PendingResolution,
            "scheduled" => State::Scheduled,
            "not_found" => State::NotFound,
            "invalid_handle" => State::InvalidHandle,
            "inconsistent_identity" => State::InconsistentIdentity,
            "terminated" => State::Terminated,
            "unresolved" => State::Unresolved,
            "removed" => State::Removed,
            "soft_unavailable" => State::SoftUnavailable,
            "hard_unavailable" => State::HardUnavailable,
            "topic" => State::Topic,
            "no_videos" => State::NoVideos,
            "low_subs" => State::LowSubs,
            "moved" => State::Moved,
            _ => return None,
        })
    }

    /// The Python `ChannelState` wire name.
    pub fn name(self) -> &'static str {
        match self {
            State::PendingResolution => "pending_resolution",
            State::Scheduled => "scheduled",
            State::NotFound => "not_found",
            State::InvalidHandle => "invalid_handle",
            State::InconsistentIdentity => "inconsistent_identity",
            State::Terminated => "terminated",
            State::Unresolved => "unresolved",
            State::Removed => "removed",
            State::SoftUnavailable => "soft_unavailable",
            State::HardUnavailable => "hard_unavailable",
            State::Topic => "topic",
            State::NoVideos => "no_videos",
            State::LowSubs => "low_subs",
            State::Moved => "moved",
        }
    }

    /// Whether the state is terminal, the same set as
    /// `ChannelState.terminal_states()`.
    pub fn is_terminal(self) -> bool {
        !matches!(self, State::PendingResolution | State::Scheduled)
    }

    fn from_u8(value: u8) -> State {
        match value {
            0 => State::PendingResolution,
            1 => State::Scheduled,
            2 => State::NotFound,
            3 => State::InvalidHandle,
            4 => State::InconsistentIdentity,
            5 => State::Terminated,
            6 => State::Unresolved,
            7 => State::Removed,
            8 => State::SoftUnavailable,
            9 => State::HardUnavailable,
            10 => State::Topic,
            11 => State::NoVideos,
            12 => State::LowSubs,
            13 => State::Moved,
            _ => State::PendingResolution,
        }
    }
}

/// Defines a `#[repr(u8)]` enum with a Python wire name per variant.
macro_rules! wire_enum {
    ($(#[$meta:meta])* $name:ident, $default:ident {
        $($variant:ident = $value:literal => $wire:literal),+ $(,)?
    }) => {
        $(#[$meta])*
        #[repr(u8)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name {
            $($variant = $value),+
        }

        impl $name {
            /// The value for a Python wire name.
            pub fn from_name(name: &str) -> Option<Self> {
                match name {
                    $($wire => Some(Self::$variant),)+
                    _ => None,
                }
            }

            /// The Python wire name.
            pub fn name(self) -> &'static str {
                match self {
                    $(Self::$variant => $wire),+
                }
            }

            #[allow(dead_code)]
            fn from_u8(value: u8) -> Self {
                match value {
                    $($value => Self::$variant,)+
                    _ => Self::$default,
                }
            }
        }
    };
}

wire_enum!(Source, Unknown {
    Unknown = 0 => "unknown",
    Cli = 1 => "cli",
    Migration = 2 => "migration",
    Rss = 3 => "rss",
    RssBackfill = 4 => "rss_backfill",
    RssDiscover = 5 => "rss_discover",
    Reconcile = 6 => "reconcile",
    Channel = 7 => "channel",
    PriorityDirectory = 8 => "priority_directory",
    DiscoveredPopular = 9 => "discovered_popular",
    DiscoveredLink = 10 => "discovered_link",
    ChannelRedirect = 11 => "channel_redirect",
    // An open-ended label (`3rdparty:kaggle:<slug>`, a custom
    // `DISCOVER_SOURCE`, ...). The record keeps only this code; the
    // label text itself is kept as a blob (Task 6).
    Other = 255 => "other",
});

wire_enum!(ForceMode, Default {
    Default = 0 => "default",
    Full = 1 => "full",
    Metadata = 2 => "metadata",
});

wire_enum!(ForceSource, Unknown {
    Unknown = 0 => "unknown",
    Cli = 1 => "cli",
    MissingSubscriberCount = 2 => "missing_subscriber_count",
    ScrapeUploadCorruptChannelFile = 3 => "scrape_upload_corrupt_channel_file",
});

wire_enum!(ErrorCode, Unknown {
    Unknown = 0 => "unknown",
    InvalidChannelHandle = 1 => "invalid_channel_handle",
    NoChannelId = 2 => "no_channel_id",
    NoCreatorHandle = 3 => "no_handle_in_creator_map",
    ChannelClassified = 4 => "channel_classified",
});

wire_enum!(ReconcileReason, Unknown {
    Unknown = 0 => "unknown",
    RssCreatorMissingChannelState = 1 => "rss_creator_missing_channel_state",
    CreatorMapMissingChannelState = 2 => "creator_map_missing_channel_state",
    MetaScheduledMissingZset = 3 => "meta_scheduled_missing_zset",
});

wire_enum!(ListingStatus, NeverScraped {
    Complete = 0 => "complete",
    Partial = 1 => "partial",
    PreTracking = 2 => "pre_tracking",
    NeverScraped = 3 => "never_scraped",
});

// Listing buckets are keys of the partition counters' `BTreeMap`, so
// the status needs a total order; the variant value gives it.
impl PartialOrd for ListingStatus {
    fn partial_cmp(&self, other: &ListingStatus) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ListingStatus {
    fn cmp(&self, other: &ListingStatus) -> Ordering {
        (*self as u8).cmp(&(*other as u8))
    }
}

/// Bits of [`Record::flags`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Flags(pub u8);

impl Flags {
    /// The channel was classified as a topic channel.
    pub const TOPIC: Flags = Flags(1 << 0);
    /// YouTube does not publish the channel's subscriber count.
    pub const SUBS_NOT_PUBLIC: Flags = Flags(1 << 1);
    /// `successful_scrapes` exists (`awaiting_first_full_scrape`).
    pub const PROGRESS_TRACKED: Flags = Flags(1 << 2);
    /// The channel has a blob entry.
    pub const HAS_BLOBS: Flags = Flags(1 << 3);
    /// `next_due` is valid and the channel is queued.
    pub const HAS_NEXT_DUE: Flags = Flags(1 << 4);
    /// `next_full_scrape` exists.
    pub const NEXT_FULL_SET: Flags = Flags(1 << 5);

    /// Whether every bit of `other` is set.
    pub fn contains(self, other: Flags) -> bool {
        self.0 & other.0 == other.0
    }

    /// Set every bit of `other`.
    pub fn insert(&mut self, other: Flags) {
        self.0 |= other.0;
    }

    /// Clear every bit of `other`.
    pub fn remove(&mut self, other: Flags) {
        self.0 &= !other.0;
    }
}

/// A `u32` with `u32::MAX` encoding "absent".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Opt32(pub u32);

impl Opt32 {
    /// The absent sentinel.
    pub const ABSENT: Opt32 = Opt32(u32::MAX);

    /// The value, or `None` when absent.
    pub fn get(self) -> Option<u32> {
        (self.0 != u32::MAX).then_some(self.0)
    }

    /// Encode an optional value.
    pub fn from_option(value: Option<u32>) -> Opt32 {
        match value {
            Some(value) => Opt32(value),
            None => Opt32::ABSENT,
        }
    }
}

impl Default for Opt32 {
    fn default() -> Opt32 {
        Opt32::ABSENT
    }
}

/// A `u64` with `u64::MAX` encoding "absent".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Opt64(pub u64);

impl Opt64 {
    /// The absent sentinel.
    pub const ABSENT: Opt64 = Opt64(u64::MAX);

    /// The value, or `None` when absent.
    pub fn get(self) -> Option<u64> {
        (self.0 != u64::MAX).then_some(self.0)
    }

    /// Encode an optional value.
    pub fn from_option(value: Option<u64>) -> Opt64 {
        match value {
            Some(value) => Opt64(value),
            None => Opt64::ABSENT,
        }
    }
}

impl Default for Opt64 {
    fn default() -> Opt64 {
        Opt64::ABSENT
    }
}

/// One field of [`Record`], as addressed by [`FIELD_MAP`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordField {
    State,
    Tier,
    Source,
    Flag(Flags),
    SchedSeq,
    NextDue,
    Created,
    StateChanged,
    LastAttempt,
    NextFullScrape,
    VideoIdsEnumerated,
    LastNotFound,
    NextRetry,
    LastSubMissing,
    ForceRequested,
    CheckedAt,
    Reconciled,
    MetaSubs,
    MetaVideos,
    MetaViews,
    ParkedSubs,
    ParkedVideos,
    ParkedViews,
    SuccessfulScrapes,
    UnavailableAttempts,
    NotFoundAttempts,
    PartialAttempts,
    MissingSubAttempts,
    RetriesDone,
    ForceMode,
    ForceSource,
    ErrorCode,
    ReconcileReason,
}

/// Python channel meta field → record field. Blob fields are not in
/// this map (see [`BLOB_FIELDS`]); `state`, `tier` and `next_due` are
/// reserved ([`RESERVED_FIELDS`]) and `listing_bucket`/`channel_id`
/// are derived ([`DERIVED_FIELDS`]).
pub const FIELD_MAP: &[(&str, RecordField)] = &[
    ("source", RecordField::Source),
    ("created_at", RecordField::Created),
    ("successful_scrapes", RecordField::SuccessfulScrapes),
    ("next_full_scrape", RecordField::NextFullScrape),
    ("last_attempt_at", RecordField::LastAttempt),
    ("unavailable_attempts", RecordField::UnavailableAttempts),
    ("partial_attempts", RecordField::PartialAttempts),
    (
        "missing_subscriber_attempts",
        RecordField::MissingSubAttempts,
    ),
    (
        "subscriber_count_not_public",
        RecordField::Flag(Flags::SUBS_NOT_PUBLIC),
    ),
    ("topic", RecordField::Flag(Flags::TOPIC)),
    ("subscriber_count", RecordField::MetaSubs),
    ("video_count", RecordField::MetaVideos),
    ("view_count", RecordField::MetaViews),
    ("parked_subscriber_count", RecordField::ParkedSubs),
    ("parked_video_count", RecordField::ParkedVideos),
    ("parked_view_count", RecordField::ParkedViews),
    (
        "last_subscriber_count_missing_at",
        RecordField::LastSubMissing,
    ),
    ("force_rescrape_mode", RecordField::ForceMode),
    ("force_requested_at", RecordField::ForceRequested),
    ("force_source", RecordField::ForceSource),
    ("not_found_attempts", RecordField::NotFoundAttempts),
    ("last_not_found_at", RecordField::LastNotFound),
    ("next_retry_at", RecordField::NextRetry),
    ("retries_done", RecordField::RetriesDone),
    ("video_ids_enumerated_at", RecordField::VideoIdsEnumerated),
    ("ts", RecordField::StateChanged),
    ("checked_at", RecordField::CheckedAt),
    ("reconciled_at", RecordField::Reconciled),
    ("error_code", RecordField::ErrorCode),
    ("reconcile_reason", RecordField::ReconcileReason),
];

/// Why a field cannot be set or cleared.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FieldError {
    /// The field is owned by the state commands.
    #[error("reserved field")]
    Reserved,
    /// The field is computed from other data.
    #[error("derived field")]
    Derived,
    /// The field has no record mapping.
    #[error("unknown field")]
    Unknown,
    /// The value does not parse for this field.
    #[error("invalid value")]
    Invalid,
}

// Offsets are fixed by the layout version. Do not reorder.
const OFF_FLAGS: usize = 3;
const OFF_SCHED_SEQ: usize = 4;
const OFF_NEXT_DUE: usize = 8;
const OFF_CREATED: usize = 12;
const OFF_STATE_CHANGED: usize = 16;
const OFF_LAST_ATTEMPT: usize = 20;
const OFF_NEXT_FULL: usize = 24;
const OFF_VIDEO_IDS: usize = 28;
const OFF_LAST_NOT_FOUND: usize = 32;
const OFF_NEXT_RETRY: usize = 36;
const OFF_LAST_SUB_MISSING: usize = 40;
const OFF_FORCE_REQUESTED: usize = 44;
const OFF_CHECKED_AT: usize = 48;
const OFF_RECONCILED: usize = 52;
const OFF_META_SUBS: usize = 56;
const OFF_META_VIDEOS: usize = 60;
const OFF_META_VIEWS: usize = 64;
const OFF_PARKED_SUBS: usize = 72;
const OFF_PARKED_VIDEOS: usize = 76;
const OFF_PARKED_VIEWS: usize = 80;
const OFF_SUCCESSFUL: usize = 88;
const OFF_UNAVAILABLE: usize = 90;
const OFF_NOT_FOUND: usize = 91;
const OFF_PARTIAL: usize = 92;
const OFF_MISSING_SUB: usize = 93;
const OFF_RETRIES_DONE: usize = 94;
const OFF_FORCE_MODE: usize = 95;
const OFF_FORCE_SOURCE: usize = 96;
const OFF_ERROR_CODE: usize = 97;
const OFF_RECONCILE: usize = 98;
/// Bytes the layout actually uses; the rest of [`RECORD_LEN`] is
/// zero padding.
const PACKED_LEN: usize = OFF_RECONCILE + 1;
const _: () = assert!(PACKED_LEN <= RECORD_LEN);

/// The fixed part of a channel's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Record {
    pub state: State,
    pub tier: u8,
    pub source: Source,
    pub flags: Flags,
    pub sched_seq: u32,
    pub next_due: u32,
    pub created: u32,
    pub state_changed: u32,
    pub last_attempt: u32,
    pub next_full_scrape: u32,
    pub video_ids_enumerated: u32,
    pub last_not_found: u32,
    pub next_retry: u32,
    pub last_sub_missing: u32,
    pub force_requested: u32,
    pub checked_at: u32,
    pub reconciled: u32,
    pub meta_subs: Opt32,
    pub meta_videos: Opt32,
    pub meta_views: Opt64,
    pub parked_subs: Opt32,
    pub parked_videos: Opt32,
    pub parked_views: Opt64,
    pub successful_scrapes: u16,
    pub unavailable_attempts: u8,
    pub not_found_attempts: u8,
    pub partial_attempts: u8,
    pub missing_sub_attempts: u8,
    pub retries_done: u8,
    pub force_mode: ForceMode,
    pub force_source: ForceSource,
    pub error_code: ErrorCode,
    pub reconcile_reason: ReconcileReason,
}

impl Default for Record {
    fn default() -> Record {
        Record {
            state: State::PendingResolution,
            tier: 0,
            source: Source::Unknown,
            flags: Flags::default(),
            sched_seq: 0,
            next_due: 0,
            created: 0,
            state_changed: 0,
            last_attempt: 0,
            next_full_scrape: 0,
            video_ids_enumerated: 0,
            last_not_found: 0,
            next_retry: 0,
            last_sub_missing: 0,
            force_requested: 0,
            checked_at: 0,
            reconciled: 0,
            meta_subs: Opt32::ABSENT,
            meta_videos: Opt32::ABSENT,
            meta_views: Opt64::ABSENT,
            parked_subs: Opt32::ABSENT,
            parked_videos: Opt32::ABSENT,
            parked_views: Opt64::ABSENT,
            successful_scrapes: 0,
            unavailable_attempts: 0,
            not_found_attempts: 0,
            partial_attempts: 0,
            missing_sub_attempts: 0,
            retries_done: 0,
            force_mode: ForceMode::Default,
            force_source: ForceSource::Unknown,
            error_code: ErrorCode::Unknown,
            reconcile_reason: ReconcileReason::Unknown,
        }
    }
}

impl Record {
    /// Pack the record little-endian into [`RECORD_LEN`] bytes.
    pub fn encode(&self) -> [u8; RECORD_LEN] {
        let mut buf: [u8; RECORD_LEN] = [0; RECORD_LEN];
        buf[0] = self.state as u8;
        buf[1] = self.tier;
        buf[2] = self.source as u8;
        buf[OFF_FLAGS] = self.flags.0;
        put_u32(&mut buf, OFF_SCHED_SEQ, self.sched_seq);
        put_u32(&mut buf, OFF_NEXT_DUE, self.next_due);
        put_u32(&mut buf, OFF_CREATED, self.created);
        put_u32(&mut buf, OFF_STATE_CHANGED, self.state_changed);
        put_u32(&mut buf, OFF_LAST_ATTEMPT, self.last_attempt);
        put_u32(&mut buf, OFF_NEXT_FULL, self.next_full_scrape);
        put_u32(&mut buf, OFF_VIDEO_IDS, self.video_ids_enumerated);
        put_u32(&mut buf, OFF_LAST_NOT_FOUND, self.last_not_found);
        put_u32(&mut buf, OFF_NEXT_RETRY, self.next_retry);
        put_u32(&mut buf, OFF_LAST_SUB_MISSING, self.last_sub_missing);
        put_u32(&mut buf, OFF_FORCE_REQUESTED, self.force_requested);
        put_u32(&mut buf, OFF_CHECKED_AT, self.checked_at);
        put_u32(&mut buf, OFF_RECONCILED, self.reconciled);
        put_u32(&mut buf, OFF_META_SUBS, self.meta_subs.0);
        put_u32(&mut buf, OFF_META_VIDEOS, self.meta_videos.0);
        put_u64(&mut buf, OFF_META_VIEWS, self.meta_views.0);
        put_u32(&mut buf, OFF_PARKED_SUBS, self.parked_subs.0);
        put_u32(&mut buf, OFF_PARKED_VIDEOS, self.parked_videos.0);
        put_u64(&mut buf, OFF_PARKED_VIEWS, self.parked_views.0);
        put_u16(&mut buf, OFF_SUCCESSFUL, self.successful_scrapes);
        buf[OFF_UNAVAILABLE] = self.unavailable_attempts;
        buf[OFF_NOT_FOUND] = self.not_found_attempts;
        buf[OFF_PARTIAL] = self.partial_attempts;
        buf[OFF_MISSING_SUB] = self.missing_sub_attempts;
        buf[OFF_RETRIES_DONE] = self.retries_done;
        buf[OFF_FORCE_MODE] = self.force_mode as u8;
        buf[OFF_FORCE_SOURCE] = self.force_source as u8;
        buf[OFF_ERROR_CODE] = self.error_code as u8;
        buf[OFF_RECONCILE] = self.reconcile_reason as u8;
        buf
    }

    /// Unpack a record. A short or zeroed buffer yields defaults for
    /// the bytes it lacks; this never panics.
    pub fn decode(bytes: &[u8]) -> Record {
        Record {
            state: State::from_u8(byte_at(bytes, 0)),
            tier: byte_at(bytes, 1),
            source: Source::from_u8(byte_at(bytes, 2)),
            flags: Flags(byte_at(bytes, OFF_FLAGS)),
            sched_seq: u32_at(bytes, OFF_SCHED_SEQ),
            next_due: u32_at(bytes, OFF_NEXT_DUE),
            created: u32_at(bytes, OFF_CREATED),
            state_changed: u32_at(bytes, OFF_STATE_CHANGED),
            last_attempt: u32_at(bytes, OFF_LAST_ATTEMPT),
            next_full_scrape: u32_at(bytes, OFF_NEXT_FULL),
            video_ids_enumerated: u32_at(bytes, OFF_VIDEO_IDS),
            last_not_found: u32_at(bytes, OFF_LAST_NOT_FOUND),
            next_retry: u32_at(bytes, OFF_NEXT_RETRY),
            last_sub_missing: u32_at(bytes, OFF_LAST_SUB_MISSING),
            force_requested: u32_at(bytes, OFF_FORCE_REQUESTED),
            checked_at: u32_at(bytes, OFF_CHECKED_AT),
            reconciled: u32_at(bytes, OFF_RECONCILED),
            meta_subs: Opt32(u32_at(bytes, OFF_META_SUBS)),
            meta_videos: Opt32(u32_at(bytes, OFF_META_VIDEOS)),
            meta_views: Opt64(u64_at(bytes, OFF_META_VIEWS)),
            parked_subs: Opt32(u32_at(bytes, OFF_PARKED_SUBS)),
            parked_videos: Opt32(u32_at(bytes, OFF_PARKED_VIDEOS)),
            parked_views: Opt64(u64_at(bytes, OFF_PARKED_VIEWS)),
            successful_scrapes: u16_at(bytes, OFF_SUCCESSFUL),
            unavailable_attempts: byte_at(bytes, OFF_UNAVAILABLE),
            not_found_attempts: byte_at(bytes, OFF_NOT_FOUND),
            partial_attempts: byte_at(bytes, OFF_PARTIAL),
            missing_sub_attempts: byte_at(bytes, OFF_MISSING_SUB),
            retries_done: byte_at(bytes, OFF_RETRIES_DONE),
            force_mode: ForceMode::from_u8(byte_at(bytes, OFF_FORCE_MODE)),
            force_source: ForceSource::from_u8(byte_at(
                bytes,
                OFF_FORCE_SOURCE,
            )),
            error_code: ErrorCode::from_u8(byte_at(bytes, OFF_ERROR_CODE)),
            reconcile_reason: ReconcileReason::from_u8(byte_at(
                bytes,
                OFF_RECONCILE,
            )),
        }
    }

    /// The read view of one Python meta field; also `state`, `tier`
    /// and `next_due`. `None` means the field is absent.
    pub fn field(&self, name: &str) -> Option<String> {
        match name {
            "state" => Some(self.state.name().to_string()),
            "tier" => Some(self.tier.to_string()),
            // Only queued channels have a due time: a scheduled record
            // with no pending entry (no respawn, or waiting for a
            // merge) must not report a stale 0.
            "next_due" => self
                .flags
                .contains(Flags::HAS_NEXT_DUE)
                .then(|| self.next_due.to_string()),
            _ => {
                let (_, field): &(&str, RecordField) =
                    FIELD_MAP.iter().find(|(key, _)| *key == name)?;
                self.read(*field)
            }
        }
    }

    /// Set one Python meta field from its string form.
    pub fn set_field(
        &mut self,
        name: &str,
        value: &str,
    ) -> Result<(), FieldError> {
        let field: RecordField = resolve_field(name)?;
        self.assign(field, value)
    }

    /// Clear one Python meta field.
    pub fn clear_field(&mut self, name: &str) -> Result<(), FieldError> {
        let field: RecordField = resolve_field(name)?;
        self.clear(field);
        Ok(())
    }

    fn read(&self, field: RecordField) -> Option<String> {
        match field {
            RecordField::State => Some(self.state.name().to_string()),
            RecordField::Tier => Some(self.tier.to_string()),
            RecordField::Source => (self.source != Source::Unknown)
                .then(|| self.source.name().to_string()),
            RecordField::Flag(flag) => {
                self.flags.contains(flag).then(|| "1".to_string())
            }
            RecordField::SchedSeq => Some(self.sched_seq.to_string()),
            RecordField::NextDue => Some(self.next_due.to_string()),
            RecordField::Created => stamp(self.created),
            RecordField::StateChanged => stamp(self.state_changed),
            RecordField::LastAttempt => stamp(self.last_attempt),
            RecordField::NextFullScrape => self
                .flags
                .contains(Flags::NEXT_FULL_SET)
                .then(|| self.next_full_scrape.to_string()),
            RecordField::VideoIdsEnumerated => stamp(self.video_ids_enumerated),
            RecordField::LastNotFound => stamp(self.last_not_found),
            RecordField::NextRetry => stamp(self.next_retry),
            RecordField::LastSubMissing => stamp(self.last_sub_missing),
            RecordField::ForceRequested => stamp(self.force_requested),
            RecordField::CheckedAt => stamp(self.checked_at),
            RecordField::Reconciled => stamp(self.reconciled),
            RecordField::MetaSubs => {
                self.meta_subs.get().map(|v| v.to_string())
            }
            RecordField::MetaVideos => {
                self.meta_videos.get().map(|v| v.to_string())
            }
            RecordField::MetaViews => {
                self.meta_views.get().map(|v| v.to_string())
            }
            RecordField::ParkedSubs => {
                self.parked_subs.get().map(|v| v.to_string())
            }
            RecordField::ParkedVideos => {
                self.parked_videos.get().map(|v| v.to_string())
            }
            RecordField::ParkedViews => {
                self.parked_views.get().map(|v| v.to_string())
            }
            RecordField::SuccessfulScrapes => self
                .flags
                .contains(Flags::PROGRESS_TRACKED)
                .then(|| self.successful_scrapes.to_string()),
            RecordField::UnavailableAttempts => {
                Some(self.unavailable_attempts.to_string())
            }
            RecordField::NotFoundAttempts => {
                Some(self.not_found_attempts.to_string())
            }
            RecordField::PartialAttempts => {
                Some(self.partial_attempts.to_string())
            }
            RecordField::MissingSubAttempts => {
                Some(self.missing_sub_attempts.to_string())
            }
            RecordField::RetriesDone => Some(self.retries_done.to_string()),
            RecordField::ForceMode => (self.force_mode != ForceMode::Default)
                .then(|| self.force_mode.name().to_string()),
            RecordField::ForceSource => (self.force_source
                != ForceSource::Unknown)
                .then(|| self.force_source.name().to_string()),
            RecordField::ErrorCode => (self.error_code != ErrorCode::Unknown)
                .then(|| self.error_code.name().to_string()),
            RecordField::ReconcileReason => (self.reconcile_reason
                != ReconcileReason::Unknown)
                .then(|| self.reconcile_reason.name().to_string()),
        }
    }

    fn assign(
        &mut self,
        field: RecordField,
        value: &str,
    ) -> Result<(), FieldError> {
        match field {
            RecordField::State | RecordField::Tier | RecordField::NextDue => {
                Err(FieldError::Reserved)
            }
            RecordField::Source => {
                self.source = if value.is_empty() {
                    Source::Unknown
                } else {
                    Source::from_name(value).unwrap_or(Source::Other)
                };
                Ok(())
            }
            RecordField::Flag(flag) => {
                if value.is_empty() || value == "0" {
                    self.flags.remove(flag);
                } else {
                    self.flags.insert(flag);
                }
                Ok(())
            }
            RecordField::SchedSeq => {
                self.sched_seq = parse_u32(value)?;
                Ok(())
            }
            RecordField::Created => {
                self.created = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::StateChanged => {
                self.state_changed = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::LastAttempt => {
                self.last_attempt = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::NextFullScrape => {
                self.next_full_scrape = parse_timestamp(value)?;
                self.flags.insert(Flags::NEXT_FULL_SET);
                Ok(())
            }
            RecordField::VideoIdsEnumerated => {
                self.video_ids_enumerated = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::LastNotFound => {
                self.last_not_found = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::NextRetry => {
                self.next_retry = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::LastSubMissing => {
                self.last_sub_missing = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::ForceRequested => {
                self.force_requested = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::CheckedAt => {
                self.checked_at = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::Reconciled => {
                self.reconciled = parse_timestamp(value)?;
                Ok(())
            }
            RecordField::MetaSubs => {
                self.meta_subs = Opt32::from_option(parse_opt_u32(value)?);
                Ok(())
            }
            RecordField::MetaVideos => {
                self.meta_videos = Opt32::from_option(parse_opt_u32(value)?);
                Ok(())
            }
            RecordField::MetaViews => {
                self.meta_views = Opt64::from_option(parse_opt_u64(value)?);
                Ok(())
            }
            RecordField::ParkedSubs => {
                self.parked_subs = Opt32::from_option(parse_opt_u32(value)?);
                Ok(())
            }
            RecordField::ParkedVideos => {
                self.parked_videos = Opt32::from_option(parse_opt_u32(value)?);
                Ok(())
            }
            RecordField::ParkedViews => {
                self.parked_views = Opt64::from_option(parse_opt_u64(value)?);
                Ok(())
            }
            RecordField::SuccessfulScrapes => {
                self.successful_scrapes = parse_u16(value)?;
                self.flags.insert(Flags::PROGRESS_TRACKED);
                Ok(())
            }
            RecordField::UnavailableAttempts => {
                self.unavailable_attempts = parse_u8(value)?;
                Ok(())
            }
            RecordField::NotFoundAttempts => {
                self.not_found_attempts = parse_u8(value)?;
                Ok(())
            }
            RecordField::PartialAttempts => {
                self.partial_attempts = parse_u8(value)?;
                Ok(())
            }
            RecordField::MissingSubAttempts => {
                self.missing_sub_attempts = parse_u8(value)?;
                Ok(())
            }
            RecordField::RetriesDone => {
                self.retries_done = parse_u8(value)?;
                Ok(())
            }
            RecordField::ForceMode => {
                self.force_mode = parse_enum_or(
                    value,
                    ForceMode::Default,
                    ForceMode::from_name,
                )?;
                Ok(())
            }
            RecordField::ForceSource => {
                self.force_source = parse_enum_or(
                    value,
                    ForceSource::Unknown,
                    ForceSource::from_name,
                )?;
                Ok(())
            }
            RecordField::ErrorCode => {
                self.error_code = parse_enum_or(
                    value,
                    ErrorCode::Unknown,
                    ErrorCode::from_name,
                )?;
                Ok(())
            }
            RecordField::ReconcileReason => {
                self.reconcile_reason = parse_enum_or(
                    value,
                    ReconcileReason::Unknown,
                    ReconcileReason::from_name,
                )?;
                Ok(())
            }
        }
    }

    fn clear(&mut self, field: RecordField) {
        match field {
            RecordField::State | RecordField::Tier | RecordField::NextDue => {}
            RecordField::Source => self.source = Source::Unknown,
            RecordField::Flag(flag) => self.flags.remove(flag),
            RecordField::SchedSeq => self.sched_seq = 0,
            RecordField::Created => self.created = 0,
            RecordField::StateChanged => self.state_changed = 0,
            RecordField::LastAttempt => self.last_attempt = 0,
            RecordField::NextFullScrape => {
                self.next_full_scrape = 0;
                self.flags.remove(Flags::NEXT_FULL_SET);
            }
            RecordField::VideoIdsEnumerated => self.video_ids_enumerated = 0,
            RecordField::LastNotFound => self.last_not_found = 0,
            RecordField::NextRetry => self.next_retry = 0,
            RecordField::LastSubMissing => self.last_sub_missing = 0,
            RecordField::ForceRequested => self.force_requested = 0,
            RecordField::CheckedAt => self.checked_at = 0,
            RecordField::Reconciled => self.reconciled = 0,
            RecordField::MetaSubs => self.meta_subs = Opt32::ABSENT,
            RecordField::MetaVideos => self.meta_videos = Opt32::ABSENT,
            RecordField::MetaViews => self.meta_views = Opt64::ABSENT,
            RecordField::ParkedSubs => self.parked_subs = Opt32::ABSENT,
            RecordField::ParkedVideos => self.parked_videos = Opt32::ABSENT,
            RecordField::ParkedViews => self.parked_views = Opt64::ABSENT,
            RecordField::SuccessfulScrapes => {
                self.successful_scrapes = 0;
                self.flags.remove(Flags::PROGRESS_TRACKED);
            }
            RecordField::UnavailableAttempts => {
                self.unavailable_attempts = 0;
            }
            RecordField::NotFoundAttempts => self.not_found_attempts = 0,
            RecordField::PartialAttempts => self.partial_attempts = 0,
            RecordField::MissingSubAttempts => {
                self.missing_sub_attempts = 0;
            }
            RecordField::RetriesDone => self.retries_done = 0,
            RecordField::ForceMode => self.force_mode = ForceMode::Default,
            RecordField::ForceSource => {
                self.force_source = ForceSource::Unknown;
            }
            RecordField::ErrorCode => self.error_code = ErrorCode::Unknown,
            RecordField::ReconcileReason => {
                self.reconcile_reason = ReconcileReason::Unknown;
            }
        }
    }
}

/// The listing bucket of a record, or `None` when it is not
/// `scheduled`. The rule is `_RECOUNT_LISTING_LUA`
/// (`channel_scrape_queue.py:60-101`) exactly.
pub fn listing_bucket(rec: &Record) -> Option<(u8, ListingStatus)> {
    if rec.state != State::Scheduled {
        return None;
    }
    let status: ListingStatus = if rec.video_ids_enumerated != 0 {
        ListingStatus::Complete
    } else if !rec.flags.contains(Flags::PROGRESS_TRACKED) {
        if rec.last_attempt != 0 {
            ListingStatus::PreTracking
        } else {
            ListingStatus::NeverScraped
        }
    } else if rec.successful_scrapes == 0 {
        ListingStatus::NeverScraped
    } else {
        ListingStatus::Partial
    };
    Some((rec.tier, status))
}

fn resolve_field(name: &str) -> Result<RecordField, FieldError> {
    if RESERVED_FIELDS.contains(&name) {
        return Err(FieldError::Reserved);
    }
    if DERIVED_FIELDS.contains(&name) {
        return Err(FieldError::Derived);
    }
    FIELD_MAP
        .iter()
        .find(|(key, _)| *key == name)
        .map(|(_, field)| *field)
        .ok_or(FieldError::Unknown)
}

fn parse_enum_or<T>(
    value: &str,
    absent: T,
    from_name: impl Fn(&str) -> Option<T>,
) -> Result<T, FieldError> {
    if value.is_empty() {
        return Ok(absent);
    }
    from_name(value).ok_or(FieldError::Invalid)
}

fn stamp(value: u32) -> Option<String> {
    (value != 0).then(|| value.to_string())
}

fn parse_u8(value: &str) -> Result<u8, FieldError> {
    value.parse().map_err(|_| FieldError::Invalid)
}

fn parse_u16(value: &str) -> Result<u16, FieldError> {
    value.parse().map_err(|_| FieldError::Invalid)
}

fn parse_u32(value: &str) -> Result<u32, FieldError> {
    value.parse().map_err(|_| FieldError::Invalid)
}

fn parse_opt_u32(value: &str) -> Result<Option<u32>, FieldError> {
    if value.is_empty() {
        return Ok(None);
    }
    value.parse().map(Some).map_err(|_| FieldError::Invalid)
}

fn parse_opt_u64(value: &str) -> Result<Option<u64>, FieldError> {
    if value.is_empty() {
        return Ok(None);
    }
    value.parse().map(Some).map_err(|_| FieldError::Invalid)
}

/// A timestamp field: integers and floats, the fraction truncated.
/// An empty value means "unset" (0).
fn parse_timestamp(value: &str) -> Result<u32, FieldError> {
    let seconds: f64 = value.parse().map_err(|_| FieldError::Invalid)?;
    if !seconds.is_finite() || seconds < 0.0 || seconds > f64::from(u32::MAX) {
        return Err(FieldError::Invalid);
    }
    Ok(seconds.trunc() as u32)
}

fn put_u16(buf: &mut [u8; RECORD_LEN], offset: usize, value: u16) {
    buf[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
}

fn put_u32(buf: &mut [u8; RECORD_LEN], offset: usize, value: u32) {
    buf[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
}

fn put_u64(buf: &mut [u8; RECORD_LEN], offset: usize, value: u64) {
    buf[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

fn byte_at(bytes: &[u8], offset: usize) -> u8 {
    bytes.get(offset).copied().unwrap_or(0)
}

fn u16_at(bytes: &[u8], offset: usize) -> u16 {
    bytes
        .get(offset..offset + 2)
        .and_then(|slice| slice.try_into().ok())
        .map(u16::from_le_bytes)
        .unwrap_or(0)
}

fn u32_at(bytes: &[u8], offset: usize) -> u32 {
    bytes
        .get(offset..offset + 4)
        .and_then(|slice| slice.try_into().ok())
        .map(u32::from_le_bytes)
        .unwrap_or(0)
}

fn u64_at(bytes: &[u8], offset: usize) -> u64 {
    bytes
        .get(offset..offset + 8)
        .and_then(|slice| slice.try_into().ok())
        .map(u64::from_le_bytes)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full_record() -> Record {
        let mut flags: Flags = Flags::default();
        for flag in [
            Flags::TOPIC,
            Flags::SUBS_NOT_PUBLIC,
            Flags::PROGRESS_TRACKED,
            Flags::HAS_BLOBS,
            Flags::HAS_NEXT_DUE,
            Flags::NEXT_FULL_SET,
        ] {
            flags.insert(flag);
        }
        Record {
            state: State::Scheduled,
            tier: 3,
            source: Source::DiscoveredLink,
            flags,
            sched_seq: 7,
            next_due: 1_700_000_001,
            created: 1,
            state_changed: 2,
            last_attempt: 3,
            next_full_scrape: 4,
            video_ids_enumerated: 5,
            last_not_found: 6,
            next_retry: 8,
            last_sub_missing: 9,
            force_requested: 10,
            checked_at: 11,
            reconciled: 12,
            meta_subs: Opt32::from_option(Some(1_000)),
            meta_videos: Opt32::from_option(Some(2_000)),
            meta_views: Opt64::from_option(Some(3_000_000)),
            parked_subs: Opt32::from_option(Some(10)),
            parked_videos: Opt32::from_option(Some(20)),
            parked_views: Opt64::from_option(Some(30)),
            successful_scrapes: 13,
            unavailable_attempts: 1,
            not_found_attempts: 2,
            partial_attempts: 3,
            missing_sub_attempts: 4,
            retries_done: 5,
            force_mode: ForceMode::Metadata,
            force_source: ForceSource::MissingSubscriberCount,
            error_code: ErrorCode::NoChannelId,
            reconcile_reason: ReconcileReason::MetaScheduledMissingZset,
        }
    }

    #[test]
    fn encode_decode_roundtrip() {
        let record: Record = full_record();
        let decoded: Record = Record::decode(&record.encode());
        assert_eq!(decoded, record);
    }

    #[test]
    fn encode_fits_record_len() {
        assert_eq!(RECORD_LEN, 112);
        assert_eq!(RECORD_LAYOUT_VERSION, 1);
        let encoded: [u8; RECORD_LEN] = full_record().encode();
        assert!(encoded[PACKED_LEN..].iter().all(|byte| *byte == 0));
        let zeroed: Record = Record::decode(&[0u8; RECORD_LEN]);
        assert_eq!(zeroed, Record::decode(&[0u8; 3]));
        assert_eq!(zeroed.state, State::PendingResolution);
    }

    #[test]
    fn absent_counts_read_as_none() {
        let record: Record = Record::default();
        for field in [
            "subscriber_count",
            "video_count",
            "view_count",
            "parked_subscriber_count",
            "parked_video_count",
            "parked_view_count",
        ] {
            assert_eq!(record.field(field), None, "{field}");
        }
        let mut record: Record = Record::default();
        record.set_field("subscriber_count", "5").unwrap();
        assert_eq!(record.field("subscriber_count").as_deref(), Some("5"));
        record.clear_field("subscriber_count").unwrap();
        assert_eq!(record.field("subscriber_count"), None);
        assert!(record.set_field("subscriber_count", "x").is_err());
    }

    #[test]
    fn successful_scrapes_absent_unless_tracked() {
        let mut record: Record = Record::default();
        assert_eq!(record.field("successful_scrapes"), None);
        record.set_field("successful_scrapes", "0").unwrap();
        assert_eq!(record.field("successful_scrapes").as_deref(), Some("0"));
        record.clear_field("successful_scrapes").unwrap();
        assert_eq!(record.field("successful_scrapes"), None);
        assert_eq!(record.field("next_full_scrape"), None);
        record.set_field("next_full_scrape", "11").unwrap();
        assert_eq!(record.field("next_full_scrape").as_deref(), Some("11"));
    }

    #[test]
    fn open_ended_source_is_other() {
        let mut rec: Record = Record::default();
        rec.set_field("source", "3rdparty:kaggle:some-slug")
            .unwrap();
        assert_eq!(rec.source, Source::Other);
        assert_eq!(rec.field("source").as_deref(), Some("other"));
        rec.set_field("source", "rss").unwrap();
        assert_eq!(rec.source, Source::Rss);
        let decoded: Record = Record::decode(&{
            rec.source = Source::Other;
            rec.encode()
        });
        assert_eq!(decoded.source, Source::Other);
    }

    #[test]
    fn set_field_rejects_reserved() {
        let mut record: Record = Record::default();
        for field in RESERVED_FIELDS {
            assert_eq!(
                record.set_field(field, "1"),
                Err(FieldError::Reserved),
                "{field}"
            );
        }
        assert_eq!(
            record.set_field("listing_bucket", "0:complete"),
            Err(FieldError::Derived)
        );
        assert_eq!(
            record.set_field("channel_id", "UC"),
            Err(FieldError::Derived)
        );
        assert_eq!(
            record.set_field("no_such_field", "1"),
            Err(FieldError::Unknown)
        );
    }

    #[test]
    fn clear_field_rejects_reserved_and_derived() {
        let mut record: Record = Record::default();
        for field in RESERVED_FIELDS {
            assert_eq!(
                record.clear_field(field),
                Err(FieldError::Reserved),
                "{field}"
            );
        }
        for field in DERIVED_FIELDS {
            assert_eq!(
                record.clear_field(field),
                Err(FieldError::Derived),
                "{field}"
            );
        }
        assert_eq!(
            record.clear_field("no_such_field"),
            Err(FieldError::Unknown)
        );
        for blob in BLOB_FIELDS {
            assert_eq!(record.clear_field(blob), Err(FieldError::Unknown));
        }
    }

    #[test]
    fn next_due_field_needs_the_queued_flag() {
        let rec: Record = Record {
            state: State::Scheduled,
            next_due: 99,
            ..Record::default()
        };
        assert_eq!(rec.field("next_due"), None);
        let mut flags: Flags = Flags::default();
        flags.insert(Flags::HAS_NEXT_DUE);
        let queued: Record = Record { flags, ..rec };
        assert_eq!(queued.field("next_due").as_deref(), Some("99"));
    }

    #[test]
    fn read_view_exposes_next_due_and_tier() {
        let mut flags: Flags = Flags::default();
        flags.insert(Flags::HAS_NEXT_DUE);
        let mut record: Record = Record {
            state: State::Scheduled,
            tier: 4,
            next_due: 1_234_567,
            flags,
            ..Record::default()
        };
        assert_eq!(record.field("state").as_deref(), Some("scheduled"));
        assert_eq!(record.field("tier").as_deref(), Some("4"));
        assert_eq!(record.field("next_due").as_deref(), Some("1234567"));
        record.set_field("last_attempt_at", "1700000000.9").unwrap();
        assert_eq!(
            record.field("last_attempt_at").as_deref(),
            Some("1700000000")
        );
        assert_eq!(
            record.set_field("last_attempt_at", "-1"),
            Err(FieldError::Invalid)
        );
    }

    #[test]
    fn listing_bucket_one_per_status() {
        let complete: Record = Record {
            state: State::Scheduled,
            tier: 2,
            video_ids_enumerated: 1,
            ..Record::default()
        };
        assert_eq!(
            listing_bucket(&complete),
            Some((2, ListingStatus::Complete))
        );

        let mut partial: Record = Record {
            state: State::Scheduled,
            tier: 1,
            successful_scrapes: 2,
            ..Record::default()
        };
        partial.flags.insert(Flags::PROGRESS_TRACKED);
        assert_eq!(listing_bucket(&partial), Some((1, ListingStatus::Partial)));

        let pre_tracking: Record = Record {
            state: State::Scheduled,
            last_attempt: 10,
            ..Record::default()
        };
        assert_eq!(
            listing_bucket(&pre_tracking),
            Some((0, ListingStatus::PreTracking))
        );

        let never_untracked: Record = Record {
            state: State::Scheduled,
            ..Record::default()
        };
        assert_eq!(
            listing_bucket(&never_untracked),
            Some((0, ListingStatus::NeverScraped))
        );

        let mut never_tracked: Record = Record {
            state: State::Scheduled,
            ..Record::default()
        };
        never_tracked.flags.insert(Flags::PROGRESS_TRACKED);
        never_tracked.successful_scrapes = 0;
        assert_eq!(
            listing_bucket(&never_tracked),
            Some((0, ListingStatus::NeverScraped))
        );

        let terminal: Record = Record {
            state: State::NotFound,
            video_ids_enumerated: 1,
            ..Record::default()
        };
        assert_eq!(listing_bucket(&terminal), None);
    }

    #[test]
    fn every_python_field_is_mapped() {
        let mapped: &'static str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fields_mapped.txt"
        ));
        let derived: &'static str = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fields_derived.txt"
        ));
        let names = |text: &'static str| -> Vec<&'static str> {
            text.lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .collect()
        };
        for name in names(mapped) {
            let record_field: bool =
                FIELD_MAP.iter().any(|(key, _)| *key == name);
            assert!(
                record_field || BLOB_FIELDS.contains(&name),
                "unmapped Python field {name}"
            );
        }
        for name in names(derived) {
            assert!(
                RESERVED_FIELDS.contains(&name)
                    || DERIVED_FIELDS.contains(&name),
                "derived Python field {name}"
            );
        }
        let declared: Vec<&'static str> = RESERVED_FIELDS
            .iter()
            .chain(DERIVED_FIELDS.iter())
            .copied()
            .collect();
        let listed: Vec<&'static str> = names(derived);
        for name in declared {
            assert!(
                listed.contains(&name),
                "declared field {name} missing from fields_derived.txt"
            );
        }
    }
}
