//! RESP command parsing and dispatch for the channel owner.
//!
//! [`Request::parse`] turns one RESP command's argument vector into a
//! typed [`Request`] (wrong arity, a bad channel ID or a bad number is
//! an error naming the problem). [`Owner::handle`] executes it
//! atomically: every command builds its WAL entries ([`Entry`]) and
//! commits them as one group with [`Store::commit`]; only after that
//! commit succeeds does it update the schedule and the lease table in
//! RAM. A commit error becomes a RESP error value and changes nothing
//! in RAM.
//!
//! Task 12b adds the read commands (`GETMETA`, `GETSTATE`, `COUNTS`,
//! ...); this module implements the mutating core commands
//! (`ENQUEUE`, `PROMOTE`, `POP`, `RELEASE`, `TOUCH`) and the Task 12b
//! meta, state and count commands.

use std::str;

use backlog_core::resp::Value;

use crate::backpressure::{Admission, Caps, CommandKind, admit};
use crate::blobs::{BlobField, Blobs};
use crate::id::ChannelId;
use crate::ops_tier::UpdateTierArgs;
use crate::owner::{Owner, record_is_live};
use crate::record::{
    self, DERIVED_FIELDS, FIELD_MAP, Flags, ForceMode, ForceSource,
    RESERVED_FIELDS, Record, Source, State,
};
use crate::scan::{Cursor, MetaField, ScanJob};
use crate::store::{Channel, StoreError};
use crate::wal::Entry;

/// Which ENQUEUE mode was requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueMode {
    /// Re-add a channel even when it is not queued.
    Scheduled,
    /// Enqueue only a channel the store has never seen.
    New,
}

/// The `source` argument of ENQUEUE: a fixed [`Source`] name or an
/// open-ended label kept in the `source` blob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceSpec {
    /// One of the fixed Python source names.
    Fixed(Source),
    /// An open-ended label (`3rdparty:kaggle:<slug>`, ...).
    Label(String),
}

/// One parsed command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// `CHANNEL.ENQUEUE <id> <scheduled|new> <source> <priority 0|1> <tier>`
    Enqueue {
        id: ChannelId,
        mode: EnqueueMode,
        source: SourceSpec,
        priority: bool,
        tier: u8,
    },
    /// `CHANNEL.PROMOTE <id> <tier> <fields-json>`
    Promote {
        id: ChannelId,
        tier: u8,
        fields: Vec<(String, String)>,
    },
    /// `CHANNEL.POP <n> <tier,tier,...>`
    Pop { n: usize, tiers: Vec<u8> },
    /// `CHANNEL.RELEASE <id> <token> [delay_seconds]`
    Release {
        id: ChannelId,
        token: u64,
        delay_seconds: u32,
    },
    /// `CHANNEL.TOUCH <id> <token>`
    Touch { id: ChannelId, token: u64 },
    /// `CHANNEL.GETMETA <id>`
    GetMeta { id: ChannelId },
    /// `CHANNEL.SETMETA <id> <field> <value> ...`
    SetMeta {
        id: ChannelId,
        fields: Vec<(String, String)>,
    },
    /// `CHANNEL.DELMETA <id> <field> ...`
    DelMeta { id: ChannelId, fields: Vec<String> },
    /// `CHANNEL.GETSTATE <id>`
    GetState { id: ChannelId },
    /// `CHANNEL.MGETMETA <n_fields> <field>... <id>...`
    MGetMeta {
        fields: Vec<String>,
        ids: Vec<ChannelId>,
    },
    /// `CHANNEL.COUNTS`
    Counts,
    /// `CHANNEL.INFO`
    Info,
    /// `CHANNEL.SCHEDSTATS`
    SchedStats,
    /// `CHANNEL.UPDATETIER <id> <expected|-> <new|-> <next_full|->`
    /// ` <tier> <interval> <missing_base> <catch_all_tier>`
    /// ` <catch_all_interval> <unpublished_retries> <full> <topic>`
    /// ` <with_progress>`
    UpdateTier(UpdateTierArgs),
    /// `CHANNEL.PROGRESS <id> <existing 0|1>`
    Progress { id: ChannelId, existing: bool },
    /// `CHANNEL.RETRYMISSING <id> <now> <missing_base>`
    /// ` <catch_all_tier> <catch_all_interval> <unpublished_retries>`
    RetryMissing {
        id: ChannelId,
        now: u32,
        missing_base: i64,
        catch_all_tier: u8,
        catch_all_interval: i32,
        unpublished_retries: i64,
    },
    /// `CHANNEL.BACKOFF <id> <seconds>`
    Backoff { id: ChannelId, seconds: u32 },
    /// `CHANNEL.MARK <id> <state> <note|-> <last_error|-> <extras|->`
    Mark {
        id: ChannelId,
        state: State,
        note: Option<String>,
        last_error: Option<String>,
        extras: Vec<(String, String)>,
    },
    /// `CHANNEL.UNMARK <id> <score|-> <tier|->`
    Unmark {
        id: ChannelId,
        score: Option<u32>,
        tier: Option<u8>,
    },
    /// `CHANNEL.FORCE <id> <mode> <source>`
    Force {
        id: ChannelId,
        mode: ForceMode,
        source: ForceSource,
    },
    /// `CHANNEL.CLEARFORCE <id>`
    ClearForce { id: ChannelId },
    /// `CHANNEL.MARKPARTIAL <id> <last_error|-> <retry_seconds>`
    /// ` <max_retries> <expected|->`
    MarkPartial {
        id: ChannelId,
        last_error: Option<String>,
        retry_seconds: u32,
        max_retries: u8,
        expected: Option<u16>,
    },
    /// `CHANNEL.MARKSOFT <id> <last_error|-> <hard_threshold>`
    /// ` <retry_seconds>`
    MarkSoft {
        id: ChannelId,
        last_error: Option<String>,
        hard_threshold: u32,
        retry_seconds: u32,
    },
    /// `CHANNEL.REAPSOFT`
    ReapSoft,
    /// `CHANNEL.NOTFOUNDCONFIRMED <id> <last_error|-> <threshold>`
    /// ` <retry_seconds>`
    NotFoundConfirmed {
        id: ChannelId,
        last_error: Option<String>,
        threshold: u32,
        retry_seconds: u32,
    },
    /// `CHANNEL.UPDATEPARKED <id> <state> <extras-json>`
    UpdateParked {
        id: ChannelId,
        state: State,
        extras: Vec<(String, String)>,
    },
    /// `CHANNEL.ITERSTATE <state> <cursor> <count> [TIER <n>]`
    /// ` [CHECKED_BEFORE <ts>] [FIELDS f...]`
    IterState {
        state: State,
        cursor: Cursor,
        count: usize,
        tier: Option<u8>,
        checked_before: Option<u32>,
        fields: Vec<String>,
    },
    /// `CHANNEL.TOPSTATE <state> <n> <checked_before>`
    TopState {
        state: State,
        n: usize,
        checked_before: u32,
    },
    /// `CHANNEL.SEARCHMETA <field> <glob> <cursor> <count>`
    SearchMeta {
        field: MetaField,
        glob: String,
        cursor: Cursor,
        count: usize,
    },
    /// `CHANNEL.SNAPSHOT`
    Snapshot,
    /// `CHANNEL.IMPORT.BEGIN`
    ImportBegin,
    /// `CHANNEL.IMPORT.BATCH <json-row> [<json-row> ...]`
    ImportBatch { rows: Vec<String> },
    /// `CHANNEL.IMPORT.END`
    ImportEnd,
    /// `CHANNEL.IMPORT.ABORT`
    ImportAbort,
}

impl Request {
    /// Parse one command's argument vector (the command name first).
    pub fn parse(args: &[Vec<u8>]) -> Result<Request, String> {
        let Some(name) = args.first() else {
            return Err("empty command".to_string());
        };
        let name: &str = str::from_utf8(name)
            .map_err(|_| "command name is not UTF-8".to_string())?;
        let rest: &[Vec<u8>] = &args[1..];
        match name.to_ascii_uppercase().as_str() {
            "CHANNEL.ENQUEUE" => parse_enqueue(rest),
            "CHANNEL.PROMOTE" => parse_promote(rest),
            "CHANNEL.POP" => parse_pop(rest),
            "CHANNEL.RELEASE" => parse_release(rest),
            "CHANNEL.TOUCH" => parse_touch(rest),
            "CHANNEL.GETMETA" => parse_getmeta(rest),
            "CHANNEL.SETMETA" => parse_setmeta(rest),
            "CHANNEL.DELMETA" => parse_delmeta(rest),
            "CHANNEL.GETSTATE" => parse_getstate(rest),
            "CHANNEL.MGETMETA" => parse_mgetmeta(rest),
            "CHANNEL.COUNTS" => parse_no_args(rest, Request::Counts),
            "CHANNEL.INFO" => parse_no_args(rest, Request::Info),
            "CHANNEL.SCHEDSTATS" => parse_no_args(rest, Request::SchedStats),
            "CHANNEL.UPDATETIER" => parse_updatetier(rest),
            "CHANNEL.PROGRESS" => parse_progress(rest),
            "CHANNEL.RETRYMISSING" => parse_retrymissing(rest),
            "CHANNEL.BACKOFF" => parse_backoff(rest),
            "CHANNEL.MARK" => parse_mark(rest),
            "CHANNEL.UNMARK" => parse_unmark(rest),
            "CHANNEL.FORCE" => parse_force(rest),
            "CHANNEL.CLEARFORCE" => parse_clearforce(rest),
            "CHANNEL.MARKPARTIAL" => parse_markpartial(rest),
            "CHANNEL.MARKSOFT" => parse_marksoft(rest),
            "CHANNEL.REAPSOFT" => parse_no_args(rest, Request::ReapSoft),
            "CHANNEL.NOTFOUNDCONFIRMED" => parse_notfound(rest),
            "CHANNEL.UPDATEPARKED" => parse_updateparked(rest),
            "CHANNEL.ITERSTATE" => parse_iterstate(rest),
            "CHANNEL.TOPSTATE" => parse_topstate(rest),
            "CHANNEL.SEARCHMETA" => parse_searchmeta(rest),
            "CHANNEL.SNAPSHOT" => parse_no_args(rest, Request::Snapshot),
            "CHANNEL.IMPORT.BEGIN" => parse_no_args(rest, Request::ImportBegin),
            "CHANNEL.IMPORT.BATCH" => parse_import_batch(rest),
            "CHANNEL.IMPORT.END" => parse_no_args(rest, Request::ImportEnd),
            "CHANNEL.IMPORT.ABORT" => {
                parse_no_args(rest, Request::ImportAbort)
            }
            _ => Err(format!("unknown command {name}")),
        }
    }
}

fn text<'a>(arg: &'a [u8], what: &str) -> Result<&'a str, String> {
    str::from_utf8(arg).map_err(|_| format!("{what} is not UTF-8"))
}

fn arity(
    args: &[Vec<u8>],
    expected: usize,
    command: &str,
) -> Result<(), String> {
    if args.len() == expected {
        Ok(())
    } else {
        Err(format!(
            "{command} expects {expected} arguments, got {}",
            args.len()
        ))
    }
}

fn parse_id(arg: &[u8]) -> Result<ChannelId, String> {
    let value: &str = text(arg, "channel ID")?;
    ChannelId::parse(value)
        .map_err(|err| format!("bad channel ID {value:?}: {err}"))
}

fn parse_u64(arg: &[u8], what: &str) -> Result<u64, String> {
    let value: &str = text(arg, what)?;
    value
        .parse()
        .map_err(|_| format!("bad {what} {value:?}: expected a number"))
}

fn parse_u8(arg: &[u8], what: &str) -> Result<u8, String> {
    let value: &str = text(arg, what)?;
    value
        .parse()
        .map_err(|_| format!("bad {what} {value:?}: expected a small number"))
}

fn parse_enqueue(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 5, "CHANNEL.ENQUEUE")?;
    let id: ChannelId = parse_id(&args[0])?;
    let mode: EnqueueMode = match text(&args[1], "mode")? {
        "scheduled" => EnqueueMode::Scheduled,
        "new" => EnqueueMode::New,
        other => {
            return Err(format!(
                "bad mode {other:?}: expected scheduled or new"
            ));
        }
    };
    let source_text: &str = text(&args[2], "source")?;
    let source: SourceSpec = match Source::from_name(source_text) {
        Some(Source::Other) | None => {
            SourceSpec::Label(source_text.to_string())
        }
        Some(fixed) => SourceSpec::Fixed(fixed),
    };
    let priority: bool = match text(&args[3], "priority")? {
        "0" => false,
        "1" => true,
        other => {
            return Err(format!("bad priority {other:?}: expected 0 or 1"));
        }
    };
    let tier: u8 = parse_u8(&args[4], "tier")?;
    Ok(Request::Enqueue {
        id,
        mode,
        source,
        priority,
        tier,
    })
}

fn parse_promote(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 3, "CHANNEL.PROMOTE")?;
    let id: ChannelId = parse_id(&args[0])?;
    let tier: u8 = parse_u8(&args[1], "tier")?;
    let json: &str = text(&args[2], "fields JSON")?;
    let parsed: serde_json::Value = serde_json::from_str(json)
        .map_err(|err| format!("bad fields JSON: {err}"))?;
    let serde_json::Value::Object(map) = parsed else {
        return Err("fields JSON must be an object".to_string());
    };
    let mut fields: Vec<(String, String)> = Vec::with_capacity(map.len());
    for (name, value) in map {
        let Some(value) = value.as_str() else {
            return Err(format!("field {name} is not a string"));
        };
        fields.push((name, value.to_string()));
    }
    Ok(Request::Promote { id, tier, fields })
}

fn parse_pop(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 2, "CHANNEL.POP")?;
    let n: u64 = parse_u64(&args[0], "count")?;
    let n: usize =
        usize::try_from(n).map_err(|_| format!("bad count {n}: too large"))?;
    let tiers_text: &str = text(&args[1], "tier list")?;
    let mut tiers: Vec<u8> = Vec::new();
    for part in tiers_text.split(',') {
        let tier: u8 = part.parse().map_err(|_| {
            format!("bad tier {part:?}: expected a small number")
        })?;
        tiers.push(tier);
    }
    Ok(Request::Pop { n, tiers })
}

fn parse_release(args: &[Vec<u8>]) -> Result<Request, String> {
    if args.len() != 2 && args.len() != 3 {
        return Err(format!(
            "CHANNEL.RELEASE expects 2 or 3 arguments, got {}",
            args.len()
        ));
    }
    let delay_seconds: u32 = if args.len() == 3 {
        parse_u32(&args[2], "delay_seconds")?
    } else {
        0
    };
    Ok(Request::Release {
        id: parse_id(&args[0])?,
        token: parse_u64(&args[1], "token")?,
        delay_seconds,
    })
}

fn parse_touch(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 2, "CHANNEL.TOUCH")?;
    Ok(Request::Touch {
        id: parse_id(&args[0])?,
        token: parse_u64(&args[1], "token")?,
    })
}

fn parse_no_args(
    args: &[Vec<u8>],
    request: Request,
) -> Result<Request, String> {
    let name: &str = match &request {
        Request::Counts => "CHANNEL.COUNTS",
        Request::Info => "CHANNEL.INFO",
        Request::SchedStats => "CHANNEL.SCHEDSTATS",
        Request::ReapSoft => "CHANNEL.REAPSOFT",
        Request::Snapshot => "CHANNEL.SNAPSHOT",
        Request::ImportBegin => "CHANNEL.IMPORT.BEGIN",
        Request::ImportEnd => "CHANNEL.IMPORT.END",
        Request::ImportAbort => "CHANNEL.IMPORT.ABORT",
        _ => "CHANNEL",
    };
    arity(args, 0, name)?;
    Ok(request)
}

fn parse_import_batch(args: &[Vec<u8>]) -> Result<Request, String> {
    if args.is_empty() {
        return Err(
            "CHANNEL.IMPORT.BATCH expects at least one JSON row".to_string()
        );
    }
    let mut rows: Vec<String> = Vec::with_capacity(args.len());
    for arg in args {
        rows.push(text(arg, "import row")?.to_string());
    }
    Ok(Request::ImportBatch { rows })
}

fn parse_getmeta(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 1, "CHANNEL.GETMETA")?;
    Ok(Request::GetMeta {
        id: parse_id(&args[0])?,
    })
}

fn parse_setmeta(args: &[Vec<u8>]) -> Result<Request, String> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return Err(format!(
            "CHANNEL.SETMETA expects an id and field/value pairs, got {} \
             arguments",
            args.len()
        ));
    }
    let id: ChannelId = parse_id(&args[0])?;
    let mut fields: Vec<(String, String)> = Vec::with_capacity(args.len() / 2);
    for pair in args[1..].chunks(2) {
        let name: String = text(&pair[0], "field name")?.to_string();
        let value: String = text(&pair[1], "field value")?.to_string();
        fields.push((name, value));
    }
    Ok(Request::SetMeta { id, fields })
}

fn parse_delmeta(args: &[Vec<u8>]) -> Result<Request, String> {
    if args.len() < 2 {
        return Err(format!(
            "CHANNEL.DELMETA expects an id and at least one field, got {} \
             arguments",
            args.len()
        ));
    }
    let id: ChannelId = parse_id(&args[0])?;
    let mut fields: Vec<String> = Vec::with_capacity(args.len() - 1);
    for arg in &args[1..] {
        fields.push(text(arg, "field name")?.to_string());
    }
    Ok(Request::DelMeta { id, fields })
}

fn parse_getstate(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 1, "CHANNEL.GETSTATE")?;
    Ok(Request::GetState {
        id: parse_id(&args[0])?,
    })
}

fn parse_mgetmeta(args: &[Vec<u8>]) -> Result<Request, String> {
    if args.is_empty() {
        return Err(
            "CHANNEL.MGETMETA expects n_fields, fields and ids".to_string()
        );
    }
    let n_fields: usize = parse_usize(&args[0], "n_fields")?;
    if args.len() < 1 + n_fields {
        return Err(format!(
            "CHANNEL.MGETMETA says {n_fields} fields but got {} arguments",
            args.len() - 1
        ));
    }
    if args.len() == 1 + n_fields {
        return Err(
            "CHANNEL.MGETMETA expects at least one channel ID".to_string()
        );
    }
    let mut fields: Vec<String> = Vec::with_capacity(n_fields);
    for arg in &args[1..1 + n_fields] {
        fields.push(text(arg, "field name")?.to_string());
    }
    let mut ids: Vec<ChannelId> = Vec::with_capacity(args.len() - 1 - n_fields);
    for arg in &args[1 + n_fields..] {
        ids.push(parse_id(arg)?);
    }
    Ok(Request::MGetMeta { fields, ids })
}

fn parse_usize(arg: &[u8], what: &str) -> Result<usize, String> {
    let value: &str = text(arg, what)?;
    value
        .parse()
        .map_err(|_| format!("bad {what} {value:?}: expected a number"))
}

fn parse_i32(arg: &[u8], what: &str) -> Result<i32, String> {
    let value: &str = text(arg, what)?;
    value
        .parse()
        .map_err(|_| format!("bad {what} {value:?}: expected a signed number"))
}

fn parse_i64(arg: &[u8], what: &str) -> Result<i64, String> {
    let value: &str = text(arg, what)?;
    value
        .parse()
        .map_err(|_| format!("bad {what} {value:?}: expected a signed number"))
}

/// An optional numeric argument: `-` means absent.
fn opt_u32(arg: &[u8], what: &str) -> Result<Option<u32>, String> {
    let value: &str = text(arg, what)?;
    if value == "-" {
        return Ok(None);
    }
    value
        .parse()
        .map(Some)
        .map_err(|_| format!("bad {what} {value:?}: expected a number or -"))
}

fn opt_u16(arg: &[u8], what: &str) -> Result<Option<u16>, String> {
    let value: &str = text(arg, what)?;
    if value == "-" {
        return Ok(None);
    }
    value
        .parse()
        .map(Some)
        .map_err(|_| format!("bad {what} {value:?}: expected a number or -"))
}

fn parse_flag(arg: &[u8], what: &str) -> Result<bool, String> {
    let value: &str = text(arg, what)?;
    match value {
        "0" => Ok(false),
        "1" => Ok(true),
        other => Err(format!("bad {what} {other:?}: expected 0 or 1")),
    }
}

fn parse_updatetier(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 13, "CHANNEL.UPDATETIER")?;
    let id: ChannelId = parse_id(&args[0])?;
    let expected: Option<u32> = opt_u32(&args[1], "expected count")?;
    let new_count: Option<u16> = opt_u16(&args[2], "new count")?;
    let next_full: Option<u32> = opt_u32(&args[3], "next full scrape")?;
    let tier: i32 = parse_i32(&args[4], "tier")?;
    let interval: i32 = parse_i32(&args[5], "interval")?;
    let missing_base: i64 = parse_i64(&args[6], "missing base")?;
    let catch_all_tier: u8 = parse_u8(&args[7], "catch-all tier")?;
    let catch_all_interval: i32 = parse_i32(&args[8], "catch-all interval")?;
    let unpublished_retries: i64 = parse_i64(&args[9], "unpublished retries")?;
    // The client computes next_full from `full_scrape` before the call,
    // so the flag itself has no server-side effect.
    let _full: bool = parse_flag(&args[10], "full")?;
    let topic: bool = parse_flag(&args[11], "topic")?;
    let with_progress: bool = parse_flag(&args[12], "with_progress")?;
    Ok(Request::UpdateTier(UpdateTierArgs {
        id,
        expected,
        new_count,
        next_full,
        tier,
        interval,
        missing_base,
        catch_all_tier,
        catch_all_interval,
        unpublished_retries,
        topic,
        with_progress,
    }))
}

fn parse_progress(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 2, "CHANNEL.PROGRESS")?;
    Ok(Request::Progress {
        id: parse_id(&args[0])?,
        existing: parse_flag(&args[1], "existing")?,
    })
}

fn parse_retrymissing(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 6, "CHANNEL.RETRYMISSING")?;
    Ok(Request::RetryMissing {
        id: parse_id(&args[0])?,
        now: parse_u32(&args[1], "now")?,
        missing_base: parse_i64(&args[2], "missing base")?,
        catch_all_tier: parse_u8(&args[3], "catch-all tier")?,
        catch_all_interval: parse_i32(&args[4], "catch-all interval")?,
        unpublished_retries: parse_i64(&args[5], "unpublished retries")?,
    })
}

fn parse_backoff(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 2, "CHANNEL.BACKOFF")?;
    Ok(Request::Backoff {
        id: parse_id(&args[0])?,
        seconds: parse_u32(&args[1], "seconds")?,
    })
}

/// An optional text argument: `-` means absent.
fn opt_text(arg: &[u8], what: &str) -> Result<Option<String>, String> {
    let value: &str = text(arg, what)?;
    if value == "-" {
        return Ok(None);
    }
    Ok(Some(value.to_string()))
}

fn parse_state(arg: &[u8], what: &str) -> Result<State, String> {
    let value: &str = text(arg, what)?;
    State::from_name(value)
        .ok_or_else(|| format!("bad {what} {value:?}: unknown state"))
}

/// The extra JSON object as key/value pairs. Numbers become their
/// decimal text so the record fields can parse them.
fn parse_extras(
    arg: &[u8],
    what: &str,
) -> Result<Vec<(String, String)>, String> {
    let value: &str = text(arg, what)?;
    if value == "-" {
        return Ok(Vec::new());
    }
    let parsed: serde_json::Value = serde_json::from_str(value)
        .map_err(|err| format!("bad {what}: {err}"))?;
    let serde_json::Value::Object(map) = parsed else {
        return Err(format!("bad {what}: expected a JSON object"));
    };
    let mut extras: Vec<(String, String)> = Vec::with_capacity(map.len());
    for (key, value) in map {
        let text: String = match value {
            serde_json::Value::String(text) => text,
            serde_json::Value::Number(number) => number.to_string(),
            _ => {
                return Err(format!(
                    "bad {what}: extra {key} is not a string or number"
                ));
            }
        };
        extras.push((key, text));
    }
    Ok(extras)
}

fn parse_mark(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 5, "CHANNEL.MARK")?;
    Ok(Request::Mark {
        id: parse_id(&args[0])?,
        state: parse_state(&args[1], "state")?,
        note: opt_text(&args[2], "note")?,
        last_error: opt_text(&args[3], "last error")?,
        extras: parse_extras(&args[4], "extra JSON")?,
    })
}

fn parse_unmark(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 3, "CHANNEL.UNMARK")?;
    let score: Option<u32> = opt_u32(&args[1], "score")?;
    let tier: Option<u8> = match text(&args[2], "tier")? {
        "-" => None,
        value => Some(value.parse().map_err(|_| {
            format!("bad tier {value:?}: expected a small number or -")
        })?),
    };
    Ok(Request::Unmark {
        id: parse_id(&args[0])?,
        score,
        tier,
    })
}

fn parse_force(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 3, "CHANNEL.FORCE")?;
    let mode_text: &str = text(&args[1], "mode")?;
    let mode: ForceMode = ForceMode::from_name(mode_text).ok_or_else(|| {
        format!("bad mode {mode_text:?}: expected default, full or metadata")
    })?;
    let source_text: &str = text(&args[2], "source")?;
    // Free-form labels have no record field; keep the wire value only
    // when it names a known force source.
    let source: ForceSource =
        ForceSource::from_name(source_text).unwrap_or(ForceSource::Unknown);
    Ok(Request::Force {
        id: parse_id(&args[0])?,
        mode,
        source,
    })
}

fn parse_clearforce(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 1, "CHANNEL.CLEARFORCE")?;
    Ok(Request::ClearForce {
        id: parse_id(&args[0])?,
    })
}

fn parse_markpartial(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 5, "CHANNEL.MARKPARTIAL")?;
    Ok(Request::MarkPartial {
        id: parse_id(&args[0])?,
        last_error: opt_text(&args[1], "last error")?,
        retry_seconds: parse_u32(&args[2], "retry seconds")?,
        max_retries: parse_u8(&args[3], "max retries")?,
        expected: opt_u16(&args[4], "expected count")?,
    })
}

fn parse_marksoft(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 4, "CHANNEL.MARKSOFT")?;
    Ok(Request::MarkSoft {
        id: parse_id(&args[0])?,
        last_error: opt_text(&args[1], "last error")?,
        hard_threshold: parse_u32(&args[2], "hard threshold")?,
        retry_seconds: parse_u32(&args[3], "retry seconds")?,
    })
}

fn parse_notfound(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 4, "CHANNEL.NOTFOUNDCONFIRMED")?;
    Ok(Request::NotFoundConfirmed {
        id: parse_id(&args[0])?,
        last_error: opt_text(&args[1], "last error")?,
        threshold: parse_u32(&args[2], "threshold")?,
        retry_seconds: parse_u32(&args[3], "retry seconds")?,
    })
}

fn parse_updateparked(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 3, "CHANNEL.UPDATEPARKED")?;
    Ok(Request::UpdateParked {
        id: parse_id(&args[0])?,
        state: parse_state(&args[1], "state")?,
        extras: parse_extras(&args[2], "extra JSON")?,
    })
}

fn parse_iterstate(args: &[Vec<u8>]) -> Result<Request, String> {
    if args.len() < 3 {
        return Err("CHANNEL.ITERSTATE expects <state> <cursor> <count> ..."
            .to_string());
    }
    let state: State = parse_state(&args[0], "state")?;
    let cursor: Cursor = Cursor::parse(text(&args[1], "cursor")?)?;
    let count: usize = parse_count(&args[2], "count")?;
    let mut tier: Option<u8> = None;
    let mut checked_before: Option<u32> = None;
    let mut fields: Vec<String> = Vec::new();
    let mut index: usize = 3;
    while index < args.len() {
        let option: &str = text(&args[index], "option")?;
        index += 1;
        match option.to_ascii_uppercase().as_str() {
            "TIER" => {
                let value: &[u8] = args
                    .get(index)
                    .ok_or_else(|| "TIER needs a number".to_string())?;
                tier = Some(parse_u8(value, "tier")?);
                index += 1;
            }
            "CHECKED_BEFORE" => {
                let value: &[u8] = args.get(index).ok_or_else(|| {
                    "CHECKED_BEFORE needs a timestamp".to_string()
                })?;
                checked_before = Some(parse_u32(value, "checked_before")?);
                index += 1;
            }
            "FIELDS" => {
                if index >= args.len() {
                    return Err(
                        "FIELDS needs at least one field name".to_string()
                    );
                }
                while index < args.len() {
                    fields.push(text(&args[index], "field name")?.to_string());
                    index += 1;
                }
            }
            other => {
                return Err(format!("unknown ITERSTATE option {other}"));
            }
        }
    }
    Ok(Request::IterState {
        state,
        cursor,
        count,
        tier,
        checked_before,
        fields,
    })
}

fn parse_topstate(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 3, "CHANNEL.TOPSTATE")?;
    Ok(Request::TopState {
        state: parse_state(&args[0], "state")?,
        n: parse_count(&args[1], "n")?,
        checked_before: parse_u32(&args[2], "checked_before")?,
    })
}

fn parse_searchmeta(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 4, "CHANNEL.SEARCHMETA")?;
    let name: &str = text(&args[0], "field")?;
    let field: MetaField = MetaField::from_name(name).ok_or_else(|| {
        format!(
            "bad search field {name:?}: expected handle, channel_id \
             or name"
        )
    })?;
    Ok(Request::SearchMeta {
        field,
        glob: text(&args[1], "glob")?.to_string(),
        cursor: Cursor::parse(text(&args[2], "cursor")?)?,
        count: parse_count(&args[3], "count")?,
    })
}

/// A page size: a number above 0 (a 0-sized page makes no progress).
fn parse_count(arg: &[u8], what: &str) -> Result<usize, String> {
    let value: usize = parse_usize(arg, what)?;
    if value == 0 {
        return Err(format!("bad {what} 0: expected a number above 0"));
    }
    Ok(value)
}

fn parse_u32(arg: &[u8], what: &str) -> Result<u32, String> {
    let value: &str = text(arg, what)?;
    value
        .parse()
        .map_err(|_| format!("bad {what} {value:?}: expected a number"))
}

fn resp_error(message: impl std::fmt::Display) -> Value {
    Value::Error(format!("ERR {message}"))
}

pub(crate) fn error_reply(message: impl std::fmt::Display) -> Value {
    resp_error(message)
}

pub(crate) fn commit_error(err: StoreError) -> Value {
    resp_error(err)
}

pub(crate) fn bulk(text: &str) -> Value {
    Value::Bulk(Some(text.as_bytes().to_vec()))
}

/// The `queued` definition used throughout: state `scheduled`,
/// `HAS_NEXT_DUE` set, and no lease held.
pub(crate) fn is_queued(
    rec: &Record,
    leases: &crate::leases::Leases,
    id: ChannelId,
) -> bool {
    rec.state == State::Scheduled
        && rec.flags.contains(Flags::HAS_NEXT_DUE)
        && !leases.is_leased(id)
}

/// A record freshly created by ENQUEUE: scheduled, in *tier*, created
/// at *now*, with the source from the command.
fn created_record(tier: u8, source: &SourceSpec, now: u32) -> Record {
    Record {
        state: State::Scheduled,
        tier,
        created: now,
        source: match source {
            SourceSpec::Fixed(fixed) => *fixed,
            SourceSpec::Label(_) => Source::Other,
        },
        ..Record::default()
    }
}

/// The `source` blob entry for a newly created record. A fixed source
/// clears it; an open-ended label is stored there.
fn source_blob(id: ChannelId, source: &SourceSpec) -> Option<Entry> {
    match source {
        SourceSpec::Fixed(_) => None,
        SourceSpec::Label(label) => Some(Entry::Blob {
            id,
            field: BlobField::SourceLabel,
            value: Some(label.clone()),
        }),
    }
}

/// Whether a mapped record field already has a value on *rec*. HSETNX
/// treats a zero counter as absent, because the record has no separate
/// presence bit for it.
fn record_has_field(rec: &Record, name: &str) -> bool {
    let field: Option<record::RecordField> = FIELD_MAP
        .iter()
        .find(|(key, _)| *key == name)
        .map(|(_, field)| *field);
    let Some(field) = field else {
        return false;
    };
    match field {
        record::RecordField::UnavailableAttempts => {
            rec.unavailable_attempts != 0
        }
        record::RecordField::NotFoundAttempts => rec.not_found_attempts != 0,
        record::RecordField::PartialAttempts => rec.partial_attempts != 0,
        record::RecordField::MissingSubAttempts => {
            rec.missing_sub_attempts != 0
        }
        record::RecordField::RetriesDone => rec.retries_done != 0,
        _ => rec.field(name).is_some(),
    }
}

/// What [`Owner::dispatch`] hands back to the caller.
pub enum Reply {
    /// The reply is ready.
    Now(Value),
    /// Run this scan off the owner task and reply when it finishes.
    Scan(ScanJob),
    /// A `CHANNEL.SNAPSHOT` was admitted and its slot claimed: the
    /// caller makes the snapshot and then calls
    /// [`Owner::release_snapshot_slot`].
    Snapshot,
}

impl Owner {
    /// Execute one parsed command at server time *now*.
    ///
    /// Scans run inline here, both phases of `REAPSOFT` included; the
    /// server loop uses [`Owner::dispatch`] to move them off the owner.
    /// A snapshot runs here too, on the caller's thread.
    pub fn handle(&mut self, req: Request, now: u32) -> Value {
        match self.dispatch(req, now) {
            Reply::Now(value) => value,
            Reply::Scan(job) => job.run(),
            Reply::Snapshot => {
                let value: Value = crate::snapshot::handle(self);
                self.release_snapshot_slot();
                value
            }
        }
    }

    /// Admit one parsed command and either run it or build the scan job
    /// that will run it on a blocking thread. Admission is decided
    /// once, here, when the command arrives.
    pub fn dispatch(&mut self, req: Request, now: u32) -> Reply {
        if self.import.is_some()
            && !matches!(
                req,
                Request::ImportBegin
                    | Request::ImportBatch { .. }
                    | Request::ImportEnd
                    | Request::ImportAbort
                    | Request::Info
                    | Request::Counts
                    | Request::SchedStats
            )
        {
            return Reply::Now(error_reply("import in progress"));
        }
        let kind: CommandKind = req.kind();
        let caps: Caps = self.config().caps;
        let admission: Admission = admit(
            kind,
            self.store.delta_bytes(),
            self.store.wal_bytes(),
            &caps,
        );
        if admission == Admission::Refuse {
            self.busy_replies = self.busy_replies.saturating_add(1);
            return Reply::Now(match kind {
                CommandKind::Pop => pop_retry_reply(caps.retry_after_seconds),
                _ => busy_reply(),
            });
        }
        match req {
            Request::SchedStats => {
                let view = self.store.scan_view();
                let stats = self.schedule.stats_view();
                let leased = self.leases.leased_by_tier();
                let tiers = usize::from(self.config().tiers);
                Reply::Scan(ScanJob::sched_stats(view, stats, leased, tiers))
            }
            Request::ReapSoft => Reply::Now(self.reap_soft(now)),
            Request::Snapshot => {
                if let Err(err) = crate::snapshot::admit(self) {
                    return Reply::Now(err);
                }
                if self.snapshot_slot_taken() {
                    return Reply::Now(busy("snapshot in progress"));
                }
                self.claim_snapshot_slot();
                Reply::Snapshot
            }
            Request::IterState {
                state,
                cursor,
                count,
                tier,
                checked_before,
                fields,
            } => Reply::Scan(ScanJob::iter_state(
                self.store.scan_view(),
                state,
                cursor,
                count,
                crate::scan::IterFilter {
                    tier,
                    checked_before,
                    leased: self
                        .leases
                        .snapshot()
                        .into_iter()
                        .map(|(id, _, _, _)| id)
                        .collect(),
                },
                fields,
            )),
            Request::TopState {
                state,
                n,
                checked_before,
            } => Reply::Scan(ScanJob::top_state(
                self.store.scan_view(),
                state,
                n,
                checked_before,
            )),
            Request::SearchMeta {
                field,
                glob,
                cursor,
                count,
            } => Reply::Scan(ScanJob::search_meta(
                self.store.scan_view(),
                field,
                glob,
                cursor,
                count,
            )),
            other => Reply::Now(self.execute(other, now)),
        }
    }

    /// Run one non-scan command at server time *now*.
    fn execute(&mut self, req: Request, now: u32) -> Value {
        match req {
            Request::Enqueue {
                id,
                mode,
                source,
                priority,
                tier,
            } => self.enqueue(id, mode, source, priority, tier, now),
            Request::Promote { id, tier, fields } => {
                self.promote(id, tier, fields, now)
            }
            Request::Pop { n, tiers } => self.pop(n, &tiers, now),
            Request::Release {
                id,
                token,
                delay_seconds,
            } => self.release(id, token, delay_seconds, now),
            Request::Touch { id, token } => self.touch(id, token, now),
            Request::GetMeta { id } => self.getmeta(id),
            Request::SetMeta { id, fields } => self.setmeta(id, &fields),
            Request::DelMeta { id, fields } => self.delmeta(id, &fields),
            Request::GetState { id } => self.getstate(id),
            Request::MGetMeta { fields, ids } => self.mgetmeta(&fields, &ids),
            Request::Counts => self.counts_reply(),
            Request::Info => self.info_reply(),
            Request::UpdateTier(args) => self.update_tier(args, now),
            Request::Progress { id, existing } => self.progress(id, existing),
            Request::RetryMissing {
                id,
                now: client_now,
                missing_base,
                catch_all_tier,
                catch_all_interval,
                unpublished_retries,
            } => {
                if let Err(err) = self.check_tier(catch_all_tier) {
                    return err;
                }
                self.retry_missing(
                    id,
                    client_now,
                    missing_base,
                    catch_all_tier,
                    catch_all_interval,
                    unpublished_retries,
                )
            }
            Request::Backoff { id, seconds } => self.backoff(id, seconds, now),
            Request::Mark {
                id,
                state,
                note,
                last_error,
                extras,
            } => self.mark(id, state, note, last_error, &extras, now),
            Request::Unmark { id, score, tier } => {
                self.unmark(id, score, tier, now)
            }
            Request::Force { id, mode, source } => {
                self.force(id, mode, source, now)
            }
            Request::ClearForce { id } => self.clear_force(id),
            Request::MarkPartial {
                id,
                last_error,
                retry_seconds,
                max_retries,
                expected,
            } => self.mark_partial(
                id,
                last_error,
                retry_seconds,
                max_retries,
                expected,
                now,
            ),
            Request::MarkSoft {
                id,
                last_error,
                hard_threshold,
                retry_seconds,
            } => self.mark_soft(
                id,
                last_error,
                hard_threshold,
                retry_seconds,
                now,
            ),
            Request::NotFoundConfirmed {
                id,
                last_error,
                threshold,
                retry_seconds,
            } => self.not_found_confirmed(
                id,
                last_error,
                threshold,
                retry_seconds,
                now,
            ),
            Request::UpdateParked { id, state, extras } => {
                self.update_parked(id, state, &extras)
            }
            Request::Snapshot => {
                unreachable!("snapshots are dispatched as Reply::Snapshot")
            }
            Request::ImportBegin => crate::import::begin(self),
            Request::ImportBatch { rows } => {
                let tiers: u8 = self.config().tiers;
                crate::import::batch(self, &rows, tiers)
            }
            Request::ImportEnd => crate::import::end(self, now),
            Request::ImportAbort => crate::import::abort(self),
            Request::SchedStats
            | Request::ReapSoft
            | Request::IterState { .. }
            | Request::TopState { .. }
            | Request::SearchMeta { .. } => {
                unreachable!("scan commands are dispatched as ScanJob")
            }
        }
    }

    fn enqueue(
        &mut self,
        id: ChannelId,
        mode: EnqueueMode,
        source: SourceSpec,
        priority: bool,
        tier: u8,
        now: u32,
    ) -> Value {
        if let Err(err) = self.check_tier(tier) {
            return err;
        }
        let current: Option<crate::store::Channel> = self.store.get(id);
        if let Some(channel) = &current
            && channel.rec.state.is_terminal()
        {
            return match mode {
                EnqueueMode::Scheduled => Value::Int(0),
                EnqueueMode::New => bulk("terminal"),
            };
        }
        if mode == EnqueueMode::New {
            if current.is_some() {
                return bulk("known");
            }
            return self.enqueue_create(id, &source, tier, now);
        }
        // scheduled: a queued channel is a no-op, even with priority.
        if let Some(channel) = &current
            && is_queued(&channel.rec, &self.leases, id)
        {
            return Value::Int(1);
        }

        let (mut rec, existed) = match &current {
            Some(channel) => (channel.rec, true),
            None => (created_record(tier, &source, now), false),
        };
        rec.state = State::Scheduled;
        rec.next_due = if priority { 0 } else { now };
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let due: u32 = rec.next_due;
        let seq: u32 = rec.sched_seq;
        let tier: u8 = self.sched_tier(rec.tier);

        let mut entries: Vec<Entry> =
            vec![Entry::Put { id, rec }, Entry::Sched { tier, id, due, seq }];
        if !existed && let Some(blob) = source_blob(id, &source) {
            entries.push(blob);
        }
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if let Err(err) = self.schedule.add(tier, id, due, seq, now) {
                    return resp_error(err);
                }
                if leased {
                    self.leases.end(id);
                }
                Value::Int(1)
            }
        }
    }

    /// ENQUEUE new: create a record for a channel the store has never
    /// seen, at due now, in the command's tier.
    fn enqueue_create(
        &mut self,
        id: ChannelId,
        source: &SourceSpec,
        tier: u8,
        now: u32,
    ) -> Value {
        let mut rec: Record = created_record(tier, source, now);
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        rec.sched_seq = 1;
        rec.next_due = now;
        let seq: u32 = rec.sched_seq;
        let mut entries: Vec<Entry> = vec![
            Entry::Put { id, rec },
            Entry::Sched {
                tier,
                id,
                due: now,
                seq,
            },
        ];
        if let Some(blob) = source_blob(id, source) {
            entries.push(blob);
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if let Err(err) = self.schedule.add(tier, id, now, seq, now) {
                    return resp_error(err);
                }
                bulk("enqueued")
            }
        }
    }

    fn promote(
        &mut self,
        id: ChannelId,
        tier: u8,
        fields: Vec<(String, String)>,
        now: u32,
    ) -> Value {
        if let Err(err) = self.check_tier(tier) {
            return err;
        }
        let current: Option<crate::store::Channel> = self.store.get(id);
        if let Some(channel) = &current
            && channel.rec.state.is_terminal()
        {
            return Value::Int(0);
        }
        let mut rec: Record = match &current {
            Some(channel) => channel.rec,
            None => Record {
                tier,
                ..Record::default()
            },
        };
        let mut blob_sets: Vec<(BlobField, Option<String>)> = Vec::new();

        for (name, value) in &fields {
            match name.as_str() {
                // Forced by the command, or has no place in the record.
                "channel_id" | "listing_bucket" | "resolve_attempts"
                | "state" => continue,
                // The handle blob is forced, not carried.
                "handle" => continue,
                _ => {}
            }
            if name == "source" {
                if rec.source == Source::Unknown {
                    match Source::from_name(value) {
                        Some(Source::Other) | None => {
                            rec.source = Source::Other;
                            blob_sets.push((
                                BlobField::SourceLabel,
                                Some(value.clone()),
                            ));
                        }
                        Some(fixed) => {
                            rec.source = fixed;
                            blob_sets.push((BlobField::SourceLabel, None));
                        }
                    }
                }
                continue;
            }
            if FIELD_MAP.iter().any(|(key, _)| key == name) {
                if record_has_field(&rec, name) {
                    continue;
                }
                if let Err(err) = rec.set_field(name, value) {
                    return resp_error(format!(
                        "invalid value for field {name}: {err}"
                    ));
                }
                continue;
            }
            let Some(blob): Option<BlobField> = BlobField::from_name(name)
            else {
                return resp_error(format!("unknown field {name}"));
            };
            let present: bool = current
                .as_ref()
                .and_then(|channel| channel.blobs.get(blob))
                .is_some();
            if !present {
                blob_sets.push((blob, Some(value.clone())));
            }
        }

        // Forced: state scheduled and the carried handle.
        rec.state = State::Scheduled;
        if let Some((_, handle)) =
            fields.iter().find(|(name, _)| name == "handle")
        {
            blob_sets.push((BlobField::Handle, Some(handle.clone())));
        }

        let was_queued: bool = current
            .as_ref()
            .is_some_and(|channel| is_queued(&channel.rec, &self.leases, id));
        let leased: bool = self.leases.is_leased(id);
        if !was_queued {
            // ZADD NX: not queued, so schedule now and bump the
            // sequence.
            rec.next_due = now;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            rec.sched_seq = rec.sched_seq.wrapping_add(1);
        }
        let due: u32 = rec.next_due;
        let seq: u32 = rec.sched_seq;
        let tier: u8 = self.sched_tier(rec.tier);

        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for (field, value) in blob_sets {
            entries.push(Entry::Blob { id, field, value });
        }
        if !was_queued {
            entries.push(Entry::Sched { tier, id, due, seq });
            if leased {
                entries.push(Entry::LeaseEnd { id });
            }
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if was_queued {
                    return Value::Int(0);
                }
                if let Err(err) = self.schedule.add(tier, id, due, seq, now) {
                    return resp_error(err);
                }
                if leased {
                    self.leases.end(id);
                }
                Value::Int(1)
            }
        }
    }

    fn pop(&mut self, n: usize, tiers: &[u8], now: u32) -> Value {
        let popped: Vec<(ChannelId, u8)> = {
            let Owner {
                store,
                schedule,
                leases,
                ..
            } = self;
            let mut live = |id: ChannelId, _tier: u8, due: u32, seq: u32| {
                record_is_live(store, id, due, seq)
            };
            schedule.pop(tiers, n, now, &mut live, &|id| leases.is_leased(id))
        };
        if popped.is_empty() {
            return pop_reply(&[]);
        }

        // Back-pressure is checked in `handle` before dispatch, from
        // the store's fill, so a refused POP never reaches here.
        let lease_seconds: u32 = self.config().lease_seconds;
        let deadline: u32 = now.saturating_add(lease_seconds);
        let base: u64 = self.leases.next_token();
        let mut entries: Vec<Entry> = Vec::with_capacity(popped.len());
        for (index, &(id, tier)) in popped.iter().enumerate() {
            let token: u64 = base + index as u64;
            entries.push(Entry::LeaseGrant {
                id,
                tier,
                deadline,
                token,
            });
        }
        match self.store.commit(entries) {
            Err(err) => {
                // Roll the popped entries back onto the heap; the near
                // segment still holds them, so a restart would see them
                // too.
                for &(id, tier) in &popped {
                    if let Some(channel) = self.store.get(id) {
                        self.schedule.requeue(
                            tier,
                            id,
                            channel.rec.next_due,
                            channel.rec.sched_seq,
                        );
                    }
                }
                commit_error(err)
            }
            Ok(_) => {
                let mut granted: Vec<(ChannelId, u8, u64)> =
                    Vec::with_capacity(popped.len());
                for &(id, tier) in &popped {
                    let token: u64 = self.leases.grant(id, tier, deadline);
                    granted.push((id, tier, token));
                }
                pop_reply(&granted)
            }
        }
    }

    fn release(
        &mut self,
        id: ChannelId,
        token: u64,
        delay_seconds: u32,
        now: u32,
    ) -> Value {
        if self.leases.holder(id) != Some(token) {
            return Value::Int(0);
        }
        let Some(channel) = self.store.get(id) else {
            return match self.store.commit(vec![Entry::LeaseEnd { id }]) {
                Err(err) => commit_error(err),
                Ok(_) => {
                    self.leases.end(id);
                    Value::Int(0)
                }
            };
        };
        if channel.rec.state != State::Scheduled {
            return match self.store.commit(vec![Entry::LeaseEnd { id }]) {
                Err(err) => commit_error(err),
                Ok(_) => {
                    self.leases.end(id);
                    Value::Int(0)
                }
            };
        }
        let mut rec: Record = channel.rec;
        let due: u32 = now.saturating_add(delay_seconds);
        rec.next_due = due;
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        // The record keeps its tier; only the schedule tier is mapped.
        let tier: u8 = self.sched_tier(rec.tier);
        let entries: Vec<Entry> = vec![
            Entry::Put { id, rec },
            Entry::Sched {
                tier,
                id,
                due,
                seq,
            },
            Entry::LeaseEnd { id },
        ];
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                self.leases.end(id);
                if let Err(err) = self.schedule.add(tier, id, due, seq, now) {
                    return resp_error(err);
                }
                Value::Int(1)
            }
        }
    }

    /// Reject a tier argument the schedule has no queue for.
    pub(crate) fn check_tier(&self, tier: u8) -> Result<(), Value> {
        if tier >= self.config().tiers {
            return Err(resp_error(format!(
                "tier {tier} out of range: {} tiers",
                self.config().tiers
            )));
        }
        Ok(())
    }

    /// The schedule tier for a stored record: a tier the schedule has
    /// no queue for (the tier count was lowered) maps to tier 0.
    pub(crate) fn sched_tier(&self, tier: u8) -> u8 {
        if tier >= self.config().tiers { 0 } else { tier }
    }

    fn touch(&mut self, id: ChannelId, token: u64, now: u32) -> Value {
        if self.leases.holder(id) != Some(token) {
            return Value::Int(0);
        }
        let tier: u8 = self.leases.tier(id).unwrap_or(0);
        let deadline: u32 = now.saturating_add(self.config().lease_seconds);
        let entry: Entry = Entry::LeaseGrant {
            id,
            tier,
            deadline,
            token,
        };
        match self.store.commit(vec![entry]) {
            Err(err) => commit_error(err),
            Ok(_) => {
                self.leases.touch(id, token, deadline);
                Value::Int(1)
            }
        }
    }

    fn getmeta(&self, id: ChannelId) -> Value {
        let Some(channel) = self.store.get(id) else {
            return Value::Map(Vec::new());
        };
        Value::Map(meta_pairs(&channel))
    }

    fn setmeta(&mut self, id: ChannelId, fields: &[(String, String)]) -> Value {
        let Some(channel) = self.store.get(id) else {
            return Value::Int(0);
        };
        let mut rec: Record = channel.rec;
        let mut blob_sets: Vec<(BlobField, Option<String>)> = Vec::new();
        // Validate and stage every pair before anything is written, so
        // an error later in the list leaves the record untouched.
        for (name, value) in fields {
            if RESERVED_FIELDS.contains(&name.as_str()) {
                return resp_error(format!("reserved field {name}"));
            }
            if DERIVED_FIELDS.contains(&name.as_str()) {
                return resp_error(format!("derived field {name}"));
            }
            if name == "source" {
                apply_source(&mut rec, value, &mut blob_sets);
                continue;
            }
            if FIELD_MAP.iter().any(|(key, _)| key == name) {
                if let Err(err) = rec.set_field(name, value) {
                    return resp_error(format!(
                        "invalid value for field {name}: {err}"
                    ));
                }
                continue;
            }
            let Some(field) = BlobField::from_name(name) else {
                return resp_error(format!("unknown field {name}"));
            };
            let mut probe: Blobs = channel.blobs.clone();
            if let Err(err) = probe.set(field, value) {
                return resp_error(format!(
                    "invalid value for field {name}: {err}"
                ));
            }
            blob_sets.push((field, Some(value.clone())));
        }
        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for (field, value) in blob_sets {
            entries.push(Entry::Blob { id, field, value });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => ok_reply(),
        }
    }

    fn delmeta(&mut self, id: ChannelId, fields: &[String]) -> Value {
        let Some(channel) = self.store.get(id) else {
            return Value::Int(0);
        };
        let mut rec: Record = channel.rec;
        let mut blob_deletes: Vec<BlobField> = Vec::new();
        for name in fields {
            if RESERVED_FIELDS.contains(&name.as_str()) {
                return resp_error(format!("reserved field {name}"));
            }
            if DERIVED_FIELDS.contains(&name.as_str()) {
                return resp_error(format!("derived field {name}"));
            }
            if name == "source" {
                rec.source = Source::Unknown;
                blob_deletes.push(BlobField::SourceLabel);
                continue;
            }
            if FIELD_MAP.iter().any(|(key, _)| key == name) {
                if let Err(err) = rec.clear_field(name) {
                    return resp_error(format!("{err} field {name}"));
                }
                continue;
            }
            let Some(field) = BlobField::from_name(name) else {
                return resp_error(format!("unknown field {name}"));
            };
            blob_deletes.push(field);
        }
        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for field in blob_deletes {
            entries.push(Entry::Blob {
                id,
                field,
                value: None,
            });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => ok_reply(),
        }
    }

    fn getstate(&self, id: ChannelId) -> Value {
        match self.store.get(id) {
            Some(channel) => bulk(channel.rec.state.name()),
            None => Value::Bulk(None),
        }
    }

    fn mgetmeta(&self, fields: &[String], ids: &[ChannelId]) -> Value {
        let items: Vec<Value> = ids
            .iter()
            .map(|&id| match self.store.get(id) {
                None => Value::Bulk(None),
                Some(channel) => Value::Array(Some(
                    fields
                        .iter()
                        .map(|name| match read_meta_field(&channel, name) {
                            Some(value) => bulk(&value),
                            None => Value::Bulk(None),
                        })
                        .collect(),
                )),
            })
            .collect();
        Value::Array(Some(items))
    }

    fn counts_reply(&self) -> Value {
        let counts: &crate::counts::Counts = self.store.counts();
        let leased: Vec<u64> = self.leases.leased_by_tier();
        let mut pairs: Vec<(Value, Value)> = Vec::new();
        for state in ALL_STATES {
            if state == State::Scheduled {
                continue;
            }
            let count: u64 = counts.by_state[state as usize];
            pairs.push((
                meta_key(&format!("state:{}", state.name())),
                int_value(count),
            ));
        }
        let due_total: u64 = counts.due_by_tier.iter().sum();
        let leased_total: u64 = leased.iter().sum();
        pairs.push((
            meta_key("state:scheduled"),
            int_value(due_total.saturating_sub(leased_total)),
        ));
        for tier in 0..usize::from(self.config().tiers) {
            let due: u64 = counts.due_by_tier.get(tier).copied().unwrap_or(0);
            let held: u64 = leased.get(tier).copied().unwrap_or(0);
            pairs.push((
                meta_key(&format!("tier:{tier}")),
                int_value(due.saturating_sub(held)),
            ));
        }
        for (&(tier, status), &count) in &counts.listing {
            pairs.push((
                meta_key(&format!("listing:{tier}:{}", status.name())),
                int_value(count),
            ));
        }
        Value::Map(pairs)
    }

    fn info_reply(&self) -> Value {
        Value::Map(self.info_pairs())
    }

    /// The INFO fields as `(name, value)` pairs, including the
    /// delta/WAL fill and caps and the refusal count.
    pub fn info_pairs(&self) -> Vec<(Value, Value)> {
        let counts: &crate::counts::Counts = self.store.counts();
        let records: u64 = counts.by_state.iter().sum();
        let leased: Vec<u64> = self.leases.leased_by_tier();
        let due_total: u64 = counts.due_by_tier.iter().sum();
        let leased_total: u64 = leased.iter().sum();
        let caps: Caps = self.config().caps;
        vec![
            (
                meta_key("imported_at"),
                Value::Int(i64::from(self.imported_at().unwrap_or(0))),
            ),
            (meta_key("records"), int_value(records)),
            (meta_key("tiers"), int_value(u64::from(self.config().tiers))),
            (
                meta_key("queued"),
                int_value(due_total.saturating_sub(leased_total)),
            ),
            (meta_key("leased"), int_value(leased_total)),
            (meta_key("delta_bytes"), int_value(self.store.delta_bytes())),
            (meta_key("delta_cap"), int_value(caps.delta_hard)),
            (meta_key("wal_bytes"), int_value(self.store.wal_bytes())),
            (meta_key("wal_cap"), int_value(caps.wal_hard)),
            (meta_key("busy_replies"), int_value(self.busy_replies())),
            (meta_key("delayed_release"), Value::Int(1)),
        ]
    }
}

/// Every state, in `State` discriminant order.
const ALL_STATES: [State; 14] = [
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

pub(crate) fn int_value(value: u64) -> Value {
    Value::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

pub(crate) fn meta_key(name: &str) -> Value {
    Value::Bulk(Some(name.as_bytes().to_vec()))
}

pub(crate) fn ok_reply() -> Value {
    Value::Simple("OK".to_string())
}

/// The read view of one field: the record's value, or the `source`
/// label when the record's source is `other`, or a blob.
pub(crate) fn read_view(channel: &Channel, name: &str) -> Option<String> {
    if name == "source" {
        if channel.rec.source == Source::Other
            && let Some(label) = channel.blobs.get(BlobField::SourceLabel)
        {
            return Some(label.to_string());
        }
        return channel.rec.field("source");
    }
    if let Some(value) = channel.rec.field(name) {
        return Some(value);
    }
    BlobField::from_name(name)
        .and_then(|field| channel.blobs.get(field))
        .map(str::to_string)
}

/// The reader view of one field for `MGETMETA`: each count is the meta
/// count when present, else the parked count.
fn read_meta_field(channel: &Channel, name: &str) -> Option<String> {
    match name {
        "subscriber_count" => channel
            .rec
            .field("subscriber_count")
            .or_else(|| channel.rec.field("parked_subscriber_count")),
        "video_count" => channel
            .rec
            .field("video_count")
            .or_else(|| channel.rec.field("parked_video_count")),
        "view_count" => channel
            .rec
            .field("view_count")
            .or_else(|| channel.rec.field("parked_view_count")),
        _ => read_view(channel, name),
    }
}

/// Every present field of a channel's read view plus its blobs, as a
/// RESP map of bulk strings. `source` is the label when the record's
/// source is `other`.
pub(crate) fn meta_pairs(channel: &Channel) -> Vec<(Value, Value)> {
    let mut names: Vec<String> =
        Vec::with_capacity(FIELD_MAP.len() + BlobField::ALL.len() + 3);
    for (name, _) in FIELD_MAP {
        names.push((*name).to_string());
    }
    for name in ["state", "tier", "next_due"] {
        names.push(name.to_string());
    }
    for field in BlobField::ALL {
        if field == BlobField::SourceLabel {
            continue;
        }
        names.push(field.name().to_string());
    }
    let mut pairs: Vec<(Value, Value)> = Vec::with_capacity(names.len());
    for name in names {
        if let Some(value) = read_view(channel, &name) {
            pairs.push((meta_key(&name), bulk(&value)));
        }
    }
    pairs
}

/// Set the `source` field: a fixed name clears the label blob, an
/// open-ended value keeps it.
fn apply_source(
    rec: &mut Record,
    value: &str,
    blob_sets: &mut Vec<(BlobField, Option<String>)>,
) {
    match Source::from_name(value) {
        Some(Source::Other) | None => {
            rec.source = Source::Other;
            blob_sets.push((BlobField::SourceLabel, Some(value.to_string())));
        }
        Some(fixed) => {
            rec.source = fixed;
            blob_sets.push((BlobField::SourceLabel, None));
        }
    }
}

/// The refusal reply for a write at the hard cap: a `BUSY` error, not
/// an `ERR` the client would treat as a bug.
fn busy_reply() -> Value {
    busy("store full")
}

/// A refusal the client should retry rather than treat as a bug:
/// `-BUSY <message>` on the wire.
fn busy(message: &str) -> Value {
    Value::Error(format!("BUSY {message}"))
}

/// The POP reply at the cap: `[retry_after_seconds, []]`.
fn pop_retry_reply(retry_after_seconds: u32) -> Value {
    Value::Array(Some(vec![
        Value::Int(i64::from(retry_after_seconds)),
        Value::Array(Some(Vec::new())),
    ]))
}

/// A POP reply: `[0, [[id, tier, token] …]]`.
fn pop_reply(granted: &[(ChannelId, u8, u64)]) -> Value {
    let items: Vec<Value> = granted
        .iter()
        .map(|&(id, tier, token)| {
            Value::Array(Some(vec![
                bulk(&id.to_string()),
                Value::Int(i64::from(tier)),
                Value::Int(token as i64),
            ]))
        })
        .collect();
    Value::Array(Some(vec![Value::Int(0), Value::Array(Some(items))]))
}

#[cfg(test)]
#[path = "commands_tests.rs"]
mod tests;
