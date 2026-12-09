//! Background scans: `ITERSTATE`, `TOPSTATE`, `SEARCHMETA`, the
//! `SCHEDSTATS` numbers and the `REAPSOFT` scan phase.
//!
//! [`ScanJob`] owns a [`ScanView`] (a point-in-time clone of the
//! store's per-partition `Arc`s) and everything else the scan needs, so
//! it runs on a blocking thread with no access to the owner. The owner
//! builds it with [`crate::commands::Owner::dispatch`] and either runs
//! it inline (`Owner::handle`, tests) or hands it to
//! `tokio::task::spawn_blocking` (the server loop).
//!
//! `SCHEDSTATS` is an estimate: the owner captures each schedule file's
//! path and current length and the scan reads at most that many bytes,
//! so the reply is a point-in-time count, not an atomic one.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

use backlog_core::resp::Value;

use crate::blobs::{BlobField, Blobs};
use crate::commands::{bulk, meta_key, meta_pairs, read_view};
use crate::id::ChannelId;
use crate::record::{Flags, Record, State};
use crate::schedule::{TierStats, read_stats_entries};
use crate::store::{Channel, ScanView};

/// Where a paged scan resumes.
///
/// The wire form is `"0"` for the start (and the done marker) and
/// `"<partition>:<last id>"` while a page is followed by more records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cursor {
    /// Start at the first record, or the scan is done.
    Start,
    /// Resume strictly after this ID in this partition.
    After {
        /// Partition of the last returned record.
        partition: u8,
        /// ID of the last returned record.
        id: ChannelId,
    },
}

impl Cursor {
    /// Parse the wire form; `"0"` starts a walk.
    pub fn parse(value: &str) -> Result<Cursor, String> {
        if value == "0" {
            return Ok(Cursor::Start);
        }
        let Some((partition, id)) = value.split_once(':') else {
            return Err(format!(
                "bad cursor {value:?}: expected 0 or <partition>:<id>"
            ));
        };
        let partition: u8 = partition.parse().map_err(|_| {
            format!("bad cursor {value:?}: bad partition {partition:?}")
        })?;
        let id: ChannelId = ChannelId::parse(id)
            .map_err(|err| format!("bad cursor {value:?}: {err}"))?;
        if id.partition() != partition {
            return Err(format!(
                "bad cursor {value:?}: id is not in partition {partition}"
            ));
        }
        Ok(Cursor::After { partition, id })
    }

    /// Resume after *id*.
    pub fn at(id: ChannelId) -> Cursor {
        Cursor::After {
            partition: id.partition(),
            id,
        }
    }

    /// The wire form.
    pub fn to_wire(&self) -> String {
        match self {
            Cursor::Start => "0".to_string(),
            Cursor::After { partition, id } => {
                format!("{partition}:{id}")
            }
        }
    }

    fn start_partition(&self) -> usize {
        match self {
            Cursor::Start => 0,
            Cursor::After { partition, .. } => usize::from(*partition),
        }
    }

    fn after(&self, partition: usize) -> Option<ChannelId> {
        match self {
            Cursor::After { partition: p, id }
                if usize::from(*p) == partition =>
            {
                Some(*id)
            }
            _ => None,
        }
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(&self.to_wire())
    }
}

/// A `SEARCHMETA` field: Python's three searchable names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaField {
    /// The `handle` blob.
    Handle,
    /// The channel ID itself.
    ChannelId,
    /// The `name` blob.
    Name,
}

impl MetaField {
    /// The field for its wire name; `None` for anything else.
    pub fn from_name(name: &str) -> Option<MetaField> {
        Some(match name {
            "handle" => MetaField::Handle,
            "channel_id" => MetaField::ChannelId,
            "name" => MetaField::Name,
            _ => return None,
        })
    }

    /// Whether the record matches *glob* on this field.
    fn matches(self, id: ChannelId, blobs: Option<&Blobs>, glob: &str) -> bool {
        match self {
            MetaField::ChannelId => glob_match(glob, &id.to_string()),
            MetaField::Handle => blobs
                .and_then(|blobs| blobs.get(BlobField::Handle))
                .is_some_and(|value| glob_match(glob, value)),
            MetaField::Name => blobs
                .and_then(|blobs| blobs.get(BlobField::Name))
                .is_some_and(|value| glob_match(glob, value)),
        }
    }
}

/// What `ITERSTATE` filters out on its way through a state.
#[derive(Clone, Default)]
pub struct IterFilter {
    /// Only records whose tier is this one.
    pub tier: Option<u8>,
    /// Only records whose `checked_at` is older than this.
    pub checked_before: Option<u32>,
    /// Channels a worker holds a lease on; skipped for `Scheduled`.
    pub leased: HashSet<ChannelId>,
}

/// One scan's task, detached from the owner.
pub struct ScanJob {
    view: ScanView,
    task: ScanTask,
    /// Set by the server when the client that asked for this scan went
    /// away. The scan stops at its next checkpoint instead of running
    /// to the end for a reply nobody will read, and gives its slot
    /// back.
    cancel: Option<Arc<AtomicBool>>,
}

enum ScanTask {
    IterState {
        state: State,
        cursor: Cursor,
        count: usize,
        filter: IterFilter,
        fields: Vec<String>,
    },
    TopState {
        state: State,
        n: usize,
        checked_before: u32,
    },
    SearchMeta {
        field: MetaField,
        glob: String,
        cursor: Cursor,
        count: usize,
    },
    SchedStats {
        stats: Vec<TierStats>,
        leased: Vec<u64>,
        tiers: usize,
    },
    ReapSoft {
        now: u32,
    },
}

/// What a finished scan hands back.
pub enum ScanOutcome {
    /// A ready RESP reply.
    Reply(Value),
    /// `REAPSOFT` phase one: the channels due at `now`. The owner
    /// applies the (re-checking) commit phase.
    ReapDue {
        /// Channels the scan saw as due.
        due: Vec<ChannelId>,
        /// The server clock the scan used.
        now: u32,
    },
}

impl ScanJob {
    /// A paged `ITERSTATE` walk.
    pub fn iter_state(
        view: ScanView,
        state: State,
        cursor: Cursor,
        count: usize,
        filter: IterFilter,
        fields: Vec<String>,
    ) -> ScanJob {
        ScanJob {
            view,
            task: ScanTask::IterState {
                state,
                cursor,
                count,
                filter,
                fields,
            },
            cancel: None,
        }
    }

    /// A `TOPSTATE` ranking.
    pub fn top_state(
        view: ScanView,
        state: State,
        n: usize,
        checked_before: u32,
    ) -> ScanJob {
        ScanJob {
            view,
            task: ScanTask::TopState {
                state,
                n,
                checked_before,
            },
            cancel: None,
        }
    }

    /// A `SEARCHMETA` walk.
    pub fn search_meta(
        view: ScanView,
        field: MetaField,
        glob: String,
        cursor: Cursor,
        count: usize,
    ) -> ScanJob {
        ScanJob {
            view,
            task: ScanTask::SearchMeta {
                field,
                glob,
                cursor,
                count,
            },
            cancel: None,
        }
    }

    /// The `SCHEDSTATS` numbers.
    pub fn sched_stats(
        view: ScanView,
        stats: Vec<TierStats>,
        leased: Vec<u64>,
        tiers: usize,
    ) -> ScanJob {
        ScanJob {
            view,
            task: ScanTask::SchedStats {
                stats,
                leased,
                tiers,
            },
            cancel: None,
        }
    }

    /// The `REAPSOFT` scan phase.
    pub fn reap_soft(view: ScanView, now: u32) -> ScanJob {
        ScanJob {
            view,
            task: ScanTask::ReapSoft { now },
            cancel: None,
        }
    }

    /// Let the server stop this job when its client goes away.
    pub fn set_cancel(&mut self, flag: Arc<AtomicBool>) {
        self.cancel = Some(flag);
    }

    /// Run the job on the calling thread and return a RESP reply.
    ///
    /// For `REAPSOFT` the reply lists the due IDs; the server loop uses
    /// [`ScanJob::run_outcome`] instead so it can apply the commit
    /// phase on the owner.
    pub fn run(self) -> Value {
        match self.run_outcome() {
            ScanOutcome::Reply(value) => value,
            ScanOutcome::ReapDue { due, .. } => Value::Array(Some(
                due.iter().map(|id| bulk(&id.to_string())).collect(),
            )),
        }
    }

    /// Run the job and return its typed result. Pure and blocking-safe:
    /// the job owns every `Arc` it reads.
    pub fn run_outcome(self) -> ScanOutcome {
        let ScanJob { view, task, cancel } = self;
        let stop: Option<&AtomicBool> = cancel.as_deref();
        let view: &ScanView = &view;
        match task {
            ScanTask::IterState {
                state,
                cursor,
                count,
                filter,
                fields,
            } => ScanOutcome::Reply(iter_state(
                view, state, &cursor, count, &filter, &fields, stop,
            )),
            ScanTask::TopState {
                state,
                n,
                checked_before,
            } => ScanOutcome::Reply(top_state(
                view, state, n, checked_before, stop,
            )),
            ScanTask::SearchMeta {
                field,
                glob,
                cursor,
                count,
            } => ScanOutcome::Reply(search_meta(
                view, field, &glob, &cursor, count, stop,
            )),
            ScanTask::SchedStats {
                stats,
                leased,
                tiers,
            } => ScanOutcome::Reply(sched_stats(
                view, &stats, &leased, tiers, stop,
            )),
            ScanTask::ReapSoft { now } => ScanOutcome::ReapDue {
                due: reap_due(view, now, stop),
                now,
            },
        }
    }
}

/// The reply an abandoned scan hands back; nobody reads it, the
/// connection that asked has already been told to retry.
fn cancelled_reply() -> Value {
    Value::Error("ERR scan cancelled".to_string())
}

/// A stop predicate: `Some(flag)` when the server abandoned the scan.
fn stopped(stop: Option<&AtomicBool>) -> bool {
    stop.is_some_and(|flag| flag.load(AtomicOrdering::Relaxed))
}

/// `CHANNEL.ITERSTATE`: one page of records in *state*.
fn iter_state(
    view: &ScanView,
    state: State,
    cursor: &Cursor,
    count: usize,
    filter: &IterFilter,
    fields: &[String],
    stop: Option<&AtomicBool>,
) -> Value {
    if count == 0 {
        return page(&cursor.to_wire(), Vec::new());
    }
    let mut items: Vec<Value> = Vec::new();
    let mut last: Option<ChannelId> = None;
    let mut more: bool = false;
    'pages: for partition in cursor.start_partition()..view.partitions() {
        if stopped(stop) {
            break 'pages;
        }
        let after: Option<ChannelId> = cursor.after(partition);
        let mut stop: bool = false;
        view.for_each_in_partition(partition, after, |id, rec, blobs| {
            if items.len() == count {
                more = true;
                stop = true;
                return false;
            }
            if rec.state != state {
                return true;
            }
            // A leased channel is out with a worker: the Redis-backed
            // queue lists the zset, which a pop removes from.
            if state == State::Scheduled && filter.leased.contains(&id) {
                return true;
            }
            if let Some(tier) = filter.tier {
                if rec.tier != tier {
                    return true;
                }
                // `iter_scheduled` walks the queue of one tier: a
                // scheduled record with no pending entry (no respawn,
                // or awaiting a merge) is not in it.
                if state == State::Scheduled
                    && !rec.flags.contains(Flags::HAS_NEXT_DUE)
                {
                    return true;
                }
            }
            if let Some(ts) = filter.checked_before
                && rec.checked_at != 0
                && rec.checked_at >= ts
            {
                return true;
            }
            items.push(record_item(id, rec, blobs, fields));
            last = Some(id);
            true
        });
        if stop {
            break 'pages;
        }
    }
    page(&next_cursor(last, more), items)
}

/// `CHANNEL.TOPSTATE`: up to *n* records ranked for the low-subs
/// re-check.
fn top_state(
    view: &ScanView,
    state: State,
    n: usize,
    checked_before: u32,
    stop: Option<&AtomicBool>,
) -> Value {
    let mut items: Vec<Value> = Vec::new();
    if n == 0 {
        return Value::Array(Some(items));
    }
    // A bounded heap keeps the n best candidates; peek() is the worst
    // one, which the next push evicts. No full sort is needed.
    let mut heap: BinaryHeap<TopItem> = BinaryHeap::with_capacity(n + 1);
    for partition in 0..view.partitions() {
        if stopped(stop) {
            break;
        }
        view.for_each_in_partition(partition, None, |id, rec, _| {
            if rec.state != state {
                return true;
            }
            if rec.checked_at != 0 && rec.checked_at >= checked_before {
                return true;
            }
            heap.push(TopItem {
                checked: rec.checked_at != 0,
                subs: rec.meta_subs.get().or(rec.parked_subs.get()),
                id,
            });
            if heap.len() > n {
                heap.pop();
            }
            true
        });
    }
    let mut ranked: Vec<TopItem> = heap.into_vec();
    ranked.sort();
    for item in ranked {
        let rec: Record = match view.get(item.id) {
            Some(channel) => channel.rec,
            None => continue,
        };
        items.push(top_item(item.id, &rec));
    }
    Value::Array(Some(items))
}

/// `CHANNEL.SEARCHMETA`: IDs whose named field matches *glob*.
fn search_meta(
    view: &ScanView,
    field: MetaField,
    glob: &str,
    cursor: &Cursor,
    count: usize,
    stop: Option<&AtomicBool>,
) -> Value {
    if count == 0 {
        return page(&cursor.to_wire(), Vec::new());
    }
    let mut items: Vec<Value> = Vec::new();
    let mut examined: usize = 0;
    let mut last: Option<ChannelId> = None;
    let mut more: bool = false;
    'pages: for partition in cursor.start_partition()..view.partitions() {
        if stopped(stop) {
            break 'pages;
        }
        let after: Option<ChannelId> = cursor.after(partition);
        let mut stop: bool = false;
        view.for_each_in_partition(partition, after, |id, _rec, blobs| {
            if examined == count {
                more = true;
                stop = true;
                return false;
            }
            examined += 1;
            last = Some(id);
            if field.matches(id, blobs, glob) {
                items.push(bulk(&id.to_string()));
            }
            true
        });
        if stop {
            break 'pages;
        }
    }
    page(&next_cursor(last, more), items)
}

/// `CHANNEL.SCHEDSTATS`: live, leased and queued entries per tier.
fn sched_stats(
    view: &ScanView,
    stats: &[TierStats],
    leased: &[u64],
    tiers: usize,
    stop: Option<&AtomicBool>,
) -> Value {
    let mut pairs: Vec<(Value, Value)> = Vec::new();
    for tier in 0..tiers {
        let mut live: u64 = 0;
        if let Some(tier_stats) = stats.get(tier) {
            for file in &tier_stats.files {
                if stopped(stop) {
                    return cancelled_reply();
                }
                for (seen, (due, id, seq)) in
                    read_stats_entries(file).into_iter().enumerate()
                {
                    if seen % 65_536 == 0 && stopped(stop) {
                        return cancelled_reply();
                    }
                    if view.is_live(ChannelId(id), due, seq) {
                        live += 1;
                    }
                }
            }
        }
        let held: u64 = leased.get(tier).copied().unwrap_or(0);
        pairs.push((meta_key(&format!("tier:{tier}:live")), int_value(live)));
        pairs.push((meta_key(&format!("tier:{tier}:leased")), int_value(held)));
        pairs.push((
            meta_key(&format!("tier:{tier}:queued")),
            int_value(live.saturating_sub(held)),
        ));
    }
    Value::Map(pairs)
}

/// The `REAPSOFT` scan: every `soft_unavailable` channel due at *now*.
fn reap_due(
    view: &ScanView,
    now: u32,
    stop: Option<&AtomicBool>,
) -> Vec<ChannelId> {
    let mut due: Vec<ChannelId> = Vec::new();
    for partition in 0..view.partitions() {
        if stopped(stop) {
            break;
        }
        view.for_each_in_partition(partition, None, |id, rec, _| {
            if rec.state == State::SoftUnavailable && rec.next_retry <= now {
                due.push(id);
            }
            true
        });
    }
    due
}

/// One `TOPSTATE` candidate and its ranking key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TopItem {
    checked: bool,
    subs: Option<u32>,
    id: ChannelId,
}

impl TopItem {
    /// Ascending output order: never checked first, then the largest
    /// subscriber count (absent last), ties by ID.
    fn key(&self) -> (bool, bool, Reverse<u32>, ChannelId) {
        (
            self.checked,
            self.subs.is_none(),
            Reverse(self.subs.unwrap_or(0)),
            self.id,
        )
    }
}

impl Ord for TopItem {
    fn cmp(&self, other: &TopItem) -> Ordering {
        // Natural key order: the max-heap's top is the worst
        // candidate, so the first push past `n` evicts it, and
        // sorting the survivors yields the reply order.
        self.key().cmp(&other.key())
    }
}

impl PartialOrd for TopItem {
    fn partial_cmp(&self, other: &TopItem) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// One `[id, {fields}]` `TOPSTATE` element: reader-view counts,
/// `checked_at` and the parked counts, present fields only.
fn top_item(id: ChannelId, rec: &Record) -> Value {
    let mut pairs: Vec<(Value, Value)> = Vec::new();
    if let Some(value) = rec.meta_subs.get().or(rec.parked_subs.get()) {
        pairs.push((meta_key("subscriber_count"), bulk(&value.to_string())));
    }
    if let Some(value) = rec.meta_views.get().or(rec.parked_views.get()) {
        pairs.push((meta_key("view_count"), bulk(&value.to_string())));
    }
    if rec.checked_at != 0 {
        pairs.push((meta_key("checked_at"), bulk(&rec.checked_at.to_string())));
    }
    if let Some(value) = rec.parked_subs.get() {
        pairs.push((
            meta_key("parked_subscriber_count"),
            bulk(&value.to_string()),
        ));
    }
    if let Some(value) = rec.parked_videos.get() {
        pairs.push((meta_key("parked_video_count"), bulk(&value.to_string())));
    }
    if let Some(value) = rec.parked_views.get() {
        pairs.push((meta_key("parked_view_count"), bulk(&value.to_string())));
    }
    Value::Array(Some(vec![bulk(&id.to_string()), Value::Map(pairs)]))
}

/// One `[id, {fields}]` `ITERSTATE` element.
fn record_item(
    id: ChannelId,
    rec: &Record,
    blobs: Option<&Blobs>,
    fields: &[String],
) -> Value {
    let channel: Channel = Channel {
        rec: *rec,
        blobs: blobs.cloned().unwrap_or_default(),
    };
    // No FIELDS: every present field, as GETMETA (Python's
    // `iter_parked` hands back the whole record).
    if fields.is_empty() {
        let pairs: Vec<(Value, Value)> = meta_pairs(&channel);
        return Value::Array(Some(vec![
            bulk(&id.to_string()),
            Value::Map(pairs),
        ]));
    }
    let mut pairs: Vec<(Value, Value)> = Vec::with_capacity(fields.len());
    for name in fields {
        if let Some(value) = read_view(&channel, name) {
            pairs.push((meta_key(name), bulk(&value)));
        }
    }
    Value::Array(Some(vec![bulk(&id.to_string()), Value::Map(pairs)]))
}

/// The wire cursor after a page: the last emitted ID while more
/// records remain, else `"0"`.
fn next_cursor(last: Option<ChannelId>, more: bool) -> String {
    match (more, last) {
        (true, Some(id)) => Cursor::at(id).to_wire(),
        _ => "0".to_string(),
    }
}

/// A paged reply: `[next_cursor, items]`.
fn page(cursor: &str, items: Vec<Value>) -> Value {
    Value::Array(Some(vec![bulk(cursor), Value::Array(Some(items))]))
}

fn int_value(value: u64) -> Value {
    Value::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

/// `fnmatch.fnmatchcase` semantics: `*`, `?`, `[seq]` and `[!seq]`,
/// case-sensitive. An unterminated `[` is a literal.
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();
    let mut p: usize = 0;
    let mut t: usize = 0;
    let mut star: Option<usize> = None;
    let mut star_text: usize = 0;
    while t < text.len() {
        let mut advanced: bool = false;
        if p < pattern.len() {
            match pattern[p] {
                '*' => {
                    star = Some(p);
                    star_text = t;
                    p += 1;
                    advanced = true;
                }
                '?' => {
                    p += 1;
                    t += 1;
                    advanced = true;
                }
                '[' => match match_class(&pattern, p, text[t]) {
                    Some((true, next)) => {
                        p = next;
                        t += 1;
                        advanced = true;
                    }
                    Some((false, _)) => {}
                    None => {
                        if pattern[p] == text[t] {
                            p += 1;
                            t += 1;
                            advanced = true;
                        }
                    }
                },
                literal => {
                    if literal == text[t] {
                        p += 1;
                        t += 1;
                        advanced = true;
                    }
                }
            }
        }
        if advanced {
            continue;
        }
        // Mismatch: let the last `*` absorb one more character.
        let Some(star_pos) = star else {
            return false;
        };
        star_text += 1;
        if star_text > text.len() {
            return false;
        }
        t = star_text;
        p = star_pos + 1;
    }
    while p < pattern.len() && pattern[p] == '*' {
        p += 1;
    }
    p == pattern.len()
}

/// Match one `[...]` class at *start* against *ch*. Returns
/// `(matched, index past the closing ])`, or `None` when the bracket
/// is unterminated and is therefore a literal.
fn match_class(
    pattern: &[char],
    start: usize,
    ch: char,
) -> Option<(bool, usize)> {
    let mut index: usize = start + 1;
    let negate: bool = pattern.get(index) == Some(&'!');
    if negate {
        index += 1;
    }
    let content_start: usize = index;
    // A `]` immediately after `[` or `[!` is a literal member.
    let mut end: usize = index;
    if pattern.get(end) == Some(&']') {
        end += 1;
    }
    while end < pattern.len() && pattern[end] != ']' {
        end += 1;
    }
    if end >= pattern.len() {
        return None;
    }
    let mut matched: bool = false;
    let mut i: usize = content_start;
    while i < end {
        if i + 2 < end && pattern[i + 1] == '-' {
            let low: char = pattern[i];
            let high: char = pattern[i + 2];
            if low <= ch && ch <= high {
                matched = true;
            }
            i += 3;
        } else {
            if pattern[i] == ch {
                matched = true;
            }
            i += 1;
        }
    }
    Some((matched != negate, end + 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matches_fnmatch_cases() {
        let cases: &[(&str, &str, bool)] = &[
            ("abc", "abc", true),
            ("ABC", "abc", false),
            ("a*c", "abc", true),
            ("a*c", "abbbbbbc", true),
            ("a*c", "abbbbbb", false),
            ("a*c", "ac", true),
            ("a?c", "abc", true),
            ("a?c", "ac", false),
            ("*", "", true),
            ("*", "anything", true),
            ("a*", "abc", true),
            ("*c", "abc", true),
            ("*b*", "abc", true),
            ("a*b*c", "axxbxxc", true),
            ("a*b*c", "axxbxxd", false),
            ("[a-c]bc", "bbc", true),
            ("[a-c]bc", "dbc", false),
            ("[!a-c]bc", "dbc", true),
            ("[!a-c]bc", "bbc", false),
            ("[]]", "]", true),
            ("[a-]", "-", true),
            ("[a-]", "a", true),
            ("a[", "a[", true),
            ("[abc", "[abc", true),
            ("UC*", "UCIDDTKpFprPwQ36bbhYbSvw", true),
            ("uc*", "UCIDDTKpFprPwQ36bbhYbSvw", false),
        ];
        for &(pattern, text, expected) in cases {
            assert_eq!(
                glob_match(pattern, text),
                expected,
                "glob_match({pattern:?}, {text:?})"
            );
        }
    }

    #[test]
    fn cursor_roundtrip_and_rejects() {
        let id: ChannelId = ChannelId(1);
        let cursor: Cursor = Cursor::at(id);
        let wire: String = cursor.to_wire();
        assert_eq!(Cursor::parse(&wire).unwrap(), cursor);
        assert_eq!(Cursor::parse("0").unwrap(), Cursor::Start);
        assert_eq!(Cursor::at(id).to_string(), wire);
        assert!(Cursor::parse("nope").is_err());
        assert!(Cursor::parse("999:UCIDDTKpFprPwQ36bbhYbSvw").is_err());
        assert!(Cursor::parse("0:UCIDDTKpFprPwQ36bbhYbSvw").is_err());
    }

    #[test]
    fn meta_field_names() {
        assert_eq!(MetaField::from_name("handle"), Some(MetaField::Handle));
        assert_eq!(
            MetaField::from_name("channel_id"),
            Some(MetaField::ChannelId)
        );
        assert_eq!(MetaField::from_name("name"), Some(MetaField::Name));
        assert_eq!(MetaField::from_name("title"), None);
    }
}
