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
//! (`ENQUEUE`, `PROMOTE`, `POP`, `RELEASE`, `TOUCH`).

use std::str;

use backlog_core::resp::Value;

use crate::blobs::BlobField;
use crate::id::ChannelId;
use crate::owner::{Owner, record_is_live};
use crate::record::{self, FIELD_MAP, Flags, Record, Source, State};
use crate::store::StoreError;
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
    /// `CHANNEL.RELEASE <id> <token>`
    Release { id: ChannelId, token: u64 },
    /// `CHANNEL.TOUCH <id> <token>`
    Touch { id: ChannelId, token: u64 },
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
    arity(args, 2, "CHANNEL.RELEASE")?;
    Ok(Request::Release {
        id: parse_id(&args[0])?,
        token: parse_u64(&args[1], "token")?,
    })
}

fn parse_touch(args: &[Vec<u8>]) -> Result<Request, String> {
    arity(args, 2, "CHANNEL.TOUCH")?;
    Ok(Request::Touch {
        id: parse_id(&args[0])?,
        token: parse_u64(&args[1], "token")?,
    })
}

fn resp_error(message: impl std::fmt::Display) -> Value {
    Value::Error(format!("ERR {message}"))
}

fn commit_error(err: StoreError) -> Value {
    resp_error(err)
}

fn bulk(text: &str) -> Value {
    Value::Bulk(Some(text.as_bytes().to_vec()))
}

/// The `queued` definition used throughout: state `scheduled`,
/// `HAS_NEXT_DUE` set, and no lease held.
fn is_queued(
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

impl Owner {
    /// Execute one parsed command at server time *now*.
    pub fn handle(&mut self, req: Request, now: u32) -> Value {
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
            Request::Release { id, token } => self.release(id, token, now),
            Request::Touch { id, token } => self.touch(id, token, now),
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

        // Back-pressure (Task 15): when the store is at its cap, reply
        // `[retry_after, []]` instead of popping and leaving a TODO hook
        // here.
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

    fn release(&mut self, id: ChannelId, token: u64, now: u32) -> Value {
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
        rec.next_due = now;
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
                due: now,
                seq,
            },
            Entry::LeaseEnd { id },
        ];
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                self.leases.end(id);
                if let Err(err) = self.schedule.add(tier, id, now, seq, now) {
                    return resp_error(err);
                }
                Value::Int(1)
            }
        }
    }

    /// Reject a tier argument the schedule has no queue for.
    fn check_tier(&self, tier: u8) -> Result<(), Value> {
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
    fn sched_tier(&self, tier: u8) -> u8 {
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
