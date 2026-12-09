//! Terminal, partial and force commands.
//!
//! [`Owner::mark`] ports `RedisChannelScrapeQueue.mark`
//! (`channel_scrape_queue.py:1910-1947`), [`Owner::unmark`] ports
//! `unmark` (lines 1951-2005), [`Owner::force`] ports `force_rescrape`
//! (lines 2008-2059), [`Owner::clear_force`] ports
//! `clear_force_rescrape` (lines 2062-2069), [`Owner::mark_partial`]
//! ports `_MARK_PARTIAL_LUA` (lines 201-227), [`Owner::mark_soft`]
//! ports `mark_soft_unavailable` (lines 1723-1760),
//! [`Owner::not_found_confirmed`] ports `mark_not_found_confirmed`
//! (lines 1832-1905), [`Owner::reap_soft`] ports
//! `reap_soft_unavailable` (lines 2072-2121) and
//! [`Owner::update_parked`] ports `update_parked_record` (lines
//! 2181-2205).
//!
//! Every command builds all of its WAL entries (a [`Entry::Put`], its
//! blob changes, the [`Entry::Sched`] of a respawn and the
//! [`Entry::LeaseEnd`] of a finished scrape) and commits them as one
//! group. Only after the commit succeeds do the schedule and lease
//! table change in RAM, so a commit error replies `-ERR` and leaves
//! both untouched (the store is the only thing that may have advanced).
//!
//! A tier argument at or above the configured tier count is rejected
//! before anything is written; a *stored* tier the schedule has no
//! queue for is scheduled in tier 0 (`Owner::sched_tier`).

use backlog_core::resp::Value;

use crate::blobs::BlobField;
use crate::commands::{commit_error, error_reply, ok_reply};
use crate::id::ChannelId;
use crate::owner::Owner;
use crate::record::{
    Flags, ForceMode, ForceSource, Opt32, Opt64, Record, State,
};
use crate::wal::Entry;

/// Most channels one `REAPSOFT` commit group holds. Each reaped
/// channel is three WAL entries (a `Put`, a `Sched` and a `Due`), so a
/// group is 3,000 entries.
const REAP_GROUP_CHANNELS: usize = 1_000;

/// Most due channels one `REAPSOFT` call reschedules. A caller that
/// finds more just reaps again; the cap keeps one command bounded after
/// an import parks hundreds of thousands of channels at once.
const REAP_BATCH: usize = 20_000;

/// Whether a state argument names a terminal state.
fn terminal_state(state: State) -> Result<State, String> {
    if state.is_terminal() {
        Ok(state)
    } else {
        Err(format!("state \"{}\" is not terminal", state.name()))
    }
}

/// The extra JSON keys MARK and UPDATEPARKED accept, mapped onto the
/// record. `note` and `last_error` are MARK's separate arguments.
fn apply_extras(
    rec: &mut Record,
    blobs: &mut Vec<(BlobField, Option<String>)>,
    extras: &[(String, String)],
) -> Result<(), String> {
    for (key, value) in extras {
        match key.as_str() {
            "subscriber_count" => {
                rec.parked_subs =
                    Opt32::from_option(Some(extra_u32(key, value)?));
            }
            "video_count" => {
                rec.parked_videos =
                    Opt32::from_option(Some(extra_u32(key, value)?));
            }
            "view_count" => {
                rec.parked_views =
                    Opt64::from_option(Some(extra_u64(key, value)?));
            }
            "channel_title" => {
                blobs.push((BlobField::ChannelTitle, Some(value.clone())));
            }
            "channel_handle" => {
                blobs.push((BlobField::ChannelHandle, Some(value.clone())));
            }
            "redirected_to" => {
                blobs.push((BlobField::RedirectedTo, Some(value.clone())));
            }
            "moved_to" => {
                blobs.push((BlobField::MovedTo, Some(value.clone())));
            }
            "retries_done" => {
                rec.retries_done =
                    u8::try_from(extra_u32(key, value)?).unwrap_or(u8::MAX);
            }
            "next_retry_at" => rec.next_retry = extra_u32(key, value)?,
            "checked_at" => rec.checked_at = extra_u32(key, value)?,
            other => return Err(format!("unknown extra {other}")),
        }
    }
    Ok(())
}

fn extra_u32(key: &str, value: &str) -> Result<u32, String> {
    value
        .parse()
        .map_err(|_| format!("bad extra {key} {value:?}: expected a number"))
}

fn extra_u64(key: &str, value: &str) -> Result<u64, String> {
    value
        .parse()
        .map_err(|_| format!("bad extra {key} {value:?}: expected a number"))
}

/// The blobs that live in today's end-state hash; a terminal record's
/// HDEL removes them.
const TERMINAL_BLOBS: [BlobField; 6] = [
    BlobField::Note,
    BlobField::LastError,
    BlobField::ChannelTitle,
    BlobField::ChannelHandle,
    BlobField::RedirectedTo,
    BlobField::MovedTo,
];

/// The fields that only a terminal record owns: today's end-state
/// hash, which MARK replaces and UNMARK/FORCE delete. Meta-hash fields
/// (`unavailable_attempts`, `last_not_found_at`, ...) are not part of
/// it: UNMARK and FORCE clear the meta counters they HDEL themselves.
fn clear_terminal_fields(rec: &mut Record) {
    rec.retries_done = 0;
    rec.next_retry = 0;
    rec.checked_at = 0;
    rec.parked_subs = Opt32::ABSENT;
    rec.parked_videos = Opt32::ABSENT;
    rec.parked_views = Opt64::ABSENT;
}

impl Owner {
    /// Commit one command group, then update the schedule entry (if
    /// any) and end *id*'s lease in RAM. `leased` must match whether
    /// the group carries a `LeaseEnd`.
    fn apply_group(
        &mut self,
        id: ChannelId,
        entries: Vec<Entry>,
        sched: Option<(u8, u32, u32)>,
        leased: bool,
        now: u32,
    ) -> Result<(), Value> {
        // The due index follows the record's `(state, next_retry)`: an
        // entry is appended to the same group when that pair changes, so
        // the index can never disagree with a committed record.
        let before: Option<(State, u32)> = self
            .store
            .get(id)
            .map(|channel| (channel.rec.state, channel.rec.next_retry));
        let after: Option<(State, u32)> = entries.iter().rev().find_map(|e| {
            match e {
                Entry::Put { rec, .. } => Some((rec.state, rec.next_retry)),
                _ => None,
            }
        });
        let mut entries: Vec<Entry> = entries;
        if let Some((state, next_retry)) = after
            && before != Some((state, next_retry))
        {
            let when: u32 = if state == State::SoftUnavailable
                && next_retry > 0
            {
                next_retry
            } else {
                0
            };
            entries.push(Entry::Due { id, due: when });
        }
        match self.store.commit(entries) {
            Err(err) => Err(commit_error(err)),
            Ok(_) => {
                if let Some((tier, due, seq)) = sched
                    && let Err(err) = self.schedule.add(tier, id, due, seq, now)
                {
                    return Err(error_reply(err));
                }
                if let Err(err) = self.sync_due(id, now) {
                    return Err(error_reply(err));
                }
                if leased {
                    self.leases.end(id);
                }
                Ok(())
            }
        }
    }

    /// `CHANNEL.MARK`: move a channel into a terminal state, clearing
    /// its schedule entry (the sequence bump kills it) and ending any
    /// lease.
    ///
    /// Python's `mark` writes the meta state and the end-state hash even
    /// for a member it has never seen, so MARK of an unknown channel
    /// creates a record with the terminal state named by the command.
    pub(crate) fn mark(
        &mut self,
        id: ChannelId,
        state: State,
        note: Option<String>,
        last_error: Option<String>,
        extras: &[(String, String)],
        now: u32,
    ) -> Value {
        let state: State = match terminal_state(state) {
            Ok(state) => state,
            Err(err) => return error_reply(err),
        };
        let mut rec: Record = self
            .store
            .get(id)
            .map(|channel| channel.rec)
            .unwrap_or_default();
        // Today's end-state hash holds the previous terminal state's
        // extras; marking a new state HDELs that whole hash, so the
        // previous terminal fields and blobs go too (Python
        // test_marking_terminal_clears_moved).
        let was_terminal: bool = rec.state.is_terminal();
        let mut blobs: Vec<(BlobField, Option<String>)> = Vec::new();
        if was_terminal {
            clear_terminal_fields(&mut rec);
            for field in TERMINAL_BLOBS {
                blobs.push((field, None));
            }
        }
        if let Err(err) = apply_extras(&mut rec, &mut blobs, extras) {
            return error_reply(err);
        }
        rec.state = state;
        rec.state_changed = now;
        rec.flags.remove(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        blobs.push((BlobField::Note, note));
        blobs.push((BlobField::LastError, last_error));

        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for (field, value) in blobs {
            entries.push(Entry::Blob { id, field, value });
        }
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.apply_group(id, entries, None, leased, now) {
            Err(reply) => reply,
            Ok(()) => ok_reply(),
        }
    }

    /// `CHANNEL.UNMARK`: requeue a terminal channel in its stored tier
    /// (or `<tier>`), due now (or at `<score>` when non-zero), clearing
    /// the terminal-only fields as `_UNMARK_LUA`'s HDELs do.
    pub(crate) fn unmark(
        &mut self,
        id: ChannelId,
        score: Option<u32>,
        tier: Option<u8>,
        now: u32,
    ) -> Value {
        if let Some(tier) = tier
            && let Err(err) = self.check_tier(tier)
        {
            return err;
        }
        let mut rec: Record = self
            .store
            .get(id)
            .map(|channel| channel.rec)
            .unwrap_or_default();
        if let Some(tier) = tier {
            rec.tier = tier;
        }
        clear_terminal_fields(&mut rec);
        // `_UNMARK_LUA` HDELs these meta fields.
        rec.unavailable_attempts = 0;
        rec.state = State::Scheduled;
        let due: u32 = match score {
            Some(score) if score != 0 => score,
            _ => now,
        };
        rec.next_due = due;
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        let sched_tier: u8 = self.sched_tier(rec.tier);

        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for field in TERMINAL_BLOBS {
            entries.push(Entry::Blob {
                id,
                field,
                value: None,
            });
        }
        entries.push(Entry::Sched {
            tier: sched_tier,
            id,
            due,
            seq,
        });
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.apply_group(
            id,
            entries,
            Some((sched_tier, due, seq)),
            leased,
            now,
        ) {
            Err(reply) => reply,
            Ok(()) => ok_reply(),
        }
    }

    /// `CHANNEL.FORCE`: restore a terminal or parked channel to
    /// `scheduled` at due now with the requested force mode, clearing
    /// the attempt counters and terminal fields `_FORCE_RESCRAPE_LUA`
    /// deletes.
    pub(crate) fn force(
        &mut self,
        id: ChannelId,
        mode: ForceMode,
        source: ForceSource,
        now: u32,
    ) -> Value {
        let mut rec: Record = self
            .store
            .get(id)
            .map(|channel| channel.rec)
            .unwrap_or_default();
        clear_terminal_fields(&mut rec);
        // `_FORCE_RESCRAPE_LUA` HDELs these meta counters.
        rec.unavailable_attempts = 0;
        rec.not_found_attempts = 0;
        rec.state = State::Scheduled;
        match mode {
            ForceMode::Default => {
                rec.force_mode = ForceMode::Default;
                rec.force_requested = 0;
                rec.force_source = ForceSource::Unknown;
            }
            _ => {
                rec.force_mode = mode;
                rec.force_requested = now;
                rec.force_source = source;
            }
        }
        rec.next_due = now;
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        let sched_tier: u8 = self.sched_tier(rec.tier);

        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for field in TERMINAL_BLOBS {
            entries.push(Entry::Blob {
                id,
                field,
                value: None,
            });
        }
        entries.push(Entry::Sched {
            tier: sched_tier,
            id,
            due: now,
            seq,
        });
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.apply_group(
            id,
            entries,
            Some((sched_tier, now, seq)),
            leased,
            now,
        ) {
            Err(reply) => reply,
            Ok(()) => ok_reply(),
        }
    }

    /// `CHANNEL.CLEARFORCE`: clear the force fields. No schedule entry
    /// changes and no lease is touched; a channel with no record is a
    /// no-op write (no stateless records).
    pub(crate) fn clear_force(&mut self, id: ChannelId) -> Value {
        let Some(mut rec) = self.store.get(id).map(|channel| channel.rec)
        else {
            return ok_reply();
        };
        rec.force_mode = ForceMode::Default;
        rec.force_requested = 0;
        rec.force_source = ForceSource::Unknown;
        match self.store.commit(vec![Entry::Put { id, rec }]) {
            Err(err) => commit_error(err),
            Ok(_) => ok_reply(),
        }
    }

    /// `CHANNEL.MARKPARTIAL`: `_MARK_PARTIAL_LUA`. The `-1` superseded
    /// branch returns before the Lua's first write, so, like Task 13's
    /// count mismatch, it leaves the lease to the worker that holds it;
    /// expiry re-delivers the still-valid entry instead of orphaning
    /// the channel. The `1` branch reschedules and ends the lease.
    ///
    /// The `0` branch (retries used up) only counts the attempt, as
    /// the Lua does: it is not a finishing command. The caller counts
    /// the scrape as a success and goes on to `UPDATETIER`, which
    /// reschedules and ends the lease. Until then the record keeps its
    /// due time and sequence and the worker keeps its lease, so a
    /// worker that dies in between is requeued by lease expiry instead
    /// of leaving a `scheduled` channel with no entry and no lease.
    pub(crate) fn mark_partial(
        &mut self,
        id: ChannelId,
        last_error: Option<String>,
        retry_seconds: u32,
        max_retries: u8,
        expected: Option<u16>,
        now: u32,
    ) -> Value {
        let Some(channel) = self.store.get(id) else {
            return Value::Int(-1);
        };
        let mut rec: Record = channel.rec;
        if rec.state != State::Scheduled {
            return Value::Int(-1);
        }
        if let Some(expected) = expected {
            let tracked: bool = rec.flags.contains(Flags::PROGRESS_TRACKED);
            if !tracked || rec.successful_scrapes != expected {
                return Value::Int(-1);
            }
        }
        let attempts: u8 = rec.partial_attempts.saturating_add(1);
        rec.partial_attempts = attempts;
        if attempts > max_retries {
            // Retries used up: count the attempt, nothing else.
            return match self.store.commit(vec![Entry::Put { id, rec }]) {
                Err(err) => commit_error(err),
                Ok(_) => Value::Int(0),
            };
        }
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        rec.last_attempt = now;
        let due: u32 = now.saturating_add(retry_seconds);
        rec.next_due = due;
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        let tier: u8 = self.sched_tier(rec.tier);
        let mut entries: Vec<Entry> = vec![
            Entry::Put { id, rec },
            Entry::Blob {
                id,
                field: BlobField::LastPartialError,
                value: last_error,
            },
            Entry::Sched { tier, id, due, seq },
        ];
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.apply_group(id, entries, Some((tier, due, seq)), leased, now)
        {
            Err(err) => err,
            Ok(()) => Value::Int(1),
        }
    }

    /// `CHANNEL.MARKSOFT`: `mark_soft_unavailable`'s counter. At the
    /// hard threshold it escalates through MARK to `hard_unavailable`
    /// with `retries_done = attempts - 1`; below it parks the channel
    /// in `soft_unavailable` with `next_retry = now + retry_seconds`.
    pub(crate) fn mark_soft(
        &mut self,
        id: ChannelId,
        last_error: Option<String>,
        hard_threshold: u32,
        retry_seconds: u32,
        now: u32,
    ) -> Value {
        let mut rec: Record = self
            .store
            .get(id)
            .map(|channel| channel.rec)
            .unwrap_or_default();
        // The counter lives in the meta hash, not the end-state hash, so
        // it survives the fresh record `mark` writes.
        let attempts: u8 = rec.unavailable_attempts.saturating_add(1);
        // Python's `mark` writes a fresh end-state record, so a
        // previous terminal state's extras are dropped first.
        let was_terminal: bool = rec.state.is_terminal();
        let mut blobs: Vec<(BlobField, Option<String>)> = Vec::new();
        if was_terminal {
            clear_terminal_fields(&mut rec);
            for field in TERMINAL_BLOBS {
                blobs.push((field, None));
            }
        }
        rec.unavailable_attempts = attempts;
        rec.state_changed = now;
        rec.flags.remove(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        if u32::from(attempts) >= hard_threshold {
            rec.state = State::HardUnavailable;
            rec.retries_done = attempts.saturating_sub(1);
            rec.next_retry = 0;
        } else {
            rec.state = State::SoftUnavailable;
            rec.next_retry = now.saturating_add(retry_seconds);
        }
        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        blobs.push((BlobField::LastError, last_error));
        blobs.push((BlobField::Note, None));
        for (field, value) in blobs {
            entries.push(Entry::Blob { id, field, value });
        }
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.apply_group(id, entries, None, leased, now) {
            Err(reply) => reply,
            Ok(()) => ok_reply(),
        }
    }

    /// `CHANNEL.NOTFOUNDCONFIRMED`: increment `not_found_attempts`;
    /// at the threshold mark `not_found` (reply `1`), below it
    /// reschedule at `now + retry_seconds` (reply `0`).
    pub(crate) fn not_found_confirmed(
        &mut self,
        id: ChannelId,
        last_error: Option<String>,
        threshold: u32,
        retry_seconds: u32,
        now: u32,
    ) -> Value {
        let mut rec: Record = self
            .store
            .get(id)
            .map(|channel| channel.rec)
            .unwrap_or_default();
        let attempts: u8 = rec.not_found_attempts.saturating_add(1);
        rec.not_found_attempts = attempts;
        let was_terminal: bool = rec.state.is_terminal();
        let mut entries: Vec<Entry> = Vec::with_capacity(4);
        let mut sched: Option<(u8, u32, u32)> = None;
        let reply: Value;
        if u32::from(attempts) >= threshold {
            // mark() writes a fresh end-state record.
            if was_terminal {
                clear_terminal_fields(&mut rec);
            }
            rec.state = State::NotFound;
            rec.state_changed = now;
            rec.retries_done = attempts.saturating_sub(1);
            rec.flags.remove(Flags::HAS_NEXT_DUE);
            rec.next_retry = 0;
            entries.push(Entry::Put { id, rec });
            if was_terminal {
                for field in TERMINAL_BLOBS {
                    entries.push(Entry::Blob {
                        id,
                        field,
                        value: None,
                    });
                }
            }
            entries.push(Entry::Blob {
                id,
                field: BlobField::LastError,
                value: last_error,
            });
            entries.push(Entry::Blob {
                id,
                field: BlobField::Note,
                value: None,
            });
            reply = Value::Int(1);
        } else {
            let due: u32 = now.saturating_add(retry_seconds);
            rec.state = State::Scheduled;
            rec.last_not_found = now;
            rec.next_retry = due;
            rec.next_due = due;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            rec.sched_seq = rec.sched_seq.wrapping_add(1);
            let seq: u32 = rec.sched_seq;
            let tier: u8 = self.sched_tier(rec.tier);
            sched = Some((tier, due, seq));
            entries.push(Entry::Put { id, rec });
            entries.push(Entry::Blob {
                id,
                field: BlobField::LastError,
                value: last_error,
            });
            entries.push(Entry::Sched { tier, id, due, seq });
            reply = Value::Int(0);
        }
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.apply_group(id, entries, sched, leased, now) {
            Err(err) => err,
            Ok(()) => reply,
        }
    }

    /// `CHANNEL.REAPSOFT` phase two: apply a scan's due list. Every
    /// channel is re-read and re-checked, so one marked, unmarked or
    /// rescheduled between the scan and this commit is left alone.
    /// Commits at most [`REAP_GROUP_CHANNELS`] per group and returns
    /// the number reaped.
    pub(crate) fn apply_reap(
        &mut self,
        due: Vec<ChannelId>,
        now: u32,
    ) -> Value {
        let mut reaped: i64 = 0;
        let mut batch: Vec<(ChannelId, Record, u8, u32, u32)> = Vec::new();
        for id in due {
            // Re-check: the record may have changed since the scan.
            let Some(channel) = self.store.get(id) else {
                continue;
            };
            let mut rec: Record = channel.rec;
            if rec.state != State::SoftUnavailable || rec.next_retry > now {
                continue;
            }
            rec.state = State::Scheduled;
            rec.next_retry = 0;
            rec.next_due = now;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            rec.sched_seq = rec.sched_seq.wrapping_add(1);
            let seq: u32 = rec.sched_seq;
            let tier: u8 = self.sched_tier(rec.tier);
            batch.push((id, rec, tier, now, seq));
            if batch.len() < REAP_GROUP_CHANNELS {
                continue;
            }
            match self.commit_reap(&batch, now) {
                Ok(count) => reaped += count,
                Err(reply) => return reply,
            }
            batch.clear();
        }
        if !batch.is_empty() {
            match self.commit_reap(&batch, now) {
                Ok(count) => reaped += count,
                Err(reply) => return reply,
            }
        }
        Value::Int(reaped)
    }

    /// `CHANNEL.REAPSOFT`: take the due index's entries at or before
    /// *now* and reschedule them. The index is keyed by `next_retry`, so
    /// this is a heap read rather than a walk of every partition, and it
    /// runs on the owner instead of holding a scan slot.
    pub(crate) fn reap_soft(&mut self, now: u32) -> Value {
        let due: Vec<ChannelId> = self
            .due
            .pop(
                &[0],
                REAP_BATCH,
                now,
                &mut |_: ChannelId, _t: u8, _d: u32, _s: u32| true,
                &|_: ChannelId| false,
            )
            .into_iter()
            .map(|(id, _tier)| id)
            .collect();
        if due.is_empty() {
            return Value::Int(0);
        }
        self.apply_reap(due, now)
    }

    /// Keep the in-memory due index in step with the committed record.
    pub(crate) fn sync_due(
        &mut self,
        id: ChannelId,
        now: u32,
    ) -> std::io::Result<()> {
        match self.store.get(id) {
            Some(channel)
                if channel.rec.state == State::SoftUnavailable
                    && channel.rec.next_retry > 0 =>
            {
                self.due.add(0, id, channel.rec.next_retry, 0, now)
            }
            _ => {
                self.due.cancel(0, id);
                Ok(())
            }
        }
    }

    /// Commit one `REAPSOFT` group, then add its schedule entries.
    fn commit_reap(
        &mut self,
        batch: &[(ChannelId, Record, u8, u32, u32)],
        now: u32,
    ) -> Result<i64, Value> {
        let mut entries: Vec<Entry> = Vec::with_capacity(batch.len() * 3);
        for &(id, rec, tier, due, seq) in batch {
            entries.push(Entry::Put { id, rec });
            entries.push(Entry::Sched { tier, id, due, seq });
            // The channel leaves the due index in the same group.
            entries.push(Entry::Due { id, due: 0 });
        }
        match self.store.commit(entries) {
            Err(err) => Err(commit_error(err)),
            Ok(_) => {
                for &(id, _, tier, due, seq) in batch {
                    if let Err(err) = self.schedule.add(tier, id, due, seq, now)
                    {
                        return Err(error_reply(err));
                    }
                    self.due.cancel(0, id);
                }
                Ok(i64::try_from(batch.len()).unwrap_or(i64::MAX))
            }
        }
    }

    /// `CHANNEL.UPDATEPARKED`: merge the extra fields into a parked
    /// channel's record. Returns `0`, writing nothing, when the channel
    /// is not in *state*; parked channels hold no lease, so no schedule
    /// or lease changes.
    pub(crate) fn update_parked(
        &mut self,
        id: ChannelId,
        state: State,
        extras: &[(String, String)],
    ) -> Value {
        let state: State = match terminal_state(state) {
            Ok(state) => state,
            Err(err) => return error_reply(err),
        };
        let Some(channel) = self.store.get(id) else {
            return Value::Int(0);
        };
        if channel.rec.state != state {
            return Value::Int(0);
        }
        let mut rec: Record = channel.rec;
        let mut blobs: Vec<(BlobField, Option<String>)> = Vec::new();
        if let Err(err) = apply_extras(&mut rec, &mut blobs, extras) {
            return error_reply(err);
        }
        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        for (field, value) in blobs {
            entries.push(Entry::Blob { id, field, value });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => Value::Int(1),
        }
    }
}
