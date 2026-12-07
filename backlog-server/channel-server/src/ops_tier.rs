//! Tier, progress and missing-subscriber commands.
//!
//! [`Owner::update_tier`] ports `RedisChannelScrapeQueue.update_tier`
//! (`channel_scrape_queue.py:1402-1548`) and, with progress, its
//! `_COMPLETE_SCRAPE_LUA` (lines 117-198). [`Owner::progress`] ports
//! `get_scrape_progress` (lines 1382-1400), [`Owner::retry_missing`]
//! ports `retry_missing_subscriber_count` (lines 1550-1680) and
//! [`Owner::backoff`] ports the `i:` half of `requeue_with_backoff`
//! (lines 1695-1721).
//!
//! Every branch builds all of its WAL entries (a [`Entry::Put`], the
//! [`Entry::Sched`] of a respawn, and the [`Entry::LeaseEnd`] of a
//! finished scrape) and commits them as one group. Only after the
//! commit succeeds does the schedule and the lease table change in
//! RAM, so a commit error replies `-ERR` and leaves both untouched.
//!
//! A tier argument at or above the configured tier count is rejected
//! before anything is written; a *stored* tier the schedule has no
//! queue for is scheduled in tier 0 (`Owner::sched_tier`), as the
//! Python `_stored_tier` does.

use backlog_core::resp::Value;

use crate::commands::{commit_error, error_reply, is_queued, ok_reply};
use crate::id::ChannelId;
use crate::owner::Owner;
use crate::record::{Flags, ForceMode, ForceSource, Record, State};
use crate::wal::Entry;

/// The arguments of `CHANNEL.UPDATETIER`.
///
/// `expected`, `new_count` and `next_full` are absent (`-`) when the
/// client passes `-`. `tier` is the client's completed tier and is
/// negative when the scrape found no subscriber count; `interval` is
/// already jittered by the client and is negative for a no-respawn
/// tier. `catch_all_tier` is the catch-all index,
/// `catch_all_interval` the catch-all tier's interval (the missing
/// back-off cap) and `unpublished_retries` the client's
/// `channel_unpublished_subscriber_retries`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UpdateTierArgs {
    /// The channel to update.
    pub id: ChannelId,
    /// `successful_scrapes` the client saw (`-` when it does not know).
    pub expected: Option<u32>,
    /// The new `successful_scrapes` (`-` leaves it alone).
    pub new_count: Option<u16>,
    /// The new `next_full_scrape` (`-` leaves it alone).
    pub next_full: Option<u32>,
    /// The completed tier; negative means "no subscriber count found".
    pub tier: i32,
    /// Jittered seconds until the next scrape; negative = no respawn.
    pub interval: i32,
    /// `channel_missing_subscriber_retry_seconds`.
    pub missing_base: i64,
    /// The catch-all tier index.
    pub catch_all_tier: u8,
    /// The catch-all tier's interval (the back-off cap).
    pub catch_all_interval: i32,
    /// `channel_unpublished_subscriber_retries`.
    pub unpublished_retries: i64,
    /// The scrape classified the channel as a topic.
    pub topic: bool,
    /// Run the `_COMPLETE_SCRAPE_LUA` form.
    pub with_progress: bool,
}

/// A rolled-over delay as a due time: `now + interval` clamped to the
/// `u32` range. Only called for a non-negative interval.
fn due_after(now: u32, interval: i64) -> u32 {
    let delta: u32 = u32::try_from(interval).unwrap_or(u32::MAX);
    now.saturating_add(delta)
}

/// A signed reply integer.
fn int(value: i64) -> Value {
    Value::Int(value)
}

impl Owner {
    /// `CHANNEL.UPDATETIER`: with progress the `_COMPLETE_SCRAPE_LUA`
    /// form, without it the Python MULTI. Validates the tier
    /// arguments before anything is read or written.
    pub(crate) fn update_tier(
        &mut self,
        args: UpdateTierArgs,
        now: u32,
    ) -> Value {
        if args.tier >= i32::from(self.config().tiers) {
            return error_reply(self.bad_tier(args.tier));
        }
        if let Err(err) = self.check_tier(args.catch_all_tier) {
            return err;
        }
        if args.with_progress {
            self.complete_scrape(&args, now)
        } else {
            self.update_tier_plain(&args, now)
        }
    }

    /// The error text for an out-of-range signed tier argument.
    fn bad_tier(&self, tier: i32) -> String {
        format!("tier {tier} out of range: {} tiers", self.config().tiers)
    }

    /// `_COMPLETE_SCRAPE_LUA`: compare the progress snapshot, commit
    /// the scrape's counters and reschedule.
    ///
    /// A zero reply writes nothing. On a count mismatch that includes
    /// the lease: the Lua returns before its first write, so the
    /// channel keeps the lease `POP` gave the worker. That worker's
    /// lease then expires and re-delivers the still-valid entry
    /// instead of the channel being orphaned (ending the lease here
    /// would leave a `scheduled` record with no entry to pop).
    fn complete_scrape(&mut self, args: &UpdateTierArgs, now: u32) -> Value {
        let id: ChannelId = args.id;
        let Some(channel) = self.store.get(id) else {
            return Value::Int(0);
        };
        let mut rec: Record = channel.rec;
        if rec.state != State::Scheduled {
            return Value::Int(0);
        }
        let actual: Option<u32> = rec
            .flags
            .contains(Flags::PROGRESS_TRACKED)
            .then_some(u32::from(rec.successful_scrapes));
        if actual != args.expected {
            return Value::Int(0);
        }

        let completed_tier: i32 = args.tier;
        let mut tier: i32 = completed_tier;
        let mut interval: i64 = i64::from(args.interval);
        let mut missing_after: i64 = -1;
        let mut not_public: bool = false;
        if completed_tier < 0 {
            // A missing subscriber count: keep the stored tier when the
            // record has a count, else move to the catch-all tier.
            let counted: bool = rec.meta_subs.get().is_some_and(|v| v > 0);
            let attempts: u32 = u32::from(rec.missing_sub_attempts);
            let cap: i64 = i64::from(args.catch_all_interval);
            if counted {
                tier = i32::from(self.sched_tier(rec.tier));
            } else {
                tier = i32::from(args.catch_all_tier);
            }
            let known: bool = rec.flags.contains(Flags::SUBS_NOT_PUBLIC);
            if !counted
                && (known || i64::from(attempts) >= args.unpublished_retries)
            {
                not_public = true;
                interval = cap;
                rec.flags.insert(Flags::SUBS_NOT_PUBLIC);
                rec.missing_sub_attempts = 0;
                rec.force_mode = ForceMode::Default;
                rec.force_requested = 0;
                rec.force_source = ForceSource::Unknown;
            } else {
                // Clamp only the exponent so 2^n stays finite.
                let exponent: u32 = attempts.min(20);
                let mut delay: i64 =
                    args.missing_base.saturating_mul(1i64 << exponent);
                if cap < 0 {
                    delay = -1;
                } else if args.missing_base > 0 && cap >= 0 && delay > cap {
                    delay = cap;
                }
                interval = delay;
                rec.missing_sub_attempts =
                    rec.missing_sub_attempts.saturating_add(1);
                missing_after = i64::from(rec.missing_sub_attempts);
                rec.last_sub_missing = now;
                rec.force_mode = ForceMode::Metadata;
                rec.force_requested = now;
                rec.force_source = ForceSource::MissingSubscriberCount;
            }
        }
        rec.tier = u8::try_from(tier).unwrap_or(0);
        rec.state = State::Scheduled;
        if let Some(count) = args.new_count {
            rec.successful_scrapes = count;
            rec.flags.insert(Flags::PROGRESS_TRACKED);
        }
        if let Some(next) = args.next_full {
            rec.next_full_scrape = next;
            rec.flags.insert(Flags::NEXT_FULL_SET);
        }
        rec.last_attempt = now;
        rec.unavailable_attempts = 0;
        rec.partial_attempts = 0;
        if completed_tier >= 0 {
            // A counted scrape resets the miss bookkeeping.
            rec.missing_sub_attempts = 0;
            rec.flags.remove(Flags::SUBS_NOT_PUBLIC);
        }

        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        let sched_tier: u8 = self.sched_tier(rec.tier);
        let pending: Option<u32> = if interval >= 0 {
            let due: u32 = due_after(now, interval);
            rec.next_due = due;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            Some(due)
        } else {
            rec.flags.remove(Flags::HAS_NEXT_DUE);
            None
        };

        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        if let Some(due) = pending {
            entries.push(Entry::Sched {
                tier: sched_tier,
                id,
                due,
                seq,
            });
        }
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if let Some(due) = pending
                    && let Err(err) =
                        self.schedule.add(sched_tier, id, due, seq, now)
                {
                    return error_reply(err);
                }
                if leased {
                    self.leases.end(id);
                }
                if completed_tier >= 0 {
                    return Value::Int(1);
                }
                Value::Array(Some(vec![
                    int(1),
                    int(interval),
                    int(missing_after),
                    int(i64::from(not_public)),
                ]))
            }
        }
    }

    /// `update_tier` without progress (lines 1478-1548): the Python
    /// client computes the tier and interval, so the server only
    /// applies them. A negative tier is the client's "no subscriber
    /// count" signal and runs the retry-missing logic, as Python does.
    fn update_tier_plain(&mut self, args: &UpdateTierArgs, now: u32) -> Value {
        if args.tier < 0 {
            if args.topic {
                return error_reply(format!(
                    "tier {} is negative for a topic channel",
                    args.tier
                ));
            }
            return self.retry_missing(
                args.id,
                now,
                args.missing_base,
                args.catch_all_tier,
                args.catch_all_interval,
                args.unpublished_retries,
            );
        }
        let new_tier: u8 = u8::try_from(args.tier).unwrap_or(0);
        let mut rec: Record = match self.store.get(args.id) {
            Some(channel) => channel.rec,
            None => Record::default(),
        };
        // An operator's terminal decision wins over an in-flight
        // scrape.
        if rec.state.is_terminal() {
            return ok_reply();
        }
        rec.state = State::Scheduled;
        rec.tier = new_tier;
        rec.last_attempt = now;
        rec.unavailable_attempts = 0;
        rec.partial_attempts = 0;
        rec.missing_sub_attempts = 0;
        rec.flags.remove(Flags::SUBS_NOT_PUBLIC);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        let pending: Option<u32> = if args.interval < 0 {
            rec.flags.remove(Flags::HAS_NEXT_DUE);
            None
        } else {
            let due: u32 = due_after(now, i64::from(args.interval));
            rec.next_due = due;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            Some(due)
        };
        let sched_tier: u8 = self.sched_tier(new_tier);

        let mut entries: Vec<Entry> = vec![Entry::Put { id: args.id, rec }];
        if let Some(due) = pending {
            entries.push(Entry::Sched {
                tier: sched_tier,
                id: args.id,
                due,
                seq,
            });
        }
        let leased: bool = self.leases.is_leased(args.id);
        if leased {
            entries.push(Entry::LeaseEnd { id: args.id });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if let Some(due) = pending
                    && let Err(err) =
                        self.schedule.add(sched_tier, args.id, due, seq, now)
                {
                    return error_reply(err);
                }
                if leased {
                    self.leases.end(args.id);
                }
                ok_reply()
            }
        }
    }

    /// `CHANNEL.RETRYMISSING`: port of
    /// `retry_missing_subscriber_count`. `now` is the client's `now`
    /// argument, as the plan keeps it.
    ///
    /// A terminal channel is left alone (the Python method returns
    /// without a reply) and the reply is nil.
    pub(crate) fn retry_missing(
        &mut self,
        id: ChannelId,
        now: u32,
        missing_base: i64,
        catch_all_tier: u8,
        catch_all_interval: i32,
        unpublished_retries: i64,
    ) -> Value {
        let current: Option<crate::store::Channel> = self.store.get(id);
        let mut rec: Record = match &current {
            Some(channel) => channel.rec,
            None => Record::default(),
        };
        if current.is_some() && rec.state.is_terminal() {
            return Value::Bulk(None);
        }
        let counted: bool = rec.meta_subs.get().is_some_and(|v| v > 0);
        let attempts: u32 = u32::from(rec.missing_sub_attempts);
        let cap: i64 = i64::from(catch_all_interval);
        let tier: u8 = if counted {
            self.sched_tier(rec.tier)
        } else {
            catch_all_tier
        };
        // A channel already known not to publish its count gets no
        // retry: its counter was cleared when it was marked.
        let not_public: bool = !counted
            && (rec.flags.contains(Flags::SUBS_NOT_PUBLIC)
                || i64::from(attempts) >= unpublished_retries);
        let delay: i64 = if cap < 0 {
            -1
        } else if not_public {
            cap
        } else {
            let exponent: u32 = attempts.min(20);
            missing_base.saturating_mul(1i64 << exponent).min(cap)
        };

        rec.state = State::Scheduled;
        rec.tier = tier;
        rec.last_attempt = now;
        let missing_after: i64 = if not_public {
            rec.flags.insert(Flags::SUBS_NOT_PUBLIC);
            rec.missing_sub_attempts = 0;
            rec.force_mode = ForceMode::Default;
            rec.force_requested = 0;
            rec.force_source = ForceSource::Unknown;
            -1
        } else {
            rec.last_sub_missing = now;
            rec.force_mode = ForceMode::Metadata;
            rec.force_requested = now;
            rec.force_source = ForceSource::MissingSubscriberCount;
            rec.missing_sub_attempts =
                rec.missing_sub_attempts.saturating_add(1);
            i64::from(rec.missing_sub_attempts)
        };
        rec.unavailable_attempts = 0;

        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        let pending: Option<u32> = if delay >= 0 {
            let due: u32 = due_after(now, delay);
            rec.next_due = due;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            Some(due)
        } else {
            rec.flags.remove(Flags::HAS_NEXT_DUE);
            None
        };
        let sched_tier: u8 = self.sched_tier(tier);

        let mut entries: Vec<Entry> = vec![Entry::Put { id, rec }];
        if let Some(due) = pending {
            entries.push(Entry::Sched {
                tier: sched_tier,
                id,
                due,
                seq,
            });
        }
        let leased: bool = self.leases.is_leased(id);
        if leased {
            entries.push(Entry::LeaseEnd { id });
        }
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if let Some(due) = pending
                    && let Err(err) =
                        self.schedule.add(sched_tier, id, due, seq, now)
                {
                    return error_reply(err);
                }
                if leased {
                    self.leases.end(id);
                }
                Value::Array(Some(vec![
                    int(delay),
                    int(missing_after),
                    int(i64::from(not_public)),
                ]))
            }
        }
    }

    /// `CHANNEL.PROGRESS`: `get_scrape_progress`'s two HSETNX calls.
    /// Returns the progress after the call.
    ///
    /// A channel with no record gets the initial values in the reply
    /// and nothing is written: the server keeps no stateless records
    /// (as `SETMETA`), and the completion that follows replies `0` for
    /// a channel that is not `scheduled` either way.
    pub(crate) fn progress(&mut self, id: ChannelId, existing: bool) -> Value {
        let Some(channel) = self.store.get(id) else {
            let (scrapes, next_full): (i64, i64) =
                if existing { (1, 11) } else { (0, 1) };
            return Value::Array(Some(vec![int(scrapes), int(next_full)]));
        };
        let mut rec: Record = channel.rec;
        let mut changed: bool = false;
        if !rec.flags.contains(Flags::PROGRESS_TRACKED) {
            rec.successful_scrapes = if existing { 1 } else { 0 };
            rec.flags.insert(Flags::PROGRESS_TRACKED);
            changed = true;
        }
        if !rec.flags.contains(Flags::NEXT_FULL_SET) {
            rec.next_full_scrape = if existing { 11 } else { 1 };
            rec.flags.insert(Flags::NEXT_FULL_SET);
            changed = true;
        }
        if changed
            && let Err(err) = self.store.commit(vec![Entry::Put { id, rec }])
        {
            return commit_error(err);
        }
        Value::Array(Some(vec![
            int(i64::from(rec.successful_scrapes)),
            int(i64::from(rec.next_full_scrape)),
        ]))
    }

    /// `CHANNEL.BACKOFF`: today's `ZADD XX` on the `i:` scheduled
    /// set. Only a queued channel (scheduled, `HAS_NEXT_DUE`, not
    /// leased) is moved; a popped channel is never re-added and no
    /// lease is touched.
    pub(crate) fn backoff(
        &mut self,
        id: ChannelId,
        seconds: u32,
        now: u32,
    ) -> Value {
        let Some(channel) = self.store.get(id) else {
            return Value::Int(0);
        };
        if !is_queued(&channel.rec, &self.leases, id) {
            return Value::Int(0);
        }
        let mut rec: Record = channel.rec;
        rec.next_due = now.saturating_add(seconds);
        rec.flags.insert(Flags::HAS_NEXT_DUE);
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        let seq: u32 = rec.sched_seq;
        let due: u32 = rec.next_due;
        let tier: u8 = self.sched_tier(rec.tier);
        let entries: Vec<Entry> =
            vec![Entry::Put { id, rec }, Entry::Sched { tier, id, due, seq }];
        match self.store.commit(entries) {
            Err(err) => commit_error(err),
            Ok(_) => {
                if let Err(err) = self.schedule.add(tier, id, due, seq, now) {
                    return error_reply(err);
                }
                Value::Int(1)
            }
        }
    }
}
