//! Durable leases over popped channels.
//!
//! A lease is `(tier, deadline, token)` held for one channel id. `POP`
//! grants one; `TOUCH` extends it and `RELEASE`/a finishing command
//! ends it. Tokens come from a per-store counter that is persisted with
//! the lease list and the WAL, so a token is never reused, not even
//! across a restart: a stale worker's `TOUCH` or `RELEASE` can then
//! never disturb the lease of the worker that holds the channel now.
//!
//! ## Durability
//!
//! Every grant, touch and end is a [`Entry::LeaseGrant`] or
//! [`Entry::LeaseEnd`] in the store's WAL, written in the same group as
//! the command that caused it, and the whole lease table is also in
//! `MANIFEST` ([`Store::checkpoint`]). [`Store::take_leases`] rebuilds
//! the table from the manifest and the replayed WAL entries, so a
//! restart during a long listing leaves the worker's lease in place.
//!
//! ## Expiry
//!
//! The lease does not remember the schedule entry it was granted for.
//! [`requeue_expired`] therefore re-reads the channel's record: the
//! entry goes back on the heap only when the channel is still
//! `scheduled` with `HAS_NEXT_DUE` set, using the record's own
//! `next_due`/`sched_seq`. That is exactly the schedule's liveness rule,
//! and every command that reschedules, consumes or terminates a channel
//! ends its lease, so a lease that outlived a reschedule can never
//! requeue the rescheduled channel.

use std::collections::BTreeMap;

use crate::id::ChannelId;
use crate::record::{Flags, State};
use crate::schedule::Schedule;
use crate::store::{Store, StoreError};
use crate::wal::Entry;

/// A lease token from the store's never-reused counter.
pub type LeaseToken = u64;

/// The durable lease of one channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Lease {
    tier: u8,
    deadline: u32,
    token: LeaseToken,
}

/// The lease table: one lease per channel plus the token counter.
#[derive(Debug, Clone)]
pub struct Leases {
    leases: BTreeMap<ChannelId, Lease>,
    next_token: LeaseToken,
    /// One past the largest tier ever seen; sizes [`Leases::leased_by_tier`].
    tiers: usize,
}

impl Leases {
    /// An empty table handing out tokens from *next_token*.
    pub fn new(next_token: LeaseToken) -> Leases {
        Leases {
            leases: BTreeMap::new(),
            next_token,
            tiers: 0,
        }
    }

    /// Rebuild the table from a manifest lease list and the counter
    /// that goes with it. The counter is also raised past every token
    /// in *snapshot*, so a manifest that trails its own lease list can
    /// still never hand out a token twice.
    pub fn restore(
        snapshot: &[(ChannelId, u8, u32, LeaseToken)],
        next_token: LeaseToken,
    ) -> Leases {
        let mut leases: Leases = Leases::new(next_token);
        for &(id, tier, deadline, token) in snapshot {
            leases.insert(id, tier, deadline, token);
        }
        leases
    }

    /// Grant *id* a lease and return its new token. Granting an already
    /// leased channel replaces its lease (and its token).
    pub fn grant(
        &mut self,
        id: ChannelId,
        tier: u8,
        deadline: u32,
    ) -> LeaseToken {
        let token: LeaseToken = self.next_token;
        self.next_token += 1;
        self.insert(id, tier, deadline, token);
        token
    }

    /// Extend *id*'s lease when *token* is its current token. Returns
    /// false and changes nothing otherwise.
    pub fn touch(
        &mut self,
        id: ChannelId,
        token: LeaseToken,
        deadline: u32,
    ) -> bool {
        match self.leases.get_mut(&id) {
            Some(lease) if lease.token == token => {
                lease.deadline = deadline;
                true
            }
            _ => false,
        }
    }

    /// End *id*'s lease and return its tier and token. The token is
    /// not checked: this is the server-side end used by finishing
    /// commands, which know the channel is theirs to finish.
    pub fn end(&mut self, id: ChannelId) -> Option<(u8, LeaseToken)> {
        let lease: Lease = self.leases.remove(&id)?;
        Some((lease.tier, lease.token))
    }

    /// The token of *id*'s lease, if it holds one.
    pub fn holder(&self, id: ChannelId) -> Option<LeaseToken> {
        self.leases.get(&id).map(|lease| lease.token)
    }

    /// The tier of *id*'s lease, if it holds one.
    pub fn tier(&self, id: ChannelId) -> Option<u8> {
        self.leases.get(&id).map(|lease| lease.tier)
    }

    /// Whether *id* holds a lease.
    pub fn is_leased(&self, id: ChannelId) -> bool {
        self.leases.contains_key(&id)
    }

    /// Remove and return every lease with `deadline <= now`.
    pub fn expired(&mut self, now: u32) -> Vec<(ChannelId, u8)> {
        let mut expired: Vec<(ChannelId, u8)> = Vec::new();
        self.leases.retain(|id, lease| {
            if lease.deadline <= now {
                expired.push((*id, lease.tier));
                false
            } else {
                true
            }
        });
        expired
    }

    /// The number of leases per tier, indexed by tier and sized to the
    /// largest tier ever seen in this table.
    pub fn leased_by_tier(&self) -> Vec<u64> {
        let mut counts: Vec<u64> = vec![0; self.tiers];
        for lease in self.leases.values() {
            counts[usize::from(lease.tier)] += 1;
        }
        counts
    }

    /// The whole table as `(id, tier, deadline, token)`, in id order.
    pub fn snapshot(&self) -> Vec<(ChannelId, u8, u32, LeaseToken)> {
        self.leases
            .iter()
            .map(|(id, lease)| (*id, lease.tier, lease.deadline, lease.token))
            .collect()
    }

    /// The next token a grant will use.
    pub fn next_token(&self) -> LeaseToken {
        self.next_token
    }

    /// Replay one WAL entry: a grant sets or replaces the lease and
    /// raises the counter past its token, an end removes the lease,
    /// anything else is ignored.
    pub fn apply(&mut self, entry: &Entry) {
        match entry {
            Entry::LeaseGrant {
                id,
                tier,
                deadline,
                token,
            } => self.insert(*id, *tier, *deadline, *token),
            Entry::LeaseEnd { id } => {
                self.leases.remove(id);
            }
            Entry::Put { .. }
            | Entry::Blob { .. }
            | Entry::Sched { .. }
            | Entry::Due { .. } => {}
        }
    }

    /// Insert or replace a lease, keeping the counter ahead of its token.
    fn insert(
        &mut self,
        id: ChannelId,
        tier: u8,
        deadline: u32,
        token: LeaseToken,
    ) {
        self.next_token = self.next_token.max(token.saturating_add(1));
        self.tiers = self.tiers.max(usize::from(tier) + 1);
        self.leases.insert(
            id,
            Lease {
                tier,
                deadline,
                token,
            },
        );
    }
}

/// Expire every lease due at or before *now*, requeue the channels
/// that are still scheduled, and make the expiry durable.
///
/// A channel is requeued only when its record is `scheduled` with
/// `HAS_NEXT_DUE` set, at the record's own `next_due`/`sched_seq` (the
/// schedule's liveness rule). Returns the requeued ids. Every expired
/// lease, requeued or not, gets a [`Entry::LeaseEnd`] through
/// [`Store::commit`], so a restart does not see it again. The requeue
/// happens in RAM first; if the `LeaseEnd` write then fails the error
/// is returned for the caller to log and alert on, and after a restart
/// the lease comes back from disk and simply expires again.
pub fn requeue_expired(
    store: &mut Store,
    schedule: &mut Schedule,
    leases: &mut Leases,
    now: u32,
) -> Result<Vec<ChannelId>, StoreError> {
    let expired: Vec<(ChannelId, u8)> = leases.expired(now);
    if expired.is_empty() {
        return Ok(Vec::new());
    }
    let mut ends: Vec<Entry> = Vec::with_capacity(expired.len());
    let mut requeued: Vec<ChannelId> = Vec::new();
    for (id, _tier) in expired {
        ends.push(Entry::LeaseEnd { id });
        let Some(channel) = store.get(id) else {
            continue;
        };
        let rec = channel.rec;
        if rec.state == State::Scheduled
            && rec.flags.contains(Flags::HAS_NEXT_DUE)
        {
            schedule.requeue(rec.tier, id, rec.next_due, rec.sched_seq);
            requeued.push(id);
        }
    }
    store.commit(ends)?;
    Ok(requeued)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::manifest::{self, Manifest, TierCursor};
    use crate::record::Record;
    use crate::schedule::ScheduleConfig;
    use crate::store::{StoreConfig, StoreError};

    const TIERS: u8 = 1;
    const TIMEOUT: u32 = 1_800;

    fn store_cfg() -> StoreConfig {
        StoreConfig {
            tiers: usize::from(TIERS),
            ..StoreConfig::default()
        }
    }

    fn sched_cfg() -> ScheduleConfig {
        ScheduleConfig {
            tiers: TIERS,
            ..ScheduleConfig::default()
        }
    }

    fn scheduled(tier: u8, due: u32, seq: u32) -> Record {
        let mut flags: Flags = Flags::default();
        flags.insert(Flags::HAS_NEXT_DUE);
        Record {
            state: State::Scheduled,
            tier,
            next_due: due,
            sched_seq: seq,
            flags,
            ..Record::default()
        }
    }

    /// Open the store, rebuild the schedule from the manifest cursors
    /// and the replayed `Sched` entries, and take the leases, exactly
    /// as the server does at startup.
    fn open(dir: &Path, now: u32) -> (Store, Schedule, Leases) {
        let mut store: Store = Store::open(dir, &store_cfg()).unwrap();
        let manifest: Manifest = manifest::read(dir)
            .unwrap()
            .unwrap_or_else(|| Manifest::empty(usize::from(TIERS)));
        let mut schedule: Schedule =
            Schedule::open(dir, &manifest.tiers, sched_cfg(), now).unwrap();
        let leases: Leases = store.take_leases();
        for (_, entry) in store.take_replayed_schedule() {
            if let Entry::Sched { tier, id, due, seq } = entry {
                schedule.add(tier, id, due, seq, now).unwrap();
            }
        }
        (store, schedule, leases)
    }

    /// The schedule's liveness rule, as the server applies it.
    fn is_live(store: &Store, id: ChannelId, due: u32, seq: u32) -> bool {
        match store.get(id) {
            Some(channel) => {
                channel.rec.state == State::Scheduled
                    && channel.rec.flags.contains(Flags::HAS_NEXT_DUE)
                    && channel.rec.next_due == due
                    && channel.rec.sched_seq == seq
            }
            None => false,
        }
    }

    fn pop(
        store: &Store,
        schedule: &mut Schedule,
        leases: &Leases,
        now: u32,
        n: usize,
    ) -> Vec<(ChannelId, u8)> {
        let tiers: Vec<u8> = (0..TIERS).collect();
        let mut live = |id: ChannelId, _tier: u8, due: u32, seq: u32| {
            is_live(store, id, due, seq)
        };
        schedule.pop(&tiers, n, now, &mut live, &|id| leases.is_leased(id))
    }

    /// Grant every popped channel a lease and write the grants as one
    /// WAL group, as a `POP` command does.
    fn grant_popped(
        store: &mut Store,
        leases: &mut Leases,
        popped: &[(ChannelId, u8)],
        now: u32,
    ) -> Vec<LeaseToken> {
        let mut entries: Vec<Entry> = Vec::new();
        let mut tokens: Vec<LeaseToken> = Vec::new();
        for &(id, tier) in popped {
            let deadline: u32 = now + TIMEOUT;
            let token: LeaseToken = leases.grant(id, tier, deadline);
            tokens.push(token);
            entries.push(Entry::LeaseGrant {
                id,
                tier,
                deadline,
                token,
            });
        }
        store.commit(entries).unwrap();
        tokens
    }

    /// The server's checkpoint: schedule first, then the store with
    /// the lease snapshot and counter.
    fn checkpoint(
        store: &mut Store,
        schedule: &mut Schedule,
        leases: &Leases,
    ) -> Result<(), StoreError> {
        let mut live = |id: ChannelId, _tier: u8, due: u32, seq: u32| {
            is_live(store, id, due, seq)
        };
        let cursors = schedule
            .checkpoint(&mut live, &|id| leases.is_leased(id))
            .unwrap();
        store.checkpoint(
            cursors,
            TierCursor::default(),
            leases.snapshot(),
            leases.next_token(),
        )
    }

    fn seed(
        store: &mut Store,
        schedule: &mut Schedule,
        id: ChannelId,
        now: u32,
        seq: u32,
    ) {
        store
            .commit(vec![Entry::Put {
                id,
                rec: scheduled(0, now, seq),
            }])
            .unwrap();
        schedule.add(0, id, now, seq, now).unwrap();
    }

    #[test]
    fn touch_extends_deadline() {
        let mut leases: Leases = Leases::new(0);
        let id: ChannelId = ChannelId(1);
        let token: LeaseToken = leases.grant(id, 3, 100);
        assert_eq!(leases.holder(id), Some(token));
        assert!(leases.touch(id, token, 200));
        assert_eq!(leases.snapshot(), vec![(id, 3, 200, token)]);
        // A different token changes nothing.
        assert!(!leases.touch(id, token + 1, 300));
        assert_eq!(leases.snapshot(), vec![(id, 3, 200, token)]);
    }

    #[test]
    fn touch_with_stale_token_fails() {
        let mut leases: Leases = Leases::new(0);
        let id: ChannelId = ChannelId(2);
        let old: LeaseToken = leases.grant(id, 0, 100);
        assert_eq!(leases.end(id), Some((0, old)));
        let new: LeaseToken = leases.grant(id, 1, 150);
        assert_ne!(new, old);
        assert!(!leases.touch(id, old, 999));
        assert_eq!(leases.holder(id), Some(new));
        assert_eq!(leases.snapshot(), vec![(id, 1, 150, new)]);
        assert!(leases.touch(id, new, 175));
        assert_eq!(leases.snapshot(), vec![(id, 1, 175, new)]);
    }

    #[test]
    fn regrant_replaces_token() {
        let mut leases: Leases = Leases::new(0);
        let id: ChannelId = ChannelId(3);
        let first: LeaseToken = leases.grant(id, 0, 100);
        let second: LeaseToken = leases.grant(id, 1, 200);
        assert_ne!(first, second);
        assert_eq!(leases.holder(id), Some(second));
        assert_eq!(leases.snapshot(), vec![(id, 1, 200, second)]);
        assert!(!leases.touch(id, first, 300));
        assert_eq!(leases.leased_by_tier(), vec![0, 1]);
        assert_eq!(leases.next_token(), second + 1);
    }

    #[test]
    fn release_is_idempotent() {
        let mut leases: Leases = Leases::new(0);
        let id: ChannelId = ChannelId(4);
        let token: LeaseToken = leases.grant(id, 2, 100);
        assert_eq!(leases.end(id), Some((2, token)));
        // Ending again is a no-op, whatever the caller's token.
        assert_eq!(leases.end(id), None);
        assert_eq!(leases.end(id), None);
        assert!(!leases.is_leased(id));
        assert_eq!(leases.holder(id), None);
        // The server-side end removes the lease without a token check.
        let next: LeaseToken = leases.grant(id, 0, 100);
        assert_eq!(leases.end(id), Some((0, next)));
        assert!(leases.end(id).is_none());
    }

    #[test]
    fn expired_rechecks_record() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 10_000;
        let (mut store, mut schedule, mut leases) = open(d.path(), now);
        let still_due: ChannelId = ChannelId(10);
        let rescheduled: ChannelId = ChannelId(11);
        seed(&mut store, &mut schedule, still_due, now, 1);
        seed(&mut store, &mut schedule, rescheduled, now, 1);
        let popped: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now, 10);
        assert_eq!(popped.len(), 2);
        grant_popped(&mut store, &mut leases, &popped, now);

        // The other worker finished and terminal-marked `rescheduled`:
        // the record is no longer scheduled, so its stale lease must
        // not requeue anything.
        let finished: Record = Record {
            state: State::Removed,
            ..Record::default()
        };
        store
            .commit(vec![Entry::Put {
                id: rescheduled,
                rec: finished,
            }])
            .unwrap();

        let requeued: Vec<ChannelId> = requeue_expired(
            &mut store,
            &mut schedule,
            &mut leases,
            now + TIMEOUT + 1,
        )
        .unwrap();
        assert_eq!(requeued, vec![still_due]);
        assert!(!leases.is_leased(still_due));
        assert!(!leases.is_leased(rescheduled));
        assert!(schedule.in_heap(0, still_due));
        assert!(!schedule.in_heap(0, rescheduled));

        let popped: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now + TIMEOUT + 1, 10);
        assert_eq!(popped, vec![(still_due, 0)]);

        // The expiry is durable: a restart sees no lease.
        drop(store);
        drop(schedule);
        let (_, _, leases) = open(d.path(), now + TIMEOUT + 1);
        assert!(!leases.is_leased(still_due));
        assert!(!leases.is_leased(rescheduled));
    }

    #[test]
    fn lease_survives_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 20_000;
        let id: ChannelId = ChannelId(20);
        let token: LeaseToken;
        {
            let (mut store, mut schedule, mut leases) = open(d.path(), now);
            seed(&mut store, &mut schedule, id, now, 1);
            let popped: Vec<(ChannelId, u8)> =
                pop(&store, &mut schedule, &leases, now, 10);
            assert_eq!(popped, vec![(id, 0)]);
            token = grant_popped(&mut store, &mut leases, &popped, now)[0];
            checkpoint(&mut store, &mut schedule, &leases).unwrap();
        }

        let (mut store, mut schedule, mut leases) = open(d.path(), now);
        assert!(leases.is_leased(id), "the lease did not survive restart");
        assert!(leases.touch(id, token, now + 2 * TIMEOUT));
        store
            .commit(vec![Entry::LeaseGrant {
                id,
                tier: 0,
                deadline: now + 2 * TIMEOUT,
                token,
            }])
            .unwrap();
        let popped: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now + 10, 10);
        assert!(popped.is_empty(), "a leased channel was popped: {popped:?}");
    }

    #[test]
    fn popped_entry_redelivered_after_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 30_000;
        let id: ChannelId = ChannelId(30);
        {
            let (mut store, mut schedule, mut leases) = open(d.path(), now);
            seed(&mut store, &mut schedule, id, now, 1);
            let popped: Vec<(ChannelId, u8)> =
                pop(&store, &mut schedule, &leases, now, 10);
            assert_eq!(popped, vec![(id, 0)]);
            grant_popped(&mut store, &mut leases, &popped, now);
            checkpoint(&mut store, &mut schedule, &leases).unwrap();
        }

        let (mut store, mut schedule, mut leases) = open(d.path(), now);
        let early: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now + 50, 10);
        assert!(early.is_empty(), "a live lease was popped: {early:?}");

        let requeued: Vec<ChannelId> = requeue_expired(
            &mut store,
            &mut schedule,
            &mut leases,
            now + TIMEOUT + 1,
        )
        .unwrap();
        assert_eq!(requeued, vec![id]);
        let popped: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now + TIMEOUT + 1, 10);
        assert_eq!(popped, vec![(id, 0)], "not redelivered exactly once");
        let again: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now + TIMEOUT + 1, 10);
        assert!(again.is_empty(), "redelivered twice: {again:?}");
        drop(store);
        drop(schedule);

        let (_, _, leases) = open(d.path(), now + TIMEOUT + 1);
        assert!(!leases.is_leased(id), "the expiry was not durable");
    }

    #[test]
    fn tokens_never_reused_across_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let now: u32 = 40_000;
        let first: ChannelId = ChannelId(40);
        let second: ChannelId = ChannelId(41);
        let before: Vec<LeaseToken>;
        {
            let (mut store, mut schedule, mut leases) = open(d.path(), now);
            seed(&mut store, &mut schedule, first, now, 1);
            seed(&mut store, &mut schedule, second, now, 1);
            let popped: Vec<(ChannelId, u8)> =
                pop(&store, &mut schedule, &leases, now, 10);
            assert_eq!(popped.len(), 2);
            before = grant_popped(&mut store, &mut leases, &popped, now);
            assert_eq!(before, vec![0, 1]);
            checkpoint(&mut store, &mut schedule, &leases).unwrap();
        }

        let (mut store, mut schedule, mut leases) = open(d.path(), now);
        assert_eq!(leases.next_token(), 2);
        let third: ChannelId = ChannelId(42);
        seed(&mut store, &mut schedule, third, now, 1);
        let popped: Vec<(ChannelId, u8)> =
            pop(&store, &mut schedule, &leases, now, 10);
        assert_eq!(popped, vec![(third, 0)]);
        let after: Vec<LeaseToken> =
            grant_popped(&mut store, &mut leases, &popped, now);
        assert_eq!(after, vec![2], "a token was reused after restart");
        assert!(!before.contains(&after[0]));
        assert_eq!(leases.leased_by_tier(), vec![3]);
    }
}
