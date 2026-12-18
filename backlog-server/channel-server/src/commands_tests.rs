use super::*;
use std::path::Path;

use crate::backpressure::Caps;
use crate::leases::Leases;
use crate::owner::{Owner, OwnerConfig};
use crate::record::Record;
use crate::store::StoreConfig;

const NOW: u32 = 1_700_000_000;
const LEASE: u32 = 100;
const VALID: &str = "UCIDDTKpFprPwQ36bbhYbSvw";

fn store_config(tiers: u8) -> StoreConfig {
    StoreConfig {
        tiers: usize::from(tiers),
        ..StoreConfig::default()
    }
}

fn owner(dir: &Path) -> Owner {
    Owner::open(
        dir,
        &store_config(2),
        OwnerConfig {
            tiers: 2,
            lease_seconds: LEASE,
            caps: Caps::default(),
        },
        NOW,
    )
    .unwrap()
}

fn enqueue(
    id: ChannelId,
    tier: u8,
    priority: bool,
    source: SourceSpec,
) -> Request {
    Request::Enqueue {
        id,
        mode: EnqueueMode::Scheduled,
        source,
        priority,
        tier,
    }
}

fn enqueue_scheduled(id: ChannelId, tier: u8) -> Request {
    enqueue(id, tier, false, SourceSpec::Fixed(Source::Cli))
}

fn enqueue_new(id: ChannelId, tier: u8, priority: bool) -> Request {
    Request::Enqueue {
        id,
        mode: EnqueueMode::New,
        source: SourceSpec::Fixed(Source::Cli),
        priority,
        tier,
    }
}

fn promote(id: ChannelId, tier: u8, fields: &[(&str, &str)]) -> Request {
    Request::Promote {
        id,
        tier,
        fields: fields
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    }
}

fn granted(reply: &Value) -> Vec<(ChannelId, u8, u64)> {
    let Value::Array(Some(items)) = reply else {
        panic!("POP reply is not an array: {reply:?}");
    };
    assert_eq!(items[0], Value::Int(0), "unexpected POP status");
    let Value::Array(Some(list)) = &items[1] else {
        panic!("POP batch is not an array: {reply:?}");
    };
    list.iter()
        .map(|item| {
            let Value::Array(Some(triple)) = item else {
                panic!("POP element is not an array: {item:?}");
            };
            let Value::Bulk(Some(id)) = &triple[0] else {
                panic!("POP id is not a bulk string: {item:?}");
            };
            let id: ChannelId =
                ChannelId::parse(std::str::from_utf8(id).expect("id is UTF-8"))
                    .expect("POP id parses");
            let Value::Int(tier) = triple[1] else {
                panic!("POP tier is not an integer: {item:?}");
            };
            let Value::Int(token) = triple[2] else {
                panic!("POP token is not an integer: {item:?}");
            };
            (id, u8::try_from(tier).unwrap(), token as u64)
        })
        .collect()
}

fn pop(
    owner: &mut Owner,
    n: usize,
    tiers: &[u8],
    now: u32,
) -> Vec<(ChannelId, u8, u64)> {
    let reply: Value = owner.handle(
        Request::Pop {
            n,
            tiers: tiers.to_vec(),
        },
        now,
    );
    granted(&reply)
}

fn put(owner: &mut Owner, id: ChannelId, rec: Record) {
    owner
        .store
        .commit(vec![Entry::Put { id, rec }])
        .expect("seed record");
}

fn record(owner: &Owner, id: ChannelId) -> Record {
    owner.store.get(id).expect("channel exists").rec
}

fn blob(owner: &Owner, id: ChannelId, field: BlobField) -> Option<String> {
    owner
        .store
        .get(id)
        .expect("channel exists")
        .blobs
        .get(field)
        .map(str::to_string)
}

#[test]
fn enqueue_scheduled_noop_when_queued() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1);

    assert_eq!(owner.handle(enqueue_scheduled(id, 0), NOW), Value::Int(1));
    let first: Record = record(&owner, id);
    let seq: u32 = first.sched_seq;
    let due: u32 = first.next_due;

    // A second ordinary enqueue is a no-op.
    assert_eq!(
        owner.handle(enqueue_scheduled(id, 0), NOW + 5),
        Value::Int(1)
    );
    // And so is a priority enqueue while the channel is queued.
    let priority: Request =
        enqueue(id, 0, true, SourceSpec::Fixed(Source::Cli));
    assert_eq!(owner.handle(priority, NOW + 10), Value::Int(1));

    let after: Record = record(&owner, id);
    assert_eq!(after.sched_seq, seq, "the sequence moved");
    assert_eq!(after.next_due, due, "the due time moved");
    assert_eq!(owner.schedule.heap_len(0), 1, "an entry was duplicated");
}

#[test]
fn enqueue_scheduled_readds_when_leased() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(2);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    let before: Record = record(&owner, id);
    assert!(owner.leases.is_leased(id));

    assert_eq!(
        owner.handle(enqueue_scheduled(id, 0), NOW + 10),
        Value::Int(1)
    );
    let after: Record = record(&owner, id);
    assert!(!owner.leases.is_leased(id), "the lease was not ended");
    assert_eq!(after.next_due, NOW + 10);
    assert_ne!(after.sched_seq, before.sched_seq);

    let again: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW + 10);
    assert_eq!(again.len(), 1, "the re-added channel did not pop");
    assert_eq!(again[0].0, id);
}

#[test]
fn enqueue_refuses_terminal() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(3);
    let terminal: Record = Record {
        state: State::Removed,
        tier: 1,
        sched_seq: 9,
        ..Record::default()
    };
    put(&mut owner, id, terminal);

    assert_eq!(owner.handle(enqueue_scheduled(id, 0), NOW), Value::Int(0));
    let after: Record = record(&owner, id);
    assert_eq!(after.state, State::Removed);
    assert_eq!(after.sched_seq, 9);
    assert_eq!(owner.schedule.heap_len(0), 0);
    assert_eq!(owner.schedule.heap_len(1), 0);
}

#[test]
fn enqueue_new_known_and_terminal() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(4);

    let reply: Value = owner.handle(enqueue_new(id, 1, true), NOW);
    assert_eq!(reply, Value::Bulk(Some(b"enqueued".to_vec())));
    let created: Record = record(&owner, id);
    assert_eq!(created.tier, 1, "new mode ignored the tier argument");
    assert_eq!(created.next_due, NOW, "new mode honoured priority");

    assert_eq!(
        owner.handle(enqueue_new(id, 0, false), NOW + 5),
        Value::Bulk(Some(b"known".to_vec()))
    );

    let terminal: Record = Record {
        state: State::Terminated,
        ..Record::default()
    };
    put(&mut owner, id, terminal);
    assert_eq!(
        owner.handle(enqueue_new(id, 0, false), NOW + 5),
        Value::Bulk(Some(b"terminal".to_vec()))
    );
}

#[test]
fn pop_follows_tier_order() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let low: ChannelId = ChannelId(10);
    let high: ChannelId = ChannelId(11);
    owner.handle(enqueue_scheduled(low, 0), NOW);
    owner.handle(enqueue_scheduled(high, 1), NOW);

    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 2, &[1, 0], NOW);
    assert_eq!(popped.len(), 2);
    assert_eq!(popped[0].0, high);
    assert_eq!(popped[0].1, 1);
    assert_eq!(popped[1].0, low);
    assert_eq!(popped[1].1, 0);
    assert!(owner.leases.is_leased(high));
    assert!(owner.leases.is_leased(low));
}

#[test]
fn release_requeues_popped() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(12);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
        assert_eq!(popped.len(), 1);
        let token: u64 = popped[0].2;
        assert_eq!(
            owner.handle(Request::Release { id, token, delay_seconds: 0 }, NOW),
            Value::Int(1)
        );
        assert!(!owner.leases.is_leased(id));
        // Released at now: it is due again at once.
        owner.checkpoint().unwrap();
    }
    // After a checkpoint and restart the re-added entry is still
    // there.
    let mut owner: Owner = owner(d.path());
    let again: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(again.len(), 1, "the released entry did not survive");
    assert_eq!(again[0].0, id);
}

#[test]
fn release_noop_when_already_queued() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(13);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let before: Record = record(&owner, id);

    assert_eq!(
        owner.handle(Request::Release { id, token: 0, delay_seconds: 0 }, NOW + 5),
        Value::Int(0)
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.sched_seq, before.sched_seq);
    assert_eq!(after.next_due, before.next_due);
    assert_eq!(owner.schedule.heap_len(0), 1);
}

#[test]
fn release_noop_when_terminal() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(14);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    let token: u64 = popped[0].2;

    let terminal: Record = Record {
        state: State::Removed,
        ..Record::default()
    };
    put(&mut owner, id, terminal);

    assert_eq!(
        owner.handle(Request::Release { id, token, delay_seconds: 0 }, NOW),
        Value::Int(0)
    );
    assert!(!owner.leases.is_leased(id), "the lease was not ended");
    assert!(pop(&mut owner, 1, &[0], NOW).is_empty());
}

#[test]
fn release_after_no_respawn_is_noop() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(15);
    let no_respawn: Record = Record {
        state: State::Scheduled,
        tier: 0,
        next_due: NOW,
        sched_seq: 5,
        ..Record::default()
    };
    // HAS_NEXT_DUE is clear: a finishing command scheduled nothing.
    put(&mut owner, id, no_respawn);

    assert_eq!(
        owner.handle(Request::Release { id, token: 5, delay_seconds: 0 }, NOW),
        Value::Int(0)
    );
    assert_eq!(owner.schedule.heap_len(0), 0, "the channel came back");
    let after: Record = record(&owner, id);
    assert_eq!(after.sched_seq, 5);
    assert!(!after.flags.contains(Flags::HAS_NEXT_DUE));
}

#[test]
fn release_with_stale_token_is_noop() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(16);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let first: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    let stale: u64 = first[0].2;

    // The lease expires and a second worker pops the channel.
    let later: u32 = NOW + LEASE + 1;
    owner.expire_leases(later).unwrap();
    let second: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], later);
    assert_eq!(second.len(), 1);
    let fresh: u64 = second[0].2;
    assert_ne!(fresh, stale);

    assert_eq!(
        owner.handle(Request::Release { id, token: stale, delay_seconds: 0 }, later),
        Value::Int(0)
    );
    assert_eq!(owner.leases.holder(id), Some(fresh), "stale release won");
    assert_eq!(
        owner.handle(Request::Release { id, token: fresh, delay_seconds: 0 }, later),
        Value::Int(1)
    );
}

#[test]
fn release_delay_survives_restart() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(120);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
        let token: u64 = popped[0].2;
        let before: Record = record(&owner, id);
        assert_eq!(
            owner.handle(
                Request::Release {
                    id,
                    token,
                    delay_seconds: 86400,
                },
                NOW,
            ),
            Value::Int(1)
        );
        let after: Record = record(&owner, id);
        assert_eq!(after.tier, before.tier);
        assert_eq!(after.state, before.state);
        assert_eq!(after.sched_seq, before.sched_seq.wrapping_add(1));
        assert_eq!(after.next_due, NOW + 86400);
        assert!(!owner.leases.is_leased(id));
        assert!(pop(&mut owner, 1, &[0], NOW + 86399).is_empty());
        owner.checkpoint().unwrap();
    }
    let mut owner: Owner = owner(d.path());
    assert!(pop(&mut owner, 1, &[0], NOW + 86399).is_empty());
    let again: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 1, &[0], NOW + 86400);
    assert_eq!(again.len(), 1, "the delayed entry did not survive");
    assert_eq!(again[0].0, id);
}

#[test]
fn release_delay_saturates() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(121);
    let mut owner: Owner = owner(d.path());
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(
        owner.handle(
            Request::Release {
                id,
                token: popped[0].2,
                delay_seconds: u32::MAX,
            },
            NOW,
        ),
        Value::Int(1)
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.next_due, u32::MAX);
    assert!(pop(&mut owner, 1, &[0], u32::MAX - 1).is_empty());
}

#[test]
fn info_advertises_delayed_release() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let owner: Owner = owner(d.path());
    let pairs: Vec<(Value, Value)> = owner.info_pairs();
    assert!(
        pairs.contains(&(meta_key("delayed_release"), Value::Int(1))),
        "{pairs:?}"
    );
}

#[test]
fn promote_carries_fields_hsetnx() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(17);
    let fields: [(&str, &str); 4] = [
        ("subscriber_count", "7"),
        ("channel_title", "Title"),
        ("handle", "carried-handle"),
        ("resolve_attempts", "3"),
    ];
    assert_eq!(owner.handle(promote(id, 0, &fields), NOW), Value::Int(1));
    let created: Record = record(&owner, id);
    assert_eq!(created.state, State::Scheduled);
    assert_eq!(created.tier, 0);
    assert_eq!(created.next_due, NOW);
    assert_eq!(created.meta_subs.get(), Some(7));
    assert_eq!(
        blob(&owner, id, BlobField::ChannelTitle),
        Some("Title".to_string())
    );
    assert_eq!(
        blob(&owner, id, BlobField::Handle),
        Some("carried-handle".to_string())
    );

    // A second promote keeps the fields the record already has
    // (HSETNX) but forces the new handle; the channel is queued, so
    // its due and sequence stay.
    let seq: u32 = created.sched_seq;
    let due: u32 = created.next_due;
    let fields: [(&str, &str); 3] = [
        ("subscriber_count", "9"),
        ("channel_title", "Other"),
        ("handle", "new-handle"),
    ];
    assert_eq!(
        owner.handle(promote(id, 0, &fields), NOW + 50),
        Value::Int(0)
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.meta_subs.get(), Some(7), "HSETNX overwrote a value");
    assert_eq!(after.sched_seq, seq);
    assert_eq!(after.next_due, due);
    assert_eq!(
        blob(&owner, id, BlobField::ChannelTitle),
        Some("Title".to_string())
    );
    assert_eq!(
        blob(&owner, id, BlobField::Handle),
        Some("new-handle".to_string())
    );
}

#[test]
fn promote_queued_keeps_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(18);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let before: Record = record(&owner, id);
    let fields: [(&str, &str); 1] = [("channel_title", "T")];

    assert_eq!(
        owner.handle(promote(id, 0, &fields), NOW + 10),
        Value::Int(0)
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.next_due, before.next_due);
    assert_eq!(after.sched_seq, before.sched_seq);
    assert_eq!(owner.schedule.heap_len(0), 1);
}

#[test]
fn every_finishing_command_ends_lease() {
    // MARKPARTIAL 0 is not here: retries used up only count the attempt
    // and the caller finishes with UPDATETIER (see
    // markpartial_exhausted_keeps_lease_until_updatetier).
    let commands: [&str; 10] = [
        "ENQUEUE",
        "PROMOTE",
        "UPDATETIER",
        "UPDATETIER no progress",
        "RETRYMISSING",
        "MARK",
        "MARKPARTIAL 1",
        "MARKSOFT",
        "NOTFOUNDCONFIRMED 0",
        "NOTFOUNDCONFIRMED 1",
    ];
    for command in commands {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = owner(d.path());
        let id: ChannelId = ChannelId(19);
        owner.handle(enqueue_scheduled(id, 0), NOW);
        let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
        assert_eq!(popped.len(), 1);
        assert!(owner.leases.is_leased(id));

        let reply: Value = match command {
            "ENQUEUE" => owner.handle(enqueue_scheduled(id, 0), NOW + 5),
            "PROMOTE" => {
                owner.handle(promote(id, 0, &[("handle", "h")]), NOW + 5)
            }
            "UPDATETIER" => {
                let mut args: UpdateTierArgs = tier_args(id);
                args.expected = None;
                args.interval = 1_000;
                owner.handle(Request::UpdateTier(args), NOW + 5)
            }
            "UPDATETIER no progress" => {
                let mut args: UpdateTierArgs = tier_args(id);
                args.interval = 1_000;
                args.with_progress = false;
                owner.handle(Request::UpdateTier(args), NOW + 5)
            }
            "RETRYMISSING" => owner.handle(
                Request::RetryMissing {
                    id,
                    now: NOW + 5,
                    missing_base: 86_400,
                    catch_all_tier: 1,
                    catch_all_interval: 604_800,
                    unpublished_retries: 1,
                },
                NOW + 5,
            ),
            "MARK" => owner.handle(mark_request(id, State::NotFound), NOW + 5),
            "MARKPARTIAL 1" => owner.handle(
                Request::MarkPartial {
                    id,
                    last_error: None,
                    retry_seconds: 100,
                    max_retries: 1,
                    expected: None,
                },
                NOW + 5,
            ),
            "MARKSOFT" => owner.handle(
                Request::MarkSoft {
                    id,
                    last_error: None,
                    hard_threshold: 5,
                    retry_seconds: 100,
                },
                NOW + 5,
            ),
            "NOTFOUNDCONFIRMED 0" => owner.handle(
                Request::NotFoundConfirmed {
                    id,
                    last_error: None,
                    threshold: 5,
                    retry_seconds: 100,
                },
                NOW + 5,
            ),
            "NOTFOUNDCONFIRMED 1" => owner.handle(
                Request::NotFoundConfirmed {
                    id,
                    last_error: None,
                    threshold: 1,
                    retry_seconds: 100,
                },
                NOW + 5,
            ),
            other => panic!("unhandled finishing command {other}"),
        };
        assert!(!matches!(reply, Value::Error(_)), "{command}: {reply:?}");
        assert!(
            !owner.leases.is_leased(id),
            "{command} did not end the lease"
        );
        let leased: Vec<u64> = owner.leases.leased_by_tier();
        let due: &[u64] = &owner.store.counts().due_by_tier;
        for (tier, &count) in leased.iter().enumerate() {
            assert!(
                count <= due.get(tier).copied().unwrap_or(0),
                "{command}: leased {count} > due {} at tier {tier}",
                due.get(tier).copied().unwrap_or(0)
            );
        }
    }
}

#[test]
fn priority_enqueue_pops_before_past_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let normal: ChannelId = ChannelId(20);
    let priority: ChannelId = ChannelId(21);
    owner.handle(enqueue_scheduled(normal, 0), NOW);
    owner.handle(
        enqueue(priority, 0, true, SourceSpec::Fixed(Source::Cli)),
        NOW,
    );

    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    assert_eq!(popped[0].0, priority, "priority did not pop first");
}

#[test]
fn enqueue_open_ended_source_keeps_label() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let label: &str = "3rdparty:kaggle:some-slug";
    let id: ChannelId = ChannelId(22);
    let request: Request =
        enqueue(id, 0, false, SourceSpec::Label(label.to_string()));
    assert_eq!(owner.handle(request, NOW), Value::Int(1));

    let rec: Record = record(&owner, id);
    assert_eq!(rec.source, Source::Other);
    assert_eq!(
        blob(&owner, id, BlobField::SourceLabel),
        Some(label.to_string())
    );

    let fixed: ChannelId = ChannelId(23);
    owner.handle(
        enqueue(fixed, 0, false, SourceSpec::Fixed(Source::Rss)),
        NOW,
    );
    assert_eq!(record(&owner, fixed).source, Source::Rss);
    assert_eq!(blob(&owner, fixed, BlobField::SourceLabel), None);
}

#[test]
fn promote_ignores_resolve_attempts() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(24);
    let fields: [(&str, &str); 2] =
        [("resolve_attempts", "3"), ("handle", "h")];
    assert_eq!(owner.handle(promote(id, 0, &fields), NOW), Value::Int(1));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.field("resolve_attempts"), None);
    assert_eq!(blob(&owner, id, BlobField::Handle), Some("h".to_string()));
}

#[test]
fn promote_unknown_field_errors() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(25);
    let reply: Value = owner.handle(promote(id, 0, &[("bogus", "1")]), NOW);
    let Value::Error(message) = &reply else {
        panic!("expected an error reply, got {reply:?}");
    };
    assert!(message.contains("unknown field bogus"), "{message:?}");
    assert!(owner.store.get(id).is_none(), "a record was written");
}

#[test]
fn parse_rejects_bad_arity_and_ids() {
    let cases: [(&[&str], &str); 11] = [
        (
            &["CHANNEL.ENQUEUE", VALID, "scheduled", "cli", "0"],
            "expects 5",
        ),
        (
            &[
                "CHANNEL.ENQUEUE",
                "ucIDDTKpFprPwQ36bbhYbSvw",
                "scheduled",
                "cli",
                "0",
                "0",
            ],
            "bad channel ID",
        ),
        (&["CHANNEL.POP", "x", "0"], "count"),
        (&["CHANNEL.POP", "1", "nope"], "tier"),
        (&["CHANNEL.POP", "1"], "expects 2"),
        (&["CHANNEL.PROMOTE", VALID, "0", "not json"], "JSON"),
        (&["CHANNEL.RELEASE", VALID, "x"], "token"),
        (&["CHANNEL.RELEASE", VALID], "2 or 3"),
        (&["CHANNEL.RELEASE", VALID, "1", "-1"], "delay_seconds"),
        (
            &["CHANNEL.RELEASE", VALID, "1", "99999999999999"],
            "delay_seconds",
        ),
        (&["CHANNEL.NOPE", "1"], "unknown command"),
    ];
    for (args, expected) in cases {
        let args: Vec<Vec<u8>> =
            args.iter().map(|arg| arg.as_bytes().to_vec()).collect();
        let err: String =
            Request::parse(&args).expect_err("bad arguments parsed");
        assert!(err.contains(expected), "{err:?} does not name {expected:?}");
    }
    // A valid command parses.
    let args: Vec<Vec<u8>> =
        ["CHANNEL.ENQUEUE", VALID, "scheduled", "cli", "0", "0"]
            .iter()
            .map(|arg| arg.as_bytes().to_vec())
            .collect();
    assert!(Request::parse(&args).is_ok());
}

#[test]
fn touch_extends_and_survives_restart() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(26);
    let token: u64;
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
        token = popped[0].2;
        assert_eq!(
            owner.handle(Request::Touch { id, token }, NOW + 50),
            Value::Int(1)
        );
        let leases: &Leases = &owner.leases;
        assert_eq!(leases.snapshot(), vec![(id, 0, NOW + 50 + LEASE, token)]);
        // A stale token changes nothing.
        assert_eq!(
            owner.handle(
                Request::Touch {
                    id,
                    token: token + 99
                },
                NOW + 60
            ),
            Value::Int(0)
        );
        owner.checkpoint().unwrap();
    }

    let mut owner: Owner = owner(d.path());
    assert!(owner.leases.is_leased(id));
    assert_eq!(owner.leases.holder(id), Some(token));
    assert_eq!(
        owner.leases.snapshot(),
        vec![(id, 0, NOW + 50 + LEASE, token)],
        "the extended deadline did not survive the restart"
    );
    assert_eq!(
        owner.handle(Request::Touch { id, token }, NOW + 60),
        Value::Int(1)
    );
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry: std::fs::DirEntry = entry.unwrap();
        let target: std::path::PathBuf = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Every command that schedules a channel writes the schedule entry in
/// its own WAL group. Schedule files are only fsynced at a checkpoint,
/// so after a power loss they are back at the last checkpoint; the WAL
/// replay must re-add the entry or the channel is orphaned (its record
/// says queued, but no entry exists).
#[test]
fn scheduled_channel_survives_power_loss_before_checkpoint() {
    type Step = fn(&mut Owner, ChannelId);
    let nothing: Step = |_, _| {};
    let cases: [(&str, Step, Step); 4] = [
        ("enqueue scheduled", nothing, |owner, id| {
            assert_eq!(
                owner.handle(enqueue_scheduled(id, 1), NOW),
                Value::Int(1)
            );
        }),
        ("enqueue new", nothing, |owner, id| {
            assert_eq!(
                owner.handle(enqueue_new(id, 1, false), NOW),
                bulk("enqueued")
            );
        }),
        ("promote", nothing, |owner, id| {
            assert_eq!(
                owner.handle(promote(id, 1, &[("handle", "@x")]), NOW),
                Value::Int(1)
            );
        }),
        (
            "release",
            |owner, id| {
                owner.handle(enqueue_scheduled(id, 1), NOW);
            },
            |owner, id| {
                let popped: Vec<(ChannelId, u8, u64)> =
                    pop(owner, 1, &[1], NOW);
                assert_eq!(popped.len(), 1);
                let token: u64 = popped[0].2;
                assert_eq!(
                    owner.handle(Request::Release { id, token, delay_seconds: 0 }, NOW),
                    Value::Int(1)
                );
            },
        ),
    ];
    for (name, prepare, act) in cases {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let synced: tempfile::TempDir = tempfile::tempdir().unwrap();
        let sched: std::path::PathBuf = d.path().join("sched");
        let id: ChannelId = ChannelId(900);
        {
            let mut owner: Owner = owner(d.path());
            prepare(&mut owner, id);
            owner.checkpoint().unwrap();
            if sched.exists() {
                copy_dir(&sched, synced.path());
            }
            act(&mut owner, id);
            // Dropped without a checkpoint, then the schedule files
            // lose every write since the checkpoint.
        }
        std::fs::remove_dir_all(&sched).unwrap();
        copy_dir(synced.path(), &sched);
        let mut owner: Owner = owner(d.path());
        let popped: Vec<(ChannelId, u8, u64)> =
            pop(&mut owner, 10, &[0, 1], NOW + 1);
        assert_eq!(
            popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
            vec![(id, 1)],
            "{name}: the scheduled channel was lost"
        );
    }
}

#[test]
fn enqueue_and_promote_reject_out_of_range_tier() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(901);
    let requests: [Request; 3] = [
        enqueue_scheduled(id, 2),
        enqueue_new(id, 2, false),
        promote(id, 2, &[("handle", "@x")]),
    ];
    for req in requests {
        let reply: Value = owner.handle(req, NOW);
        let Value::Error(text) = &reply else {
            panic!("expected an error, got {reply:?}");
        };
        assert!(text.contains("tier 2 out of range"), "{text}");
        assert!(owner.store.get(id).is_none(), "a record was written");
    }
}

/// A stored record whose tier the schedule has no queue for (the tier
/// count was lowered) is scheduled in tier 0 and keeps its tier.
#[test]
fn stored_out_of_range_tier_schedules_in_tier_zero() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(902);
    {
        let mut owner: Owner = owner(d.path());
        put(
            &mut owner,
            id,
            Record {
                tier: 7,
                state: State::PendingResolution,
                ..Record::default()
            },
        );
        assert_eq!(owner.handle(enqueue_scheduled(id, 0), NOW), Value::Int(1));
        assert_eq!(record(&owner, id).tier, 7);
    }
    // Also after a crash: the replayed entry is in tier 0.
    let mut owner: Owner = owner(d.path());
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.iter().map(|g| g.0).collect::<Vec<_>>(), vec![id]);
}

// ---- Task 12b: meta, state, counts and stats commands ----

use crate::record::{ForceMode, ForceSource, Opt32, Opt64};

fn setmeta(id: ChannelId, pairs: &[(&str, &str)]) -> Request {
    Request::SetMeta {
        id,
        fields: pairs
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect(),
    }
}

fn delmeta(id: ChannelId, fields: &[&str]) -> Request {
    Request::DelMeta {
        id,
        fields: fields.iter().map(|name| name.to_string()).collect(),
    }
}

fn mgetmeta(fields: &[&str], ids: &[ChannelId]) -> Request {
    Request::MGetMeta {
        fields: fields.iter().map(|name| name.to_string()).collect(),
        ids: ids.to_vec(),
    }
}

fn map_get(reply: &Value, key: &str) -> Option<Value> {
    let Value::Map(pairs) = reply else {
        panic!("reply is not a map: {reply:?}");
    };
    pairs.iter().find_map(|(name, value)| {
        let Value::Bulk(Some(name)) = name else {
            return None;
        };
        (name.as_slice() == key.as_bytes()).then(|| value.clone())
    })
}

fn map_int(reply: &Value, key: &str) -> i64 {
    match map_get(reply, key) {
        Some(Value::Int(value)) => value,
        other => panic!("map key {key:?} is not an integer: {other:?}"),
    }
}

fn map_bulk(reply: &Value, key: &str) -> Option<Value> {
    map_get(reply, key)
}

fn mget_item(reply: &Value, index: usize) -> Value {
    let Value::Array(Some(items)) = reply else {
        panic!("MGETMETA reply is not an array: {reply:?}");
    };
    items[index].clone()
}

fn text_of(value: &Value) -> Option<String> {
    match value {
        Value::Bulk(Some(bytes)) => {
            Some(String::from_utf8(bytes.clone()).unwrap())
        }
        Value::Bulk(None) => None,
        other => panic!("value is not a bulk string: {other:?}"),
    }
}

fn arg_vec(args: &[&str]) -> Vec<Vec<u8>> {
    args.iter().map(|arg| arg.as_bytes().to_vec()).collect()
}

#[test]
fn setmeta_rejects_reserved() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(30);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let before: Record = record(&owner, id);

    for name in ["state", "tier", "next_due"] {
        let reply: Value = owner.handle(setmeta(id, &[(name, "1")]), NOW);
        let Value::Error(message) = &reply else {
            panic!("{name}: expected an error, got {reply:?}");
        };
        assert!(
            message.contains(&format!("reserved field {name}")),
            "{message:?}"
        );
    }
    let after: Record = record(&owner, id);
    assert_eq!(after, before, "a reserved field was written");
}

#[test]
fn delmeta_rejects_reserved_and_derived() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(31);
    owner.handle(enqueue_scheduled(id, 0), NOW);

    for name in ["state", "tier", "next_due"] {
        let reply: Value = owner.handle(delmeta(id, &[name]), NOW);
        let Value::Error(message) = &reply else {
            panic!("{name}: expected an error, got {reply:?}");
        };
        assert!(message.contains("reserved field"), "{message:?}");
    }
    for name in ["listing_bucket", "channel_id"] {
        let reply: Value = owner.handle(delmeta(id, &[name]), NOW);
        let Value::Error(message) = &reply else {
            panic!("{name}: expected an error, got {reply:?}");
        };
        assert!(
            message.contains(&format!("derived field {name}")),
            "{message:?}"
        );
    }
}

#[test]
fn counts_scheduled_is_queued() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let leased: ChannelId = ChannelId(32);
    owner.handle(enqueue_scheduled(leased, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    // A no-respawn channel: scheduled but HAS_NEXT_DUE is clear.
    let no_respawn: ChannelId = ChannelId(33);
    put(
        &mut owner,
        no_respawn,
        Record {
            state: State::Scheduled,
            tier: 0,
            sched_seq: 5,
            ..Record::default()
        },
    );

    let reply: Value = owner.handle(Request::Counts, NOW);
    assert_eq!(map_int(&reply, "state:scheduled"), 0);
    assert_eq!(map_int(&reply, "tier:0"), 0);
}

#[test]
fn counts_exclude_leased_from_tier() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let first: ChannelId = ChannelId(34);
    let second: ChannelId = ChannelId(35);
    owner.handle(enqueue_scheduled(first, 0), NOW);
    owner.handle(enqueue_scheduled(second, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);

    let reply: Value = owner.handle(Request::Counts, NOW);
    assert_eq!(map_int(&reply, "tier:0"), 1);
    assert_eq!(map_int(&reply, "state:scheduled"), 1);
}

#[test]
fn schedstats_stops_when_the_client_is_gone() {
    // The connection layer sets this flag when it gives up on the
    // request; the scan must stop instead of reading every schedule
    // file for a reply nobody will read, so its slot comes back now
    // rather than an hour later.
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    owner.handle(enqueue_scheduled(ChannelId(36), 0), NOW);
    let Reply::Scan(job) = owner.dispatch(Request::SchedStats, NOW) else {
        panic!("SCHEDSTATS is a scan");
    };
    let mut job: crate::scan::ScanJob = job;
    job.set_cancel(std::sync::Arc::new(std::sync::atomic::AtomicBool::new(
        true,
    )));
    match job.run_outcome() {
        crate::scan::ScanOutcome::Reply(Value::Error(err)) => {
            assert_eq!(err, "ERR scan cancelled");
        }
        crate::scan::ScanOutcome::Reply(other) => {
            panic!("an abandoned scan answered {other:?}");
        }
    }
}

#[test]
fn schedstats_counts_live_entries() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let low: ChannelId = ChannelId(36);
    let high: ChannelId = ChannelId(37);
    owner.handle(enqueue_scheduled(low, 0), NOW);
    owner.handle(enqueue_scheduled(high, 1), NOW);

    let reply: Value = owner.handle(Request::SchedStats, NOW);
    assert_eq!(map_int(&reply, "tier:0:live"), 1);
    assert_eq!(map_int(&reply, "tier:0:leased"), 0);
    assert_eq!(map_int(&reply, "tier:0:queued"), 1);
    assert_eq!(map_int(&reply, "tier:1:live"), 1);

    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    let reply: Value = owner.handle(Request::SchedStats, NOW);
    assert_eq!(map_int(&reply, "tier:0:live"), 1);
    assert_eq!(map_int(&reply, "tier:0:leased"), 1);
    assert_eq!(map_int(&reply, "tier:0:queued"), 0);
}

#[test]
fn mgetmeta_falls_back_to_parked_counts() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(38);
    put(
        &mut owner,
        id,
        Record {
            state: State::NoVideos,
            parked_subs: Opt32::from_option(Some(5)),
            ..Record::default()
        },
    );

    let reply: Value =
        owner.handle(mgetmeta(&["subscriber_count"], &[id]), NOW);
    let item: Value = mget_item(&reply, 0);
    let Value::Array(Some(values)) = &item else {
        panic!("MGETMETA element is not an array: {item:?}");
    };
    assert_eq!(text_of(&values[0]), Some("5".to_string()));
}

#[test]
fn mgetmeta_prefers_meta_count() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(39);
    put(
        &mut owner,
        id,
        Record {
            state: State::NoVideos,
            meta_subs: Opt32::from_option(Some(7)),
            parked_subs: Opt32::from_option(Some(5)),
            parked_views: Opt64::from_option(Some(9)),
            ..Record::default()
        },
    );

    let reply: Value =
        owner.handle(mgetmeta(&["subscriber_count"], &[id]), NOW);
    let item: Value = mget_item(&reply, 0);
    let Value::Array(Some(values)) = &item else {
        panic!("MGETMETA element is not an array: {item:?}");
    };
    assert_eq!(text_of(&values[0]), Some("7".to_string()));

    let reply: Value = owner.handle(mgetmeta(&["view_count"], &[id]), NOW);
    let item: Value = mget_item(&reply, 0);
    let Value::Array(Some(values)) = &item else {
        panic!("MGETMETA element is not an array: {item:?}");
    };
    assert_eq!(text_of(&values[0]), Some("9".to_string()));
}

#[test]
fn mgetmeta_nil_for_unknown() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(40);
    let reply: Value =
        owner.handle(mgetmeta(&["subscriber_count"], &[id]), NOW);
    assert_eq!(mget_item(&reply, 0), Value::Bulk(None));

    // An unknown field name yields a nil value for a present record.
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let reply: Value = owner.handle(mgetmeta(&["bogus_field"], &[id]), NOW);
    let item: Value = mget_item(&reply, 0);
    let Value::Array(Some(values)) = &item else {
        panic!("MGETMETA element is not an array: {item:?}");
    };
    assert_eq!(values[0], Value::Bulk(None));
}

#[test]
fn setmeta_unknown_channel_writes_nothing() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(41);

    let reply: Value = owner.handle(setmeta(id, &[("handle", "h")]), NOW);
    assert_eq!(reply, Value::Int(0));
    assert_eq!(
        owner.handle(Request::GetState { id }, NOW),
        Value::Bulk(None)
    );
    assert_eq!(
        owner.handle(enqueue_new(id, 0, false), NOW),
        bulk("enqueued")
    );
}

#[test]
fn setmeta_error_writes_nothing() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(42);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let before: Record = record(&owner, id);

    let reply: Value = owner
        .handle(setmeta(id, &[("handle", "h"), ("state", "removed")]), NOW);
    let Value::Error(message) = &reply else {
        panic!("expected an error, got {reply:?}");
    };
    assert!(message.contains("reserved field state"), "{message:?}");

    assert_eq!(record(&owner, id), before);
    let meta: Value = owner.handle(Request::GetMeta { id }, NOW);
    assert_eq!(map_bulk(&meta, "handle"), None);
}

#[test]
fn setmeta_survives_restart() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(43);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        let reply: Value =
            owner.handle(setmeta(id, &[("handle", "carried")]), NOW);
        assert_eq!(reply, Value::Simple("OK".to_string()));
        // No checkpoint: the WAL alone must carry it.
    }
    let mut owner: Owner = owner(d.path());
    let meta: Value = owner.handle(Request::GetMeta { id }, NOW);
    assert_eq!(map_bulk(&meta, "handle"), Some(bulk("carried")));
}

#[test]
fn getmeta_includes_blobs() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(44);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let fields: [(&str, &str); 2] =
        [("channel_title", "A Title"), ("handle", "@handle")];
    assert_eq!(
        owner.handle(setmeta(id, &fields), NOW),
        Value::Simple("OK".to_string())
    );

    let meta: Value = owner.handle(Request::GetMeta { id }, NOW);
    assert_eq!(map_bulk(&meta, "channel_title"), Some(bulk("A Title")));
    assert_eq!(map_bulk(&meta, "handle"), Some(bulk("@handle")));
    assert_eq!(map_bulk(&meta, "state"), Some(bulk("scheduled")));
}

#[test]
fn parse_rejects_bad_arity_12b() {
    let cases: [(&[&str], &str); 7] = [
        (&["CHANNEL.SETMETA", VALID, "handle"], "field/value"),
        (&["CHANNEL.SETMETA", VALID], "field/value"),
        (&["CHANNEL.MGETMETA", "3", "handle", VALID], "fields"),
        (
            &["CHANNEL.GETMETA", "ucIDDTKpFprPwQ36bbhYbSvw"],
            "bad channel ID",
        ),
        (
            &["CHANNEL.MGETMETA", "1", "handle", "bogus"],
            "bad channel ID",
        ),
        (&["CHANNEL.COUNTS", "x"], "expects 0"),
        (&["CHANNEL.DELMETA", VALID], "at least one field"),
    ];
    for (args, expected) in cases {
        let args: Vec<Vec<u8>> = arg_vec(args);
        let err: String =
            Request::parse(&args).expect_err("bad arguments parsed");
        assert!(err.contains(expected), "{err:?} does not name {expected:?}");
    }

    // Every 12b command parses.
    let good: [&[&str]; 7] = [
        &["CHANNEL.GETMETA", VALID],
        &["CHANNEL.SETMETA", VALID, "handle", "h"],
        &["CHANNEL.DELMETA", VALID, "handle"],
        &["CHANNEL.GETSTATE", VALID],
        &["CHANNEL.MGETMETA", "1", "handle", VALID],
        &["CHANNEL.COUNTS"],
        &["CHANNEL.SCHEDSTATS"],
    ];
    for args in good {
        let args: Vec<Vec<u8>> = arg_vec(args);
        assert!(Request::parse(&args).is_ok(), "{args:?}");
    }
}

// ---- Task 13: tier, progress and missing-subscriber commands ----

use crate::ops_tier::UpdateTierArgs;

/// An owner with *tiers* schedule tiers, for the catch-all branches.
fn owner_with_tiers(dir: &Path, tiers: u8) -> Owner {
    Owner::open(
        dir,
        &store_config(tiers),
        OwnerConfig {
            tiers,
            lease_seconds: LEASE,
            caps: Caps::default(),
        },
        NOW,
    )
    .unwrap()
}

/// Default UPDATETIER arguments: change the fields a test cares about.
fn tier_args(id: ChannelId) -> UpdateTierArgs {
    UpdateTierArgs {
        id,
        expected: Some(0),
        new_count: Some(1),
        next_full: Some(1),
        tier: 0,
        interval: 86_400,
        missing_base: 86_400,
        catch_all_tier: 1,
        catch_all_interval: 604_800,
        unpublished_retries: 1,
        topic: false,
        with_progress: true,
    }
}

/// A scheduled record with scrape progress tracked at 0, as
/// `get_scrape_progress` leaves it before a scrape.
fn scheduled(tier: u8, subs: Option<u32>, attempts: u8) -> Record {
    let mut flags: Flags = Flags::default();
    flags.insert(Flags::PROGRESS_TRACKED);
    flags.insert(Flags::HAS_NEXT_DUE);
    Record {
        state: State::Scheduled,
        tier,
        flags,
        sched_seq: 1,
        next_due: NOW,
        successful_scrapes: 0,
        missing_sub_attempts: attempts,
        meta_subs: Opt32::from_option(subs),
        ..Record::default()
    }
}

fn ints(reply: &Value) -> Vec<i64> {
    let Value::Array(Some(items)) = reply else {
        panic!("reply is not an array: {reply:?}");
    };
    items
        .iter()
        .map(|item| match item {
            Value::Int(value) => *value,
            other => panic!("array item is not an integer: {other:?}"),
        })
        .collect()
}

// Python test_count_resets_counter_in_lua_path: a counted scrape moves
// the channel to its tier and reschedules at the tier interval.
#[test]
fn complete_reschedules_in_tier() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(50);
    put(&mut owner, id, scheduled(0, Some(2_000_000), 0));

    assert_eq!(
        owner.handle(Request::UpdateTier(tier_args(id)), NOW),
        Value::Int(1)
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.tier, 0);
    assert_eq!(after.successful_scrapes, 1);
    assert_eq!(after.last_attempt, NOW);
    assert_eq!(after.next_due, NOW + 86_400);
    assert!(after.flags.contains(Flags::HAS_NEXT_DUE));

    let popped: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 1, &[0], NOW + 86_400);
    assert_eq!(
        popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
        vec![(id, 0)]
    );
}

// Python test_terminal_state_is_not_overridden: the Lua compare-and-set
// refuses a channel whose successful_scrapes moved, and the lease the
// worker holds is left alone so the entry is re-delivered on expiry.
#[test]
fn complete_count_mismatch_returns_zero() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(51);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    let before: Record = record(&owner, id);

    let mut args: UpdateTierArgs = tier_args(id);
    args.expected = Some(5);
    assert_eq!(owner.handle(Request::UpdateTier(args), NOW), Value::Int(0));

    assert_eq!(record(&owner, id), before, "the mismatch wrote a record");
    assert!(owner.leases.is_leased(id), "the mismatch ended the lease");
    assert_eq!(owner.schedule.heap_len(0), 0);
}

// Python test_tier_is_preserved_on_a_miss: a stored count keeps the
// record's tier and backs off from the base.
#[test]
fn complete_keeps_stored_tier_on_miss() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(52);
    put(&mut owner, id, scheduled(1, Some(5_000), 0));

    let mut args: UpdateTierArgs = tier_args(id);
    args.tier = -1;
    args.interval = -1;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![1, 86_400, 1, 0]);

    let after: Record = record(&owner, id);
    assert_eq!(after.tier, 1);
    assert_eq!(after.missing_sub_attempts, 1);
    assert_eq!(after.force_mode, ForceMode::Metadata);
    assert_eq!(after.next_due, NOW + 86_400);
    let popped: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 1, &[1], NOW + 86_400);
    assert_eq!(popped.iter().map(|g| g.1).collect::<Vec<_>>(), vec![1]);
}

// Python test_negative_catch_all_interval_drops_channel: a negative cap
// means no respawn; the record and the WAL keep that across a restart.
#[test]
fn complete_no_respawn_cap_negative() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(53);
    {
        let mut owner: Owner = owner_with_tiers(d.path(), 2);
        put(&mut owner, id, scheduled(1, Some(5_000), 0));

        let mut args: UpdateTierArgs = tier_args(id);
        args.tier = -1;
        args.interval = -1;
        args.catch_all_interval = -1;
        let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
        assert_eq!(ints(&reply), vec![1, -1, 1, 0]);

        let after: Record = record(&owner, id);
        assert_eq!(after.tier, 1);
        assert!(!after.flags.contains(Flags::HAS_NEXT_DUE));
        assert_eq!(owner.schedule.heap_len(1), 0);
    }
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let popped: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 10, &[0, 1], NOW + 1_000_000);
    assert!(popped.is_empty(), "the dropped channel came back");
}

// Python test_logged_attempts_are_not_clamped: the exponent is clamped
// at 20, so the delay is the cap and the counter still advances.
#[test]
fn complete_clamps_backoff_exponent() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(54);
    put(&mut owner, id, scheduled(1, Some(5_000), 25));

    let mut args: UpdateTierArgs = tier_args(id);
    args.tier = -1;
    args.interval = -1;
    args.unpublished_retries = 50;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![1, 604_800, 26, 0]);

    let after: Record = record(&owner, id);
    assert_eq!(after.next_due, NOW + 604_800);
    assert_eq!(after.missing_sub_attempts, 26);
}

// Python test_python_path_backoff_doubles_then_caps: the cap clamps the
// delay only when the base is positive; a zero base stays zero, and the
// zero delay is still a respawn at now.
#[test]
fn complete_delay_capped_only_when_base_and_cap_valid() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);

    let zero: ChannelId = ChannelId(55);
    put(&mut owner, zero, scheduled(1, Some(5_000), 0));
    let mut args: UpdateTierArgs = tier_args(zero);
    args.tier = -1;
    args.interval = -1;
    args.missing_base = 0;
    args.catch_all_interval = 1_000;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![1, 0, 1, 0]);
    assert_eq!(record(&owner, zero).next_due, NOW);

    let capped: ChannelId = ChannelId(56);
    put(&mut owner, capped, scheduled(1, Some(5_000), 0));
    let mut args: UpdateTierArgs = tier_args(capped);
    args.tier = -1;
    args.interval = -1;
    args.catch_all_interval = 1_000;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![1, 1_000, 1, 0]);
    assert_eq!(record(&owner, capped).next_due, NOW + 1_000);
}

// Python test_found_count_clears_not_public: a counted scrape clears
// the not-public flag and the miss counter.
#[test]
fn complete_recovered_count_clears_not_public() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(57);
    let mut seed: Record = scheduled(1, None, 2);
    seed.flags.insert(Flags::SUBS_NOT_PUBLIC);
    put(&mut owner, id, seed);

    assert_eq!(
        owner.handle(Request::UpdateTier(tier_args(id)), NOW),
        Value::Int(1)
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.tier, 0);
    assert!(!after.flags.contains(Flags::SUBS_NOT_PUBLIC));
    assert_eq!(after.missing_sub_attempts, 0);
    assert_eq!(after.next_due, NOW + 86_400);
}

// Python test_counted_channel_without_tier_uses_tier_0 and Q3: a stored
// tier outside the schedule is reset to 0. An out-of-range *argument*
// is rejected before anything is written.
#[test]
fn complete_out_of_range_tier_resets_to_zero() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(58);
    put(&mut owner, id, scheduled(7, Some(5_000), 0));

    let mut args: UpdateTierArgs = tier_args(id);
    args.tier = -1;
    args.interval = -1;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![1, 86_400, 1, 0]);
    assert_eq!(record(&owner, id).tier, 0);

    let before: Record = record(&owner, id);
    let mut args: UpdateTierArgs = tier_args(id);
    args.tier = 2;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    let Value::Error(message) = &reply else {
        panic!("expected an error, got {reply:?}");
    };
    assert!(message.contains("tier 2 out of range"), "{message}");
    assert_eq!(record(&owner, id), before, "a rejected tier was written");
}

// Python test_count_resets_counter_in_python_path: UPDATETIER without a
// count runs the retry-missing logic.
#[test]
fn update_tier_without_count_runs_retrymissing() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(59);
    put(&mut owner, id, scheduled(1, None, 0));

    let mut args: UpdateTierArgs = tier_args(id);
    args.tier = -1;
    args.interval = -1;
    args.with_progress = false;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![86_400, 1, 0]);

    let after: Record = record(&owner, id);
    assert_eq!(after.tier, 1);
    assert_eq!(after.missing_sub_attempts, 1);
    assert_eq!(after.force_mode, ForceMode::Metadata);
    assert_eq!(after.next_due, NOW + 86_400);
}

// Python test_updates_meta_state_and_last_attempt and
// test_clears_unavailable_attempts: the plain form sets the tier,
// state and last attempt and clears the failure counters.
#[test]
fn update_tier_clears_counters_and_moves_tier() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(60);
    let mut seed: Record = scheduled(1, Some(2_000_000), 2);
    seed.unavailable_attempts = 2;
    seed.partial_attempts = 2;
    seed.flags.insert(Flags::SUBS_NOT_PUBLIC);
    put(&mut owner, id, seed);

    let mut args: UpdateTierArgs = tier_args(id);
    args.with_progress = false;
    assert_eq!(
        owner.handle(Request::UpdateTier(args), NOW),
        Value::Simple("OK".to_string())
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.state, State::Scheduled);
    assert_eq!(after.tier, 0);
    assert_eq!(after.last_attempt, NOW);
    assert_eq!(after.unavailable_attempts, 0);
    assert_eq!(after.partial_attempts, 0);
    assert_eq!(after.missing_sub_attempts, 0);
    assert!(!after.flags.contains(Flags::SUBS_NOT_PUBLIC));
    assert_eq!(after.next_due, NOW + 86_400);

    let popped: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 1, &[0], NOW + 86_400);
    assert_eq!(popped.iter().map(|g| g.1).collect::<Vec<_>>(), vec![0]);
}

// Python test_low_sub_count_uses_tier_minus_one, "also after restart":
// a negative interval clears HAS_NEXT_DUE and adds no entry.
#[test]
fn update_tier_no_respawn_clears_next_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(61);
    {
        let mut owner: Owner = owner_with_tiers(d.path(), 2);
        put(&mut owner, id, scheduled(0, Some(5_000), 0));
        let mut args: UpdateTierArgs = tier_args(id);
        args.with_progress = false;
        args.interval = -1;
        assert_eq!(
            owner.handle(Request::UpdateTier(args), NOW),
            Value::Simple("OK".to_string())
        );
        let after: Record = record(&owner, id);
        assert!(!after.flags.contains(Flags::HAS_NEXT_DUE));
        assert_eq!(owner.schedule.heap_len(0), 0);
    }
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let popped: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 10, &[0, 1], NOW + 1_000_000);
    assert!(popped.is_empty(), "the no-respawn channel came back");
}

// Python test_xx_skips_when_not_present: a popped channel is absent
// from the scheduled set, so BACKOFF is a no-op and keeps the lease.
#[test]
fn backoff_noop_when_popped() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(62);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    let before: Record = record(&owner, id);

    let reply: Value = owner.handle(Request::Backoff { id, seconds: 300 }, NOW);
    assert_eq!(reply, Value::Int(0));
    assert_eq!(record(&owner, id), before);
    assert!(owner.leases.is_leased(id));
}

// Python test_pushes_score_into_future: BACKOFF moves a queued channel's
// due time forward and bumps the sequence.
#[test]
fn backoff_moves_queued_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(63);
    owner.handle(enqueue(id, 0, true, SourceSpec::Fixed(Source::Cli)), NOW);
    let before: Record = record(&owner, id);

    let reply: Value = owner.handle(Request::Backoff { id, seconds: 300 }, NOW);
    assert_eq!(reply, Value::Int(1));
    let after: Record = record(&owner, id);
    assert_eq!(after.next_due, NOW + 300);
    assert_ne!(after.sched_seq, before.sched_seq);
    assert!(pop(&mut owner, 1, &[0], NOW).is_empty());
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW + 300);
    assert_eq!(popped.iter().map(|g| g.0).collect::<Vec<_>>(), vec![id]);
}

// Python test_preserves_tier_and_schedules_metadata_retry: RETRYMISSING
// keeps a counted channel's tier and returns the delay, the new attempt
// count and the not-public flag.
#[test]
fn missing_subscriber_reply_array() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(64);
    put(&mut owner, id, scheduled(1, Some(50_000), 0));

    let reply: Value = owner.handle(
        Request::RetryMissing {
            id,
            now: 100,
            missing_base: 600,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 1,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![600, 1, 0]);
    let after: Record = record(&owner, id);
    assert_eq!(after.tier, 1);
    assert_eq!(after.last_attempt, 100);
    assert_eq!(after.next_due, 700);
    assert_eq!(after.force_mode, ForceMode::Metadata);
    assert_eq!(after.force_source, ForceSource::MissingSubscriberCount);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[1], 700);
    assert_eq!(popped.iter().map(|g| g.1).collect::<Vec<_>>(), vec![1]);
}

// Python test_never_counted_channel_uses_catch_all_tier: no stored count
// moves the channel to the catch-all tier, not tier 0.
#[test]
fn never_counted_moves_to_catch_all() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(65);
    put(&mut owner, id, scheduled(0, None, 0));

    let reply: Value = owner.handle(
        Request::RetryMissing {
            id,
            now: 100,
            missing_base: 86_400,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 1,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![86_400, 1, 0]);
    let after: Record = record(&owner, id);
    assert_eq!(after.tier, 1);
    assert_eq!(after.next_due, 100 + 86_400);
}

// Python test_lua_path_retries_once_then_not_public: once the retries
// are used up the count is marked not public, the force fields are
// cleared and the channel is scheduled at the catch-all interval.
#[test]
fn unpublished_after_retries_sets_not_public() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(66);
    put(&mut owner, id, scheduled(1, None, 1));

    let mut args: UpdateTierArgs = tier_args(id);
    args.tier = -1;
    args.interval = -1;
    let reply: Value = owner.handle(Request::UpdateTier(args), NOW);
    assert_eq!(ints(&reply), vec![1, 604_800, -1, 1]);
    let after: Record = record(&owner, id);
    assert!(after.flags.contains(Flags::SUBS_NOT_PUBLIC));
    assert_eq!(after.missing_sub_attempts, 0);
    assert_eq!(after.force_mode, ForceMode::Default);
    assert_eq!(after.force_source, ForceSource::Unknown);
    assert_eq!(after.next_due, NOW + 604_800);

    // The retry path agrees: a channel already marked not public gets
    // the catch-all interval and no new attempt.
    let other: ChannelId = ChannelId(67);
    let mut seed: Record = scheduled(1, None, 0);
    seed.flags.insert(Flags::SUBS_NOT_PUBLIC);
    put(&mut owner, other, seed);
    let reply: Value = owner.handle(
        Request::RetryMissing {
            id: other,
            now: 100,
            missing_base: 86_400,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 1,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![604_800, -1, 1]);
    assert_eq!(record(&owner, other).missing_sub_attempts, 0);
}

// Python test_does_not_override_terminal_state: a terminal channel is
// left alone by both forms.
#[test]
fn update_tier_noop_when_terminal() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let id: ChannelId = ChannelId(68);
    let terminal: Record = Record {
        state: State::Terminated,
        tier: 0,
        sched_seq: 4,
        ..Record::default()
    };
    put(&mut owner, id, terminal);

    assert_eq!(
        owner.handle(Request::UpdateTier(tier_args(id)), NOW),
        Value::Int(0)
    );
    let mut args: UpdateTierArgs = tier_args(id);
    args.with_progress = false;
    assert_eq!(
        owner.handle(Request::UpdateTier(args), NOW),
        Value::Simple("OK".to_string())
    );
    let after: Record = record(&owner, id);
    assert_eq!(after.state, State::Terminated);
    assert_eq!(after.sched_seq, 4);
    assert_eq!(owner.schedule.heap_len(0), 0);
}

// Python test_first_scrape_assigns_tier / TestAwaitingFirstFullScrape:
// PROGRESS is HSETNX for both fields: a new channel starts at 0/1, an
// existing one at 1/11, and a second call changes nothing.
#[test]
fn progress_four_cases() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let new: ChannelId = ChannelId(69);
    let existing: ChannelId = ChannelId(70);
    owner.handle(enqueue_scheduled(new, 0), NOW);
    owner.handle(enqueue_scheduled(existing, 0), NOW);

    let reply: Value = owner.handle(
        Request::Progress {
            id: new,
            existing: false,
        },
        NOW,
    );
    assert_eq!(ints(&reply), vec![0, 1]);
    let reply: Value = owner.handle(
        Request::Progress {
            id: new,
            existing: false,
        },
        NOW,
    );
    assert_eq!(ints(&reply), vec![0, 1], "a second call changed progress");

    let reply: Value = owner.handle(
        Request::Progress {
            id: existing,
            existing: true,
        },
        NOW,
    );
    assert_eq!(ints(&reply), vec![1, 11]);
    let reply: Value = owner.handle(
        Request::Progress {
            id: existing,
            existing: true,
        },
        NOW,
    );
    assert_eq!(ints(&reply), vec![1, 11]);

    let rec: Record = record(&owner, new);
    assert_eq!(rec.field("successful_scrapes").as_deref(), Some("0"));
    assert_eq!(rec.field("next_full_scrape").as_deref(), Some("1"));
    let rec: Record = record(&owner, existing);
    assert_eq!(rec.field("successful_scrapes").as_deref(), Some("1"));
    assert_eq!(rec.field("next_full_scrape").as_deref(), Some("11"));
}

// One case per branch of retry_missing_subscriber_count: tier kept or
// catch-all, a negative cap, an already not-public channel and a
// terminal channel.
#[test]
fn retrymissing_matches_python_branches() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);

    // Counted channel with a stored tier: keep the tier.
    let kept: ChannelId = ChannelId(71);
    put(&mut owner, kept, scheduled(1, Some(50_000), 0));
    let reply: Value = owner.handle(
        Request::RetryMissing {
            id: kept,
            now: 100,
            missing_base: 600,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 1,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![600, 1, 0]);
    assert_eq!(record(&owner, kept).tier, 1);

    // Counted channel whose stored tier is out of range: tier 0.
    let clamped: ChannelId = ChannelId(72);
    put(&mut owner, clamped, scheduled(9, Some(50_000), 0));
    let reply: Value = owner.handle(
        Request::RetryMissing {
            id: clamped,
            now: 100,
            missing_base: 600,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 1,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![600, 1, 0]);
    assert_eq!(record(&owner, clamped).tier, 0);

    // Never counted: catch-all tier.
    let uncounted: ChannelId = ChannelId(73);
    put(&mut owner, uncounted, scheduled(0, None, 0));
    let reply: Value = owner.handle(
        Request::RetryMissing {
            id: uncounted,
            now: 100,
            missing_base: 86_400,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 5,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![86_400, 1, 0]);
    assert_eq!(record(&owner, uncounted).tier, 1);

    // Negative cap: no respawn, but the attempt is still counted.
    let dropped: ChannelId = ChannelId(74);
    put(&mut owner, dropped, scheduled(1, Some(50_000), 0));
    let reply: Value = owner.handle(
        Request::RetryMissing {
            id: dropped,
            now: 100,
            missing_base: 86_400,
            catch_all_tier: 1,
            catch_all_interval: -1,
            unpublished_retries: 5,
        },
        100,
    );
    assert_eq!(ints(&reply), vec![-1, 1, 0]);
    let after: Record = record(&owner, dropped);
    assert!(!after.flags.contains(Flags::HAS_NEXT_DUE));
    assert_eq!(after.missing_sub_attempts, 1);

    // Terminal: the Python method returns without changing anything.
    let gone: ChannelId = ChannelId(75);
    put(
        &mut owner,
        gone,
        Record {
            state: State::Terminated,
            ..Record::default()
        },
    );
    let reply: Value = owner.handle(
        Request::RetryMissing {
            id: gone,
            now: 100,
            missing_base: 86_400,
            catch_all_tier: 1,
            catch_all_interval: 604_800,
            unpublished_retries: 1,
        },
        100,
    );
    assert_eq!(reply, Value::Bulk(None));
    assert_eq!(record(&owner, gone).state, State::Terminated);
    assert!(!owner.schedule.in_heap(1, gone));
}

/// UPDATETIER adds its `Sched` entry in the same WAL group as the
/// record, so a reschedule survives a power loss before a checkpoint
/// (same pattern as `scheduled_channel_survives_power_loss_before_checkpoint`).
#[test]
fn updatetier_reschedule_survives_power_loss() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let synced: tempfile::TempDir = tempfile::tempdir().unwrap();
    let sched: std::path::PathBuf = d.path().join("sched");
    let id: ChannelId = ChannelId(904);
    {
        let mut owner: Owner = owner_with_tiers(d.path(), 2);
        owner.handle(enqueue_scheduled(id, 0), NOW);
        // The enqueue's record, with progress tracking added so the
        // expected count matches.
        put(&mut owner, id, scheduled(0, Some(2_000_000), 0));
        owner.checkpoint().unwrap();
        copy_dir(&sched, synced.path());

        let mut args: UpdateTierArgs = tier_args(id);
        args.tier = 1;
        args.interval = 1_000;
        assert_eq!(owner.handle(Request::UpdateTier(args), NOW), Value::Int(1));
        // Dropped without a checkpoint: the schedule files lose the
        // new entry.
    }
    std::fs::remove_dir_all(&sched).unwrap();
    copy_dir(synced.path(), &sched);
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let popped: Vec<(ChannelId, u8, u64)> =
        pop(&mut owner, 10, &[0, 1], NOW + 1_000);
    assert_eq!(
        popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
        vec![(id, 1)],
        "the rescheduled channel was lost"
    );
}

#[test]
fn parse_rejects_bad_arity_and_numbers_13() {
    let args: Vec<Vec<u8>> = arg_vec(&[
        "CHANNEL.UPDATETIER",
        VALID,
        "0",
        "1",
        "1",
        "0",
        "86400",
        "86400",
        "1",
        "604800",
        "1",
        "0",
        "0",
        "1",
    ]);
    assert!(Request::parse(&args).is_ok(), "UPDATETIER did not parse");

    let cases: [(&[&str], &str); 8] = [
        (&["CHANNEL.UPDATETIER", VALID], "expects 13"),
        (
            &[
                "CHANNEL.UPDATETIER",
                "ucIDDTKpFprPwQ36bbhYbSvw",
                "0",
                "1",
                "1",
                "0",
                "86400",
                "86400",
                "1",
                "604800",
                "1",
                "0",
                "0",
                "1",
            ],
            "bad channel ID",
        ),
        (
            &[
                "CHANNEL.UPDATETIER",
                VALID,
                "-",
                "-",
                "-",
                "x",
                "86400",
                "86400",
                "1",
                "604800",
                "1",
                "0",
                "0",
                "1",
            ],
            "tier",
        ),
        (
            &[
                "CHANNEL.UPDATETIER",
                VALID,
                "-",
                "-",
                "-",
                "0",
                "86400",
                "86400",
                "1",
                "604800",
                "1",
                "2",
                "0",
                "1",
            ],
            "full",
        ),
        (&["CHANNEL.PROGRESS", VALID, "2"], "existing"),
        (
            &["CHANNEL.RETRYMISSING", VALID, "x", "1", "0", "2", "1"],
            "now",
        ),
        (&["CHANNEL.BACKOFF", VALID, "x"], "seconds"),
        (&["CHANNEL.BACKOFF", VALID], "expects 2"),
    ];
    for (bad, expected) in cases {
        let args: Vec<Vec<u8>> = arg_vec(bad);
        let err: String =
            Request::parse(&args).expect_err("bad arguments parsed");
        assert!(err.contains(expected), "{err:?} does not name {expected:?}");
    }

    let good: [&[&str]; 3] = [
        &["CHANNEL.PROGRESS", VALID, "1"],
        &[
            "CHANNEL.RETRYMISSING",
            VALID,
            "100",
            "600",
            "1",
            "604800",
            "2",
        ],
        &["CHANNEL.BACKOFF", VALID, "300"],
    ];
    for args in good {
        let args: Vec<Vec<u8>> = arg_vec(args);
        assert!(Request::parse(&args).is_ok(), "{args:?}");
    }
}

#[tokio::test]
async fn app_dispatches_and_rejects_unknown() {
    use backlog_core::conn::{AppHandler, ConnState};

    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(45);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let (app, handle) = crate::app::spawn_owner(owner);
    let mut conn: ConnState = ConnState::default();

    let args: Vec<Vec<u8>> = arg_vec(&["CHANNEL.GETSTATE", &id.to_string()]);
    let reply: Value = app.call(&args, &mut conn).await;
    assert_eq!(reply, bulk("scheduled"));

    let info: String = app.info_sections();
    assert!(info.starts_with("# Channels\r\n"), "{info:?}");
    assert!(info.contains("records:1\r\n"), "{info:?}");

    let args: Vec<Vec<u8>> = arg_vec(&["PING"]);
    let reply: Value = app.call(&args, &mut conn).await;
    let Value::Error(message) = &reply else {
        panic!("expected an error, got {reply:?}");
    };
    assert!(message.contains("unknown command 'PING'"), "{message:?}");

    drop(app);
    handle.await.unwrap();
}

/// PROGRESS on a channel with no record replies the initial values and
/// writes nothing: no stateless record is created, so ENQUEUE new
/// still sees the channel as unseen.
#[test]
fn progress_unknown_channel_writes_nothing() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(903);
    let reply: Value =
        owner.handle(Request::Progress { id, existing: true }, NOW);
    assert_eq!(ints(&reply), vec![1, 11]);
    assert!(owner.store.get(id).is_none(), "a record was written");
    assert_eq!(
        owner.handle(enqueue_new(id, 0, false), NOW),
        bulk("enqueued")
    );
}

// --- Task 14: terminal, partial and force commands -------------------

fn mark_request(id: ChannelId, state: State) -> Request {
    Request::Mark {
        id,
        state,
        note: None,
        last_error: None,
        extras: Vec::new(),
    }
}

fn mark_with_extras(
    id: ChannelId,
    state: State,
    extras: &[(&str, &str)],
) -> Request {
    Request::Mark {
        id,
        state,
        note: Some("operator note".to_string()),
        last_error: Some("HTTP 404".to_string()),
        extras: extras
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect(),
    }
}

fn error_text(reply: &Value) -> String {
    let Value::Error(message) = reply else {
        panic!("expected an error, got {reply:?}");
    };
    message.clone()
}

// Python test_moves_scheduled_to_not_found: a terminal mark removes the
// channel from every scheduled tier, so a later pop never returns it.
#[test]
fn mark_then_pop_never_returns() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_000);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    assert_eq!(pop(&mut owner, 1, &[0], NOW).len(), 1);

    assert_eq!(
        owner.handle(mark_request(id, State::NotFound), NOW + 5),
        ok_reply()
    );
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::NotFound);
    assert!(!rec.flags.contains(Flags::HAS_NEXT_DUE));
    assert!(!owner.leases.is_leased(id), "MARK kept the lease");
    assert_eq!(owner.handle(Request::ReapSoft, NOW + 6), Value::Int(0));
    assert!(
        pop(&mut owner, 10, &[0, 1], NOW + 10).is_empty(),
        "MARK left a live schedule entry"
    );
}

// Python test_update_parked_record_merges (checked_at, subscriber_count)
// and the mark extras the plan maps onto parked counts and blobs.
#[test]
fn mark_extra_keys_mapped() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_001);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let request: Request = mark_with_extras(
        id,
        State::LowSubs,
        &[
            ("retries_done", "4"),
            ("next_retry_at", "1234"),
            ("checked_at", "99"),
            ("subscriber_count", "50"),
            ("video_count", "7"),
            ("view_count", "900"),
            ("channel_title", "A title"),
        ],
    );
    assert_eq!(owner.handle(request, NOW), ok_reply());

    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::LowSubs);
    assert_eq!(rec.retries_done, 4);
    assert_eq!(rec.next_retry, 1234);
    assert_eq!(rec.checked_at, 99);
    assert_eq!(rec.parked_subs.get(), Some(50));
    assert_eq!(rec.parked_videos.get(), Some(7));
    assert_eq!(rec.parked_views.get(), Some(900));
    assert_eq!(
        blob(&owner, id, BlobField::ChannelTitle),
        Some("A title".to_string())
    );
    assert_eq!(
        blob(&owner, id, BlobField::Note),
        Some("operator note".to_string())
    );
}

// Python test_marking_terminal_clears_moved: a new terminal mark
// replaces the previous end-state record, so its extras go too.
#[test]
fn mark_new_terminal_clears_previous_extras() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_017);
    owner.handle(
        mark_with_extras(
            id,
            State::Moved,
            &[("moved_to", VALID), ("channel_title", "old")],
        ),
        NOW,
    );
    assert_eq!(
        blob(&owner, id, BlobField::MovedTo),
        Some(VALID.to_string())
    );
    assert_eq!(
        owner.handle(mark_request(id, State::Removed), NOW + 1),
        ok_reply()
    );
    assert_eq!(blob(&owner, id, BlobField::MovedTo), None);
    assert_eq!(blob(&owner, id, BlobField::ChannelTitle), None);
    assert_eq!(record(&owner, id).state, State::Removed);
}

// The plan's MARK mapping is closed: any other key is an error and
// nothing is written.
#[test]
fn mark_unknown_extra_rejected() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_002);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let before: Record = record(&owner, id);
    let reply: Value = owner.handle(
        mark_with_extras(id, State::NotFound, &[("bogus", "1")]),
        NOW,
    );
    let message: String = error_text(&reply);
    assert!(message.contains("unknown extra bogus"), "{message:?}");
    assert_eq!(record(&owner, id), before, "the bad key wrote a record");
}

// Python test_unmark_returns_to_scheduled and
// test_unmark_with_score_overrides_due_now: score 0 (or absent) is due
// now, and the channel pops again.
#[test]
fn unmark_score_zero_pops_now() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_003);
    owner.handle(enqueue_scheduled(id, 1), NOW);
    owner.handle(mark_request(id, State::NotFound), NOW);
    assert_eq!(
        owner.handle(
            Request::Unmark {
                id,
                score: Some(0),
                tier: None,
            },
            NOW
        ),
        ok_reply()
    );
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[1], NOW);
    assert_eq!(
        popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
        vec![(id, 1)],
        "UNMARK did not queue the channel in its stored tier"
    );
}

// Python test_unmark_clears_unavailable_counter and
// test_moved_is_terminal_and_unmark_clears_it: the terminal-only fields
// and the end-state blobs are gone.
#[test]
fn unmark_clears_terminal_fields() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_004);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    owner.handle(
        mark_with_extras(
            id,
            State::Removed,
            &[
                ("retries_done", "3"),
                ("next_retry_at", "555"),
                ("subscriber_count", "5"),
                ("moved_to", VALID),
                ("channel_title", "old"),
            ],
        ),
        NOW,
    );
    assert_eq!(
        owner.handle(
            Request::Unmark {
                id,
                score: None,
                tier: None,
            },
            NOW
        ),
        ok_reply()
    );
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::Scheduled);
    assert_eq!(rec.retries_done, 0);
    assert_eq!(rec.next_retry, 0);
    assert_eq!(rec.unavailable_attempts, 0);
    assert_eq!(rec.parked_subs.get(), None);
    assert_eq!(blob(&owner, id, BlobField::Note), None);
    assert_eq!(blob(&owner, id, BlobField::LastError), None);
    assert_eq!(blob(&owner, id, BlobField::MovedTo), None);
    assert_eq!(blob(&owner, id, BlobField::ChannelTitle), None);
}

// Python test_scheduled_writes_force_metadata: FORCE restores the
// channel at due now, sets the force fields and clears the counters.
#[test]
fn force_pops_now_after_cursor_passed() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_005);
    owner.handle(enqueue_scheduled(id, 1), NOW);
    {
        let mut rec: Record = record(&owner, id);
        rec.next_due = NOW + 10_000;
        rec.sched_seq = rec.sched_seq.wrapping_add(1);
        rec.unavailable_attempts = 2;
        rec.not_found_attempts = 1;
        put(&mut owner, id, rec);
    }
    assert_eq!(
        owner.handle(
            Request::Force {
                id,
                mode: ForceMode::Full,
                source: ForceSource::Cli,
            },
            NOW
        ),
        ok_reply()
    );
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::Scheduled);
    assert_eq!(rec.next_due, NOW);
    assert_eq!(rec.unavailable_attempts, 0);
    assert_eq!(rec.not_found_attempts, 0);
    assert_eq!(rec.force_mode, ForceMode::Full);
    assert_eq!(rec.force_source, ForceSource::Cli);
    assert_eq!(rec.force_requested, NOW);

    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[1], NOW);
    assert_eq!(
        popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
        vec![(id, 1)]
    );
}

// Python tests/unit/test_channel_scrape_queue_partial.py
// test_terminal_state_set_during_scrape_is_kept (None), -1;
// test_reschedules_in_stored_tier (True), 1; and
// test_gives_up_after_max_retries (False), 0.
#[test]
fn markpartial_returns_minus1_0_1() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_006);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    put(&mut owner, id, scheduled(0, Some(1_000_000), 0));
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);

    let request = |expected: Option<u16>, max: u8| Request::MarkPartial {
        id,
        last_error: Some("boom".to_string()),
        retry_seconds: 100,
        max_retries: max,
        expected,
    };
    // A stale progress snapshot is superseded: no write, lease kept.
    assert_eq!(owner.handle(request(Some(5), 3), NOW), Value::Int(-1));
    assert!(owner.leases.is_leased(id), "the -1 branch ended the lease");
    assert_eq!(record(&owner, id).partial_attempts, 0);

    assert_eq!(owner.handle(request(Some(0), 1), NOW), Value::Int(1));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.partial_attempts, 1);
    assert_eq!(rec.next_due, NOW + 100);
    assert_eq!(
        blob(&owner, id, BlobField::LastPartialError),
        Some("boom".to_string())
    );
    assert!(!owner.leases.is_leased(id));

    // Pop again so the second partial attempt owns a lease.
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW + 100);
    assert_eq!(popped.len(), 1);
    let before: Record = record(&owner, id);
    assert_eq!(owner.handle(request(None, 1), NOW + 100), Value::Int(0));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.partial_attempts, 2);
    // Only the attempt is counted (the Lua's 0 branch): the caller
    // finishes with UPDATETIER.
    assert!(rec.flags.contains(Flags::HAS_NEXT_DUE));
    assert_eq!(rec.sched_seq, before.sched_seq);
    assert_eq!(rec.next_due, before.next_due);
    assert!(owner.leases.is_leased(id), "the 0 branch ended the lease");
}

// Python test_gives_up_after_max_retries: retries used up reply 0 and
// only count the attempt; the caller then counts the scrape as a
// success through UPDATETIER (tools/yt_channel_scrape.py), which
// reschedules and ends the lease. A worker that dies in between is
// requeued by lease expiry, also after a restart.
#[test]
fn markpartial_exhausted_keeps_lease_until_updatetier() {
    let exhausted = |id: ChannelId| Request::MarkPartial {
        id,
        last_error: None,
        retry_seconds: 100,
        max_retries: 0,
        expected: None,
    };

    // The caller's follow-up UPDATETIER finishes the scrape.
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(1_007);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        assert_eq!(pop(&mut owner, 1, &[0], NOW).len(), 1);
        assert_eq!(owner.handle(exhausted(id), NOW), Value::Int(0));
        let mut args: UpdateTierArgs = tier_args(id);
        args.expected = None;
        args.interval = 1_000;
        owner.handle(Request::UpdateTier(args), NOW);
        assert!(!owner.leases.is_leased(id));
        assert_eq!(record(&owner, id).partial_attempts, 0);
        owner.checkpoint().unwrap();
    }
    let mut reopened: Owner = owner(d.path());
    assert!(pop(&mut reopened, 10, &[0, 1], NOW + 999).is_empty());
    let again: Vec<(ChannelId, u8, u64)> =
        pop(&mut reopened, 10, &[0, 1], NOW + 1_000);
    assert_eq!(again.iter().map(|g| g.0).collect::<Vec<_>>(), vec![id]);

    // The worker dies after the 0 reply: expiry requeues the channel.
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(1_017);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        assert_eq!(pop(&mut owner, 1, &[0], NOW).len(), 1);
        assert_eq!(owner.handle(exhausted(id), NOW), Value::Int(0));
        owner.checkpoint().unwrap();
    }
    let mut reopened: Owner = owner(d.path());
    assert!(
        pop(&mut reopened, 10, &[0, 1], NOW + 1).is_empty(),
        "re-delivered while the lease is held"
    );
    reopened.expire_leases(NOW + LEASE).unwrap();
    let again: Vec<(ChannelId, u8, u64)> =
        pop(&mut reopened, 10, &[0, 1], NOW + LEASE);
    assert_eq!(
        again.iter().map(|g| g.0).collect::<Vec<_>>(),
        vec![id],
        "the exhausted channel was orphaned"
    );
}

// Python test_third_failure_escalates_to_hard and
// test_first_failure_sets_counter_one.
#[test]
fn marksoft_reaches_hard_threshold() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_008);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let soft = |owner: &mut Owner, now: u32| {
        owner.handle(
            Request::MarkSoft {
                id,
                last_error: Some("timeout".to_string()),
                hard_threshold: 3,
                retry_seconds: 86_400,
            },
            now,
        )
    };
    assert_eq!(soft(&mut owner, NOW), ok_reply());
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::SoftUnavailable);
    assert_eq!(rec.unavailable_attempts, 1);
    assert_eq!(rec.next_retry, NOW + 86_400);

    assert_eq!(soft(&mut owner, NOW + 1), ok_reply());
    assert_eq!(soft(&mut owner, NOW + 2), ok_reply());
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::HardUnavailable);
    assert_eq!(rec.unavailable_attempts, 3);
    assert_eq!(rec.retries_done, 2);
    assert_eq!(rec.next_retry, 0);
    assert!(!rec.flags.contains(Flags::HAS_NEXT_DUE));
    assert!(!owner.leases.is_leased(id));
}

// Python test_undue_entries_stay_parked.
#[test]
fn reapsoft_only_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let due: ChannelId = ChannelId(1_009);
    let later: ChannelId = ChannelId(1_010);
    for id in [due, later] {
        owner.handle(enqueue_scheduled(id, 0), NOW);
    }
    owner.handle(
        Request::MarkSoft {
            id: due,
            last_error: None,
            hard_threshold: 10,
            retry_seconds: 0,
        },
        NOW,
    );
    owner.handle(
        Request::MarkSoft {
            id: later,
            last_error: None,
            hard_threshold: 10,
            retry_seconds: 100,
        },
        NOW,
    );
    assert_eq!(owner.handle(Request::ReapSoft, NOW), Value::Int(1));
    assert_eq!(record(&owner, due).state, State::Scheduled);
    assert_eq!(record(&owner, later).state, State::SoftUnavailable);
}

// Python test_due_entries_move_back_to_scheduled: a reaped channel is
// queued again and pops at due now.
#[test]
fn reaped_channel_is_popped() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_011);
    owner.handle(enqueue_scheduled(id, 1), NOW);
    owner.handle(
        Request::MarkSoft {
            id,
            last_error: None,
            hard_threshold: 10,
            retry_seconds: 0,
        },
        NOW,
    );
    assert_eq!(owner.handle(Request::ReapSoft, NOW), Value::Int(1));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::Scheduled);
    assert_eq!(rec.next_due, NOW);
    assert_eq!(rec.next_retry, 0);
    assert!(rec.flags.contains(Flags::HAS_NEXT_DUE));
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0, 1], NOW);
    assert_eq!(
        popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
        vec![(id, 1)],
        "REAPSOFT used the wrong tier"
    );
}

// Python test_not_found_requires_confirmations: below the threshold the
// channel is rescheduled for a retry and not marked.
#[test]
fn notfoundconfirmed_below_threshold_requeues() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_012);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW);
    assert_eq!(popped.len(), 1);
    let reply: Value = owner.handle(
        Request::NotFoundConfirmed {
            id,
            last_error: Some("HTTP 404".to_string()),
            threshold: 3,
            retry_seconds: 100,
        },
        NOW,
    );
    assert_eq!(reply, Value::Int(0));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::Scheduled);
    assert_eq!(rec.not_found_attempts, 1);
    assert_eq!(rec.last_not_found, NOW);
    assert_eq!(rec.next_retry, NOW + 100);
    assert_eq!(rec.next_due, NOW + 100);
    assert!(!owner.leases.is_leased(id));
    let popped: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 1, &[0], NOW + 100);
    assert_eq!(popped.len(), 1);
}

// Python test_third_not_found_marks_terminal.
#[test]
fn notfoundconfirmed_at_threshold_marks() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_013);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let call = |owner: &mut Owner, now: u32| {
        owner.handle(
            Request::NotFoundConfirmed {
                id,
                last_error: Some("HTTP 404".to_string()),
                threshold: 3,
                retry_seconds: 100,
            },
            now,
        )
    };
    assert_eq!(call(&mut owner, NOW), Value::Int(0));
    assert_eq!(call(&mut owner, NOW + 100), Value::Int(0));
    assert_eq!(call(&mut owner, NOW + 200), Value::Int(1));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::NotFound);
    assert_eq!(rec.not_found_attempts, 3);
    assert_eq!(rec.retries_done, 2);
    assert!(!rec.flags.contains(Flags::HAS_NEXT_DUE));
    assert_eq!(
        blob(&owner, id, BlobField::LastError),
        Some("HTTP 404".to_string())
    );
}

// Python test_update_parked_record_absent_member: not parked in that
// state, so nothing is written.
#[test]
fn updateparked_false_when_not_parked() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_014);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    let before: Record = record(&owner, id);
    let reply: Value = owner.handle(
        Request::UpdateParked {
            id,
            state: State::LowSubs,
            extras: vec![("checked_at".to_string(), "5".to_string())],
        },
        NOW,
    );
    assert_eq!(reply, Value::Int(0));
    assert_eq!(record(&owner, id), before);
    assert!(owner.store.get(ChannelId(1_099)).is_none());
}

// Python test_update_parked_record_merges via the command wrapper.
#[test]
fn updateparked_merges_fields() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_015);
    owner.handle(
        mark_with_extras(id, State::LowSubs, &[("subscriber_count", "50")]),
        NOW,
    );
    let reply: Value = owner.handle(
        Request::UpdateParked {
            id,
            state: State::LowSubs,
            extras: vec![
                ("checked_at".to_string(), "123".to_string()),
                ("subscriber_count".to_string(), "60".to_string()),
            ],
        },
        NOW,
    );
    assert_eq!(reply, Value::Int(1));
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::LowSubs);
    assert_eq!(rec.checked_at, 123);
    assert_eq!(rec.parked_subs.get(), Some(60));
}

// MARK and UPDATEPARKED reject a non-terminal state argument before
// reading or writing anything.
#[test]
fn mark_unknown_state_rejected() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_016);
    let reply: Value = owner.handle(mark_request(id, State::Scheduled), NOW);
    let message: String = error_text(&reply);
    assert!(message.contains("not terminal"), "{message:?}");
    assert!(owner.store.get(id).is_none(), "a record was written");

    let reply: Value = owner.handle(
        Request::UpdateParked {
            id,
            state: State::Scheduled,
            extras: Vec::new(),
        },
        NOW,
    );
    assert!(error_text(&reply).contains("not terminal"));
}

/// The REAPSOFT scan commits in bounded groups. 2,500 due channels are
/// 2,500 `Put`s and 2,500 `Sched` entries; the apply step reaps them in
/// three commits of 1,000/1,000/500 channels.
#[test]
fn reapsoft_commits_in_bounded_groups() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let mut entries: Vec<Entry> = Vec::with_capacity(2_500);
    for index in 0..2_500u32 {
        let rec: Record = Record {
            state: State::SoftUnavailable,
            tier: u8::try_from(index % 2).unwrap(),
            next_retry: 1,
            sched_seq: 1,
            ..Record::default()
        };
        entries.push(Entry::Put {
            id: ChannelId(10_000 + u128::from(index)),
            rec,
        });
    }
    owner.store.commit(entries).expect("seed soft channels");
    // Park them through the command path so the due index learns about
    // them, exactly as a real MARKSOFT would.
    for index in 0..2_500u32 {
        let id: ChannelId = ChannelId(10_000 + u128::from(index));
        owner.handle(
            Request::MarkSoft {
                id,
                last_error: None,
                hard_threshold: 10,
                retry_seconds: 0,
            },
            NOW,
        );
    }

    let before: u64 = owner.store.next_lsn();
    assert_eq!(owner.handle(Request::ReapSoft, NOW), Value::Int(2_500));
    let commits: u64 = owner.store.next_lsn() - before;
    assert_eq!(commits, 3, "REAPSOFT did not commit in bounded groups");

    let counts: &crate::counts::Counts = owner.store.counts();
    assert_eq!(
        counts.by_state[State::SoftUnavailable as usize],
        0,
        "a soft channel was left parked"
    );
    assert_eq!(
        counts.by_state[State::Scheduled as usize],
        2_500,
        "not every due channel was reaped"
    );
    let due: u64 = counts.due_by_tier.iter().sum();
    assert_eq!(due, 2_500);
}

/// UNMARK, FORCE, MARKPARTIAL 1, REAPSOFT and NOTFOUNDCONFIRMED 0 all
/// add their `Sched` entry in the same WAL group as the record, so the
/// channel survives a power loss before a checkpoint (same pattern as
/// `scheduled_channel_survives_power_loss_before_checkpoint`).
#[test]
fn terminal_reschedule_survives_power_loss() {
    type Step = fn(&mut Owner, ChannelId);
    fn mark_terminal(owner: &mut Owner, id: ChannelId) {
        assert_eq!(
            owner.handle(mark_request(id, State::NotFound), NOW),
            ok_reply()
        );
    }
    let cases: [(&str, Step, Step); 5] = [
        (
            "unmark",
            |owner, id| {
                owner.handle(enqueue_scheduled(id, 1), NOW);
                mark_terminal(owner, id);
            },
            |owner, id| {
                assert_eq!(
                    owner.handle(
                        Request::Unmark {
                            id,
                            score: None,
                            tier: None,
                        },
                        NOW
                    ),
                    ok_reply()
                );
            },
        ),
        (
            "force",
            |owner, id| {
                owner.handle(enqueue_scheduled(id, 1), NOW);
                mark_terminal(owner, id);
            },
            |owner, id| {
                assert_eq!(
                    owner.handle(
                        Request::Force {
                            id,
                            mode: ForceMode::Full,
                            source: ForceSource::Cli,
                        },
                        NOW
                    ),
                    ok_reply()
                );
            },
        ),
        (
            "markpartial 1",
            |owner, id| {
                owner.handle(enqueue_scheduled(id, 1), NOW);
            },
            |owner, id| {
                let popped: Vec<(ChannelId, u8, u64)> =
                    pop(owner, 1, &[1], NOW);
                assert_eq!(popped.len(), 1);
                assert_eq!(
                    owner.handle(
                        Request::MarkPartial {
                            id,
                            last_error: None,
                            retry_seconds: 1_000,
                            max_retries: 1,
                            expected: None,
                        },
                        NOW
                    ),
                    Value::Int(1)
                );
            },
        ),
        (
            "reapsoft",
            |owner, id| {
                owner.handle(enqueue_scheduled(id, 1), NOW);
            },
            |owner, id| {
                assert_eq!(
                    owner.handle(
                        Request::MarkSoft {
                            id,
                            last_error: None,
                            hard_threshold: 10,
                            retry_seconds: 0,
                        },
                        NOW
                    ),
                    ok_reply()
                );
                assert_eq!(owner.handle(Request::ReapSoft, NOW), Value::Int(1));
            },
        ),
        (
            "notfoundconfirmed 0",
            |owner, id| {
                owner.handle(enqueue_scheduled(id, 1), NOW);
            },
            |owner, id| {
                let popped: Vec<(ChannelId, u8, u64)> =
                    pop(owner, 1, &[1], NOW);
                assert_eq!(popped.len(), 1);
                assert_eq!(
                    owner.handle(
                        Request::NotFoundConfirmed {
                            id,
                            last_error: None,
                            threshold: 5,
                            retry_seconds: 100,
                        },
                        NOW
                    ),
                    Value::Int(0)
                );
            },
        ),
    ];
    for (name, prepare, act) in cases {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let synced: tempfile::TempDir = tempfile::tempdir().unwrap();
        let sched: std::path::PathBuf = d.path().join("sched");
        let id: ChannelId = ChannelId(910);
        {
            let mut owner: Owner = owner_with_tiers(d.path(), 2);
            prepare(&mut owner, id);
            owner.checkpoint().unwrap();
            if sched.exists() {
                copy_dir(&sched, synced.path());
            }
            act(&mut owner, id);
            // Dropped without a checkpoint: the schedule files lose
            // every write since the checkpoint.
        }
        std::fs::remove_dir_all(&sched).unwrap();
        copy_dir(synced.path(), &sched);
        let mut owner: Owner = owner_with_tiers(d.path(), 2);
        let popped: Vec<(ChannelId, u8, u64)> =
            pop(&mut owner, 10, &[0, 1], NOW + 1_000);
        assert_eq!(
            popped.iter().map(|g| (g.0, g.1)).collect::<Vec<_>>(),
            vec![(id, 1)],
            "{name}: the scheduled channel was lost"
        );
    }
}

#[test]
fn parse_rejects_bad_arity_and_numbers_14() {
    let good: [&[&str]; 5] = [
        &["CHANNEL.MARK", VALID, "not_found", "-", "-", "-"],
        &["CHANNEL.UNMARK", VALID, "-", "-"],
        &["CHANNEL.FORCE", VALID, "full", "cli"],
        &["CHANNEL.CLEARFORCE", VALID],
        &["CHANNEL.REAPSOFT"],
    ];
    for args in good {
        let args: Vec<Vec<u8>> = arg_vec(args);
        assert!(Request::parse(&args).is_ok(), "{args:?}");
    }
    let good: [&[&str]; 3] = [
        &["CHANNEL.MARKPARTIAL", VALID, "-", "100", "3", "-"],
        &["CHANNEL.MARKSOFT", VALID, "-", "3", "86400"],
        &["CHANNEL.NOTFOUNDCONFIRMED", VALID, "-", "3", "100"],
    ];
    for args in good {
        let args: Vec<Vec<u8>> = arg_vec(args);
        assert!(Request::parse(&args).is_ok(), "{args:?}");
    }
    let good_parked: Vec<Vec<u8>> = arg_vec(&[
        "CHANNEL.UPDATEPARKED",
        VALID,
        "low_subs",
        "{\"checked_at\": 123}",
    ]);
    assert!(Request::parse(&good_parked).is_ok());

    let cases: [(&[&str], &str); 11] = [
        (&["CHANNEL.MARK", VALID], "expects 5"),
        (
            &[
                "CHANNEL.MARK",
                "ucIDDTKpFprPwQ36bbhYbSvw",
                "not_found",
                "-",
                "-",
                "-",
            ],
            "bad channel ID",
        ),
        (
            &["CHANNEL.MARK", VALID, "no_such_state", "-", "-", "-"],
            "state",
        ),
        (
            &["CHANNEL.MARK", VALID, "not_found", "-", "-", "{"],
            "extra JSON",
        ),
        (&["CHANNEL.UNMARK", VALID, "x", "-"], "score"),
        (&["CHANNEL.FORCE", VALID, "bogus", "cli"], "mode"),
        (
            &["CHANNEL.MARKPARTIAL", VALID, "-", "x", "3", "-"],
            "retry seconds",
        ),
        (
            &["CHANNEL.MARKSOFT", VALID, "-", "x", "1"],
            "hard threshold",
        ),
        (
            &["CHANNEL.NOTFOUNDCONFIRMED", VALID, "-", "x", "1"],
            "threshold",
        ),
        (
            &["CHANNEL.UPDATEPARKED", VALID, "low_subs", "[]"],
            "extra JSON",
        ),
        (&["CHANNEL.REAPSOFT", VALID], "expects 0"),
    ];
    for (bad, expected) in cases {
        let args: Vec<Vec<u8>> = arg_vec(bad);
        let err: String =
            Request::parse(&args).expect_err("bad arguments parsed");
        assert!(err.contains(expected), "{err:?} does not name {expected:?}");
    }
}

/// MARK replaces only the end-state fields: the meta-hash counters
/// (`unavailable_attempts`, `last_not_found_at`) survive a move from
/// one terminal state to another, as `_MARK_LUA` leaves the meta hash
/// alone. UNMARK HDELs `unavailable_attempts` (`_UNMARK_LUA`).
#[test]
fn mark_keeps_meta_counters_unmark_clears_unavailable() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(1_050);
    put(
        &mut owner,
        id,
        Record {
            state: State::SoftUnavailable,
            unavailable_attempts: 2,
            last_not_found: NOW - 50,
            next_retry: NOW + 100,
            ..Record::default()
        },
    );
    assert_eq!(
        owner.handle(mark_request(id, State::Removed), NOW),
        Value::Simple("OK".to_string())
    );
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::Removed);
    assert_eq!(rec.unavailable_attempts, 2);
    assert_eq!(rec.last_not_found, NOW - 50);
    assert_eq!(rec.next_retry, 0, "end-state field kept");

    owner.handle(
        Request::Unmark {
            id,
            score: None,
            tier: None,
        },
        NOW,
    );
    let rec: Record = record(&owner, id);
    assert_eq!(rec.state, State::Scheduled);
    assert_eq!(rec.unavailable_attempts, 0);
}

// --- Task 16: background scans -------------------------------------

fn page_of(reply: &Value) -> (String, Vec<Value>) {
    let Value::Array(Some(parts)) = reply else {
        panic!("not a paged reply: {reply:?}");
    };
    let cursor: String = text_of(&parts[0]).expect("cursor is text");
    let Value::Array(Some(items)) = &parts[1] else {
        panic!("page items are not an array: {reply:?}");
    };
    (cursor, items.clone())
}

fn page_ids(items: &[Value]) -> Vec<ChannelId> {
    items
        .iter()
        .map(|item| {
            let Value::Array(Some(pair)) = item else {
                panic!("page item is not an array: {item:?}");
            };
            ChannelId::parse(&text_of(&pair[0]).expect("id is text"))
                .expect("id parses")
        })
        .collect()
}

fn item_fields(item: &Value) -> std::collections::BTreeMap<String, String> {
    let Value::Array(Some(pair)) = item else {
        panic!("page item is not an array: {item:?}");
    };
    let Value::Map(pairs) = &pair[1] else {
        panic!("item fields are not a map: {item:?}");
    };
    pairs
        .iter()
        .map(|(key, value)| {
            (
                text_of(key).expect("field name"),
                text_of(value).expect("field value"),
            )
        })
        .collect()
}

fn low_subs() -> Record {
    Record {
        state: State::LowSubs,
        ..Record::default()
    }
}

fn iter_state_request(cursor: &str, count: usize) -> Request {
    Request::IterState {
        state: State::LowSubs,
        cursor: crate::scan::Cursor::parse(cursor).expect("cursor"),
        count,
        tier: None,
        checked_before: None,
        fields: Vec::new(),
    }
}

#[test]
fn iterstate_pages_cover_all_once() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let total: u128 = 100_000;
    let mut entries: Vec<Entry> = Vec::new();
    for n in 1..=total {
        entries.push(Entry::Put {
            id: ChannelId(n),
            rec: low_subs(),
        });
    }
    for chunk in entries.chunks(10_000) {
        owner.store.commit(chunk.to_vec()).expect("seed parked");
    }

    let mut seen: std::collections::BTreeSet<ChannelId> =
        std::collections::BTreeSet::new();
    let mut cursor: crate::scan::Cursor = crate::scan::Cursor::Start;
    let mut pages: usize = 0;
    loop {
        let reply: Value = owner.handle(
            Request::IterState {
                state: State::LowSubs,
                cursor: cursor.clone(),
                count: 1_000,
                tier: None,
                checked_before: None,
                fields: Vec::new(),
            },
            NOW,
        );
        let (next, items) = page_of(&reply);
        for id in page_ids(&items) {
            assert!(seen.insert(id), "{id} returned twice");
        }
        pages += 1;
        if next == "0" {
            break;
        }
        cursor = crate::scan::Cursor::parse(&next).expect("cursor");
    }
    assert_eq!(pages, 100);
    assert_eq!(seen.len(), total as usize);

    // A second walk where new records are committed between pages:
    // every record present for the whole walk is still seen once.
    let mut seen: std::collections::BTreeSet<ChannelId> =
        std::collections::BTreeSet::new();
    let mut cursor = "0".to_string();
    let mut page: u128 = 0;
    loop {
        let reply: Value =
            owner.handle(iter_state_request(&cursor, 1_000), NOW);
        let (next, items) = page_of(&reply);
        for id in page_ids(&items) {
            assert!(seen.insert(id), "{id} returned twice");
        }
        let extra: Vec<Entry> = (0..100u128)
            .map(|n| Entry::Put {
                id: ChannelId(200_000 + page * 100 + n),
                rec: low_subs(),
            })
            .collect();
        owner.store.commit(extra).expect("commit between pages");
        page += 1;
        if next == "0" {
            break;
        }
        cursor = next;
    }
    for n in 1..=total {
        assert!(seen.contains(&ChannelId(n)), "channel {n} was skipped");
    }
}

#[test]
fn iterstate_checked_before_filters() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    for (n, checked_at) in [(1u128, 0u32), (2, 50), (3, 150)] {
        put(
            &mut owner,
            ChannelId(n),
            Record {
                checked_at,
                ..low_subs()
            },
        );
    }
    let reply: Value = owner.handle(
        Request::IterState {
            state: State::LowSubs,
            cursor: crate::scan::Cursor::Start,
            count: 100,
            tier: None,
            checked_before: Some(100),
            fields: Vec::new(),
        },
        NOW,
    );
    let (_, items) = page_of(&reply);
    let mut got: Vec<ChannelId> = page_ids(&items);
    got.sort();
    assert_eq!(
        got,
        vec![ChannelId(1), ChannelId(2)],
        "absent and older checked_at must be kept, recent ones dropped"
    );
}

#[test]
fn iterstate_fields_include_next_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(7_001);
    let mut flags: Flags = Flags::default();
    flags.insert(Flags::HAS_NEXT_DUE);
    put(
        &mut owner,
        id,
        Record {
            state: State::Scheduled,
            tier: 1,
            next_due: 4_242,
            flags,
            ..Record::default()
        },
    );
    owner
        .store
        .commit(vec![Entry::Blob {
            id,
            field: BlobField::Handle,
            value: Some("someHandle".to_string()),
        }])
        .unwrap();
    let reply: Value = owner.handle(
        Request::IterState {
            state: State::Scheduled,
            cursor: crate::scan::Cursor::Start,
            count: 10,
            tier: None,
            checked_before: None,
            fields: vec![
                "next_due".to_string(),
                "tier".to_string(),
                "handle".to_string(),
                "not_a_field".to_string(),
            ],
        },
        NOW,
    );
    let (_, items) = page_of(&reply);
    assert_eq!(items.len(), 1);
    let fields: std::collections::BTreeMap<String, String> =
        item_fields(&items[0]);
    assert_eq!(fields.get("next_due"), Some(&"4242".to_string()));
    assert_eq!(fields.get("tier"), Some(&"1".to_string()));
    assert_eq!(fields.get("handle"), Some(&"someHandle".to_string()));
    assert!(!fields.contains_key("not_a_field"));
}

#[test]
fn iterstate_tier_filter() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    for (n, tier) in [(1u128, 0u8), (2, 1), (3, 0)] {
        put(&mut owner, ChannelId(n), Record { tier, ..low_subs() });
    }
    let reply: Value = owner.handle(
        Request::IterState {
            state: State::LowSubs,
            cursor: crate::scan::Cursor::Start,
            count: 100,
            tier: Some(1),
            checked_before: None,
            fields: Vec::new(),
        },
        NOW,
    );
    let (_, items) = page_of(&reply);
    assert_eq!(page_ids(&items), vec![ChannelId(2)]);
}

#[test]
fn iterstate_tier_skips_scheduled_without_a_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let mut queued: Record = scheduled(1, Some(500), 0);
    queued.next_due = NOW + 60;
    put(&mut owner, ChannelId(11), queued);
    let mut dropped: Record = scheduled(1, Some(500), 0);
    dropped.flags.remove(Flags::HAS_NEXT_DUE);
    put(&mut owner, ChannelId(12), dropped);
    let reply: Value = owner.handle(
        Request::IterState {
            state: State::Scheduled,
            cursor: crate::scan::Cursor::Start,
            count: 100,
            tier: Some(1),
            checked_before: None,
            fields: Vec::new(),
        },
        NOW,
    );
    let (_, items) = page_of(&reply);
    assert_eq!(page_ids(&items), vec![ChannelId(11)]);
}

#[test]
fn topstate_order() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let seed: [(u128, u32, Option<u32>); 7] = [
        (101, 0, Some(5)),
        (102, 0, Some(10)),
        (103, 0, None),
        (104, 10, Some(50)),
        (105, 200, Some(999)),
        (106, 10, Some(10)),
        (107, 10, Some(10)),
    ];
    for (n, checked_at, subs) in seed {
        put(
            &mut owner,
            ChannelId(n),
            Record {
                state: State::LowSubs,
                checked_at,
                meta_subs: Opt32::from_option(subs),
                ..Record::default()
            },
        );
    }
    let reply: Value = owner.handle(
        Request::TopState {
            state: State::LowSubs,
            n: 10,
            checked_before: 100,
        },
        NOW,
    );
    let Value::Array(Some(items)) = &reply else {
        panic!("TOPSTATE is not an array: {reply:?}");
    };
    assert_eq!(
        page_ids(items),
        vec![
            ChannelId(102),
            ChannelId(101),
            ChannelId(103),
            ChannelId(104),
            ChannelId(106),
            ChannelId(107),
        ]
    );

    // A bounded heap: n=3 keeps only the three best.
    let reply: Value = owner.handle(
        Request::TopState {
            state: State::LowSubs,
            n: 3,
            checked_before: 100,
        },
        NOW,
    );
    let Value::Array(Some(items)) = &reply else {
        panic!("TOPSTATE is not an array: {reply:?}");
    };
    assert_eq!(
        page_ids(items),
        vec![ChannelId(102), ChannelId(101), ChannelId(103)]
    );
}

#[test]
fn searchmeta_glob_on_handle() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let seed: [(u128, &str); 3] =
        [(201, "Alpha"), (202, "alpine"), (203, "beta")];
    for (n, handle) in seed {
        let id: ChannelId = ChannelId(n);
        put(&mut owner, id, low_subs());
        owner
            .store
            .commit(vec![Entry::Blob {
                id,
                field: BlobField::Handle,
                value: Some(handle.to_string()),
            }])
            .unwrap();
    }
    let reply: Value = owner.handle(
        Request::SearchMeta {
            field: crate::scan::MetaField::Handle,
            glob: "a*".to_string(),
            cursor: crate::scan::Cursor::Start,
            count: 100,
        },
        NOW,
    );
    let (cursor, items) = page_of(&reply);
    assert_eq!(cursor, "0");
    let ids: Vec<ChannelId> = items
        .iter()
        .map(|item| {
            ChannelId::parse(&text_of(item).expect("id is text"))
                .expect("id parses")
        })
        .collect();
    assert_eq!(ids, vec![ChannelId(202)]);

    // count caps *records examined*, so a page can be empty while the
    // walk continues.
    let reply: Value = owner.handle(
        Request::SearchMeta {
            field: crate::scan::MetaField::Handle,
            glob: "a*".to_string(),
            cursor: crate::scan::Cursor::Start,
            count: 1,
        },
        NOW,
    );
    let (cursor, items) = page_of(&reply);
    assert!(items.is_empty());
    assert_ne!(cursor, "0", "the walk must resume after one record");
}

#[test]
fn schedstats_counts_match_inline() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner_with_tiers(d.path(), 2);
    let ids: [ChannelId; 5] = [
        ChannelId(301),
        ChannelId(302),
        ChannelId(303),
        ChannelId(304),
        ChannelId(305),
    ];
    for (index, id) in ids.iter().enumerate() {
        let tier: u8 = u8::try_from(index % 2).unwrap();
        owner.handle(enqueue_scheduled(*id, tier), NOW);
    }
    // Future hour files: far-future entries live in `sched/<tier>/`.
    let far: u32 = NOW + 2 * 3_600;
    owner.schedule.add(0, ChannelId(306), far, 1, NOW).unwrap();
    owner.schedule.add(1, ChannelId(307), far, 1, NOW).unwrap();

    let expected: Vec<u64> = {
        let Owner {
            store, schedule, ..
        } = &mut owner;
        let mut live = |id: ChannelId, _tier: u8, due: u32, seq: u32| {
            crate::owner::record_is_live(store, id, due, seq)
        };
        schedule.live_entries(&mut live)
    };
    let reply: Value = owner.handle(Request::SchedStats, NOW);
    for (tier, want) in expected.iter().enumerate() {
        assert_eq!(
            map_int(&reply, &format!("tier:{tier}:live")),
            i64::try_from(*want).unwrap(),
            "tier {tier} live mismatch"
        );
    }
}

#[test]
fn reapsoft_leaves_a_channel_that_is_no_longer_due() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(401);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    owner.handle(
        Request::MarkSoft {
            id,
            last_error: None,
            hard_threshold: 10,
            retry_seconds: 0,
        },
        NOW,
    );

    // The channel leaves `soft_unavailable` before the reap reads the
    // index: the due entry is stale and must change nothing.
    assert_eq!(
        owner.handle(mark_request(id, State::NotFound), NOW),
        ok_reply()
    );
    let reaped: Value = owner.handle(Request::ReapSoft, NOW);
    assert_eq!(reaped, Value::Int(0));
    assert_eq!(record(&owner, id).state, State::NotFound);
}

/// `REAPSOFT` reads the due index: an entry is invisible before its
/// retry time and appears after it, without walking the store.
#[test]
fn reapsoft_reaps_only_when_the_retry_time_arrives() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(402);
    owner.handle(enqueue_scheduled(id, 0), NOW);
    owner.handle(
        Request::MarkSoft {
            id,
            last_error: None,
            hard_threshold: 10,
            retry_seconds: 60,
        },
        NOW,
    );

    assert_eq!(owner.handle(Request::ReapSoft, NOW), Value::Int(0));
    assert_eq!(
        record(&owner, id).state,
        State::SoftUnavailable,
        "an entry before its retry time was reaped"
    );

    let later: u32 = NOW + 60;
    assert_eq!(owner.handle(Request::ReapSoft, later), Value::Int(1));
    assert_eq!(record(&owner, id).state, State::Scheduled);

    // Consumed: a second reap finds nothing.
    assert_eq!(owner.handle(Request::ReapSoft, later), Value::Int(0));
}

/// The due index is persisted: after a checkpoint and a restart, the
/// parked channel is still reaped at its retry time.
#[test]
fn reapsoft_due_index_survives_a_restart() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let id: ChannelId = ChannelId(403);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(id, 0), NOW);
        owner.handle(
            Request::MarkSoft {
                id,
                last_error: None,
                hard_threshold: 10,
                retry_seconds: 60,
            },
            NOW,
        );
        owner.checkpoint().expect("checkpoint");
    }

    let mut owner: Owner = owner(d.path());
    let later: u32 = NOW + 60;
    assert_eq!(owner.handle(Request::ReapSoft, later), Value::Int(1));
    assert_eq!(record(&owner, id).state, State::Scheduled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owner_not_blocked_during_scan() {
    use backlog_core::conn::{AppHandler, ConnState};

    const RECORDS: u128 = 1_000_000;
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let mut entries: Vec<Entry> = Vec::with_capacity(RECORDS as usize);
    for n in 0..RECORDS {
        entries.push(Entry::Put {
            id: ChannelId(n + 1),
            rec: Record::default(),
        });
    }
    for chunk in entries.chunks(10_000) {
        owner.store.commit(chunk.to_vec()).expect("seed records");
    }
    let poppable: ChannelId = ChannelId(5_000_000);
    owner.handle(enqueue_scheduled(poppable, 0), NOW);

    let (app, handle) = crate::app::spawn_owner(owner);
    let scan_app = std::sync::Arc::clone(&app);
    let scan_args: Vec<Vec<u8>> =
        arg_vec(&["CHANNEL.ITERSTATE", "low_subs", "0", "1"]);
    let scan = tokio::spawn(async move {
        let mut conn: ConnState = ConnState::default();
        scan_app.call(&scan_args, &mut conn).await
    });
    // Give the scan time to start on the blocking pool.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;

    let mut conn: ConnState = ConnState::default();
    let pop_args: Vec<Vec<u8>> = arg_vec(&["CHANNEL.POP", "1", "0"]);
    let started: std::time::Instant = std::time::Instant::now();
    let reply: Value = app.call(&pop_args, &mut conn).await;
    let elapsed: std::time::Duration = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_millis(50),
        "POP took {elapsed:?} while a scan was running"
    );
    assert_eq!(granted(&reply).len(), 1);

    let _ = scan.await.expect("scan task panicked");
    drop(app);
    handle.await.unwrap();
}

/// ITERSTATE without FIELDS returns every present field (as GETMETA),
/// since Python's `iter_parked` hands back the whole record.
#[test]
fn iterstate_without_fields_returns_all_present() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    let id: ChannelId = ChannelId(7_050);
    put(
        &mut owner,
        id,
        Record {
            state: State::LowSubs,
            parked_subs: Opt32::from_option(Some(42)),
            ..Record::default()
        },
    );
    owner
        .store
        .commit(vec![Entry::Blob {
            id,
            field: BlobField::ChannelTitle,
            value: Some("A title".to_string()),
        }])
        .unwrap();
    let reply: Value = owner.handle(
        Request::IterState {
            state: State::LowSubs,
            cursor: crate::scan::Cursor::Start,
            count: 10,
            tier: None,
            checked_before: None,
            fields: Vec::new(),
        },
        NOW,
    );
    let channel: crate::store::Channel = owner.store.get(id).unwrap();
    let expected: Value = Value::Array(Some(vec![
        bulk("0"),
        Value::Array(Some(vec![Value::Array(Some(vec![
            bulk(&id.to_string()),
            Value::Map(meta_pairs(&channel)),
        ]))])),
    ]));
    assert_eq!(reply, expected);
    let pairs: Vec<(Value, Value)> = meta_pairs(&channel);
    assert!(pairs.contains(&(bulk("parked_subscriber_count"), bulk("42"))));
    assert!(pairs.contains(&(bulk("channel_title"), bulk("A title"))));
}

#[test]
fn scan_page_sizes_must_be_positive() {
    let cases: [&[&str]; 3] = [
        &["CHANNEL.ITERSTATE", "low_subs", "0", "0"],
        &["CHANNEL.SEARCHMETA", "handle", "*", "0", "0"],
        &["CHANNEL.TOPSTATE", "low_subs", "0", "0"],
    ];
    for args in cases {
        let args: Vec<Vec<u8>> = arg_vec(args);
        let err: String =
            Request::parse(&args).expect_err("a 0 page size parsed");
        assert!(err.contains("above 0"), "{err}");
    }
}

/// Every `*.tmp` file under *dir*, recursively.
fn tmp_files(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut out: Vec<std::path::PathBuf> = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path: std::path::PathBuf = entry.unwrap().path();
        if path.is_dir() {
            out.extend(tmp_files(&path));
        } else if path.extension().is_some_and(|ext| ext == "tmp") {
            out.push(path);
        }
    }
    out
}

/// The server runs a checkpoint's file rewrite off the owner task, so
/// commands keep changing the schedule and the leases between its
/// begin and its finish. None of those changes may be lost on restart.
#[test]
fn background_checkpoint_keeps_changes_made_while_it_runs() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let before: ChannelId = ChannelId(1);
    let popped: ChannelId = ChannelId(2);
    let during: ChannelId = ChannelId(3);
    let after_run: ChannelId = ChannelId(4);
    {
        let mut owner: Owner = owner(d.path());
        for id in [before, popped] {
            assert_eq!(
                owner.handle(enqueue_scheduled(id, 0), NOW),
                Value::Int(1)
            );
        }
        let job: crate::owner::CheckpointJob =
            owner.begin_checkpoint().unwrap();
        assert_eq!(
            owner.handle(enqueue_scheduled(during, 0), NOW),
            Value::Int(1)
        );
        let leased: Vec<(ChannelId, u8, u64)> = pop(&mut owner, 2, &[0], NOW);
        assert_eq!(
            leased.iter().map(|lease| lease.0).collect::<Vec<_>>(),
            vec![before, popped]
        );
        assert_eq!(
            owner.handle(
                Request::Release {
                    id: before,
                    token: leased[0].2,
                    delay_seconds: 0,
                },
                NOW,
            ),
            Value::Int(1)
        );
        let done: crate::owner::CheckpointDone = job.run().unwrap();
        assert_eq!(
            owner.handle(enqueue_scheduled(after_run, 0), NOW),
            Value::Int(1)
        );
        assert!(owner.finish_checkpoint(done).unwrap());
        assert!(tmp_files(d.path()).is_empty());
    }
    let mut owner: Owner = owner(d.path());
    assert!(
        owner.leases.is_leased(popped),
        "a lease granted during the checkpoint was lost"
    );
    let mut queued: Vec<ChannelId> = pop(&mut owner, 10, &[0], NOW + 1)
        .into_iter()
        .map(|lease| lease.0)
        .collect();
    queued.sort();
    assert_eq!(queued, vec![before, during, after_run]);
}

/// A checkpoint that finishes while a background one runs makes the
/// background one stale: its finish must publish nothing and remove
/// its temporary files.
#[test]
fn superseded_background_checkpoint_is_discarded() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let first: ChannelId = ChannelId(1);
    let second: ChannelId = ChannelId(2);
    {
        let mut owner: Owner = owner(d.path());
        owner.handle(enqueue_scheduled(first, 0), NOW);
        let job: crate::owner::CheckpointJob =
            owner.begin_checkpoint().unwrap();
        owner.handle(enqueue_scheduled(second, 0), NOW);
        owner.checkpoint().unwrap();
        let done: crate::owner::CheckpointDone = job.run().unwrap();
        assert!(!owner.finish_checkpoint(done).unwrap());
        assert!(tmp_files(d.path()).is_empty());
    }
    let mut owner: Owner = owner(d.path());
    let mut queued: Vec<ChannelId> = pop(&mut owner, 10, &[0], NOW + 1)
        .into_iter()
        .map(|lease| lease.0)
        .collect();
    queued.sort();
    assert_eq!(queued, vec![first, second]);
}

// ---- Task 3: snapshot admission and the owner's snapshot slot ----

/// The admission result for a snapshot that may run. `Reply` has no
/// `Debug`, so every assertion matches it by hand.
fn assert_admitted(reply: Reply) {
    match reply {
        Reply::Snapshot => {}
        Reply::Now(value) => panic!("snapshot refused: {value:?}"),
        Reply::Scan(_) => panic!("snapshot dispatched as a scan"),
    }
}

fn assert_busy(reply: Reply) {
    match reply {
        Reply::Now(Value::Error(text)) => {
            assert_eq!(text, "BUSY snapshot in progress")
        }
        Reply::Now(value) => panic!("snapshot not refused: {value:?}"),
        Reply::Snapshot => panic!("a second snapshot was admitted"),
        Reply::Scan(_) => panic!("snapshot dispatched as a scan"),
    }
}

#[test]
fn second_snapshot_in_one_dispatch_run_is_busy() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    assert_admitted(owner.dispatch(Request::Snapshot, NOW));
    // The slot is claimed at admission, so a second request in the
    // same dispatch run is refused without making a directory.
    assert_busy(owner.dispatch(Request::Snapshot, NOW));
    assert!(owner.snapshot_slot_taken());
}

#[test]
fn snapshot_slot_released_by_handle() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    // `handle` runs the synchronous snapshot and releases the slot, so
    // a second call is admitted again.
    for _ in 0..2 {
        let reply: Value = owner.handle(Request::Snapshot, NOW);
        assert!(
            matches!(reply, Value::Bulk(Some(_))),
            "snapshot reply: {reply:?}"
        );
        assert!(!owner.snapshot_slot_taken());
    }
    assert_eq!(crate::snapshot::count(d.path()), 2);
}

#[test]
fn snapshot_refused_during_import_does_not_take_slot() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    assert_eq!(
        owner.handle(Request::ImportBegin, NOW),
        Value::Simple("OK".to_string())
    );
    let reply: Reply = owner.dispatch(Request::Snapshot, NOW);
    match reply {
        Reply::Now(Value::Error(text)) => {
            assert!(text.contains("import in progress"), "{text:?}")
        }
        Reply::Now(Value::Bulk(_)) => {
            panic!("snapshot admitted during an import")
        }
        Reply::Now(other) => {
            panic!("snapshot answered with an unexpected value: {other:?}")
        }
        Reply::Snapshot => panic!("snapshot admitted during an import"),
        Reply::Scan(_) => panic!("snapshot dispatched as a scan"),
    }
    assert!(!owner.snapshot_slot_taken());
}

#[test]
fn import_refused_while_snapshot_slot_taken() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let mut owner: Owner = owner(d.path());
    // Claim the slot and leave it taken: no release here.
    assert_admitted(owner.dispatch(Request::Snapshot, NOW));
    assert!(owner.snapshot_slot_taken());
    let reply: Value = owner.handle(Request::ImportBegin, NOW);
    assert_eq!(
        reply,
        Value::Error("ERR snapshot in progress".to_string())
    );
    assert!(
        !d.path().join(crate::import::IMPORT_DIR).exists(),
        "an import directory was made"
    );
}
