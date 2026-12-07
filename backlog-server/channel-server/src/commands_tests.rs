use super::*;
use std::path::Path;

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
            owner.handle(Request::Release { id, token }, NOW),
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
        owner.handle(Request::Release { id, token: 0 }, NOW + 5),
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
        owner.handle(Request::Release { id, token }, NOW),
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
        owner.handle(Request::Release { id, token: 5 }, NOW),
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
        owner.handle(Request::Release { id, token: stale }, later),
        Value::Int(0)
    );
    assert_eq!(owner.leases.holder(id), Some(fresh), "stale release won");
    assert_eq!(
        owner.handle(Request::Release { id, token: fresh }, later),
        Value::Int(1)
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
    let commands: [&str; 5] = [
        "ENQUEUE",
        "PROMOTE",
        "UPDATETIER",
        "UPDATETIER no progress",
        "RETRYMISSING",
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
    let cases: [(&[&str], &str); 8] = [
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
                    owner.handle(Request::Release { id, token }, NOW),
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
