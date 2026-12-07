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
    for command in ["ENQUEUE", "PROMOTE"] {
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
            other => panic!("unhandled finishing command {other}"),
        };
        assert_eq!(reply, Value::Int(1), "{command}");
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

use crate::record::{Opt32, Opt64};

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
