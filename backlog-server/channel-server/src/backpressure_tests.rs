use std::path::Path;

use backlog_core::resp::Value;

use super::*;
use crate::commands::{EnqueueMode, Request, SourceSpec};
use crate::id::ChannelId;
use crate::ops_tier::UpdateTierArgs;
use crate::owner::{Owner, OwnerConfig};
use crate::record::{ForceMode, ForceSource, Source, State};
use crate::store::StoreConfig;

const NOW: u32 = 1_700_000_000;
const LEASE: u32 = 100;

fn caps(delta_hard: u64, wal_hard: u64, reserve: f64) -> Caps {
    Caps {
        delta_soft: delta_hard / 2,
        delta_hard,
        wal_soft: wal_hard / 2,
        wal_hard,
        reserve_fraction: reserve,
        retry_after_seconds: 7,
    }
}

fn owner_with(dir: &Path, caps: Caps) -> Owner {
    Owner::open(
        dir,
        &StoreConfig {
            tiers: 2,
            ..StoreConfig::default()
        },
        OwnerConfig {
            tiers: 2,
            lease_seconds: LEASE,
            caps,
        },
        NOW,
    )
    .unwrap()
}

fn enqueue_new(id: u128) -> Request {
    Request::Enqueue {
        id: ChannelId(id),
        mode: EnqueueMode::New,
        source: SourceSpec::Fixed(Source::Cli),
        priority: false,
        tier: 0,
    }
}

/// Enqueue fresh channels until one is refused, and return how many
/// were accepted. Every accepted ENQUEUE is a real commit.
fn fill(owner: &mut Owner) -> u32 {
    let mut id: u128 = 1;
    loop {
        let reply: Value = owner.handle(enqueue_new(id), NOW);
        match reply {
            Value::Bulk(_) => {
                id += 1;
                assert!(id < 10_000, "fill loop did not reach the cap");
            }
            Value::Error(text) => {
                assert!(text.starts_with("BUSY"), "unexpected {text}");
                return u32::try_from(id - 1).unwrap();
            }
            other => panic!("unexpected ENQUEUE reply {other:?}"),
        }
    }
}

fn mark(id: u128) -> Request {
    Request::Mark {
        id: ChannelId(id),
        state: State::NotFound,
        note: None,
        last_error: None,
        extras: Vec::new(),
    }
}

#[test]
fn enqueue_refused_at_cap() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let caps: Caps = caps(4_096, u64::MAX, 0.1);
    let mut owner: Owner = owner_with(d.path(), caps);
    let accepted: u32 = fill(&mut owner);
    assert!(accepted >= 1, "nothing was accepted before the cap");
    assert!(
        owner.store.delta_bytes() >= caps.delta_hard,
        "the fill did not reach the hard cap"
    );

    let before: u64 = owner.busy_replies();
    let reply: Value = owner.handle(enqueue_new(9_999), NOW);
    match reply {
        Value::Error(text) => assert_eq!(text, "BUSY store full"),
        other => panic!("expected BUSY, got {other:?}"),
    }
    assert_eq!(owner.busy_replies(), before + 1);
}

#[test]
fn pop_returns_retry_after_at_cap() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let caps: Caps = caps(4_096, u64::MAX, 0.1);
    let mut owner: Owner = owner_with(d.path(), caps);
    fill(&mut owner);

    let before: u64 = owner.busy_replies();
    let reply: Value = owner.handle(
        Request::Pop {
            n: 5,
            tiers: vec![0],
        },
        NOW,
    );
    let expected: Value = Value::Array(Some(vec![
        Value::Int(i64::from(caps.retry_after_seconds)),
        Value::Array(Some(Vec::new())),
    ]));
    assert_eq!(reply, expected);
    assert_eq!(owner.busy_replies(), before + 1);
}

#[test]
fn completion_accepted_from_reserve() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let caps: Caps = caps(4_096, u64::MAX, 0.1);
    let mut owner: Owner = owner_with(d.path(), caps);
    fill(&mut owner);
    // The fill stopped right after crossing the hard cap and before
    // the 10% reserve was used up.
    assert!(owner.store.delta_bytes() >= caps.delta_hard);

    let before: u64 = owner.busy_replies();
    let reply: Value = owner.handle(mark(1), NOW);
    assert!(
        matches!(reply, Value::Simple(_)),
        "completion was not accepted: {reply:?}"
    );
    assert_eq!(owner.busy_replies(), before, "a reserve reply is busy");
}

#[test]
fn reserve_exhausted_refuses_all_writes() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    // A zero reserve makes the fill stop past the reserve limit, so
    // every write is refused.
    let caps: Caps = caps(4_096, u64::MAX, 0.0);
    let mut owner: Owner = owner_with(d.path(), caps);
    fill(&mut owner);
    assert!(owner.store.delta_bytes() >= caps.delta_hard);

    let reply: Value = owner.handle(enqueue_new(9_999), NOW);
    assert!(
        matches!(reply, Value::Error(ref text) if text.starts_with("BUSY"))
    );
    let reply: Value = owner.handle(mark(1), NOW);
    assert!(
        matches!(reply, Value::Error(ref text) if text.starts_with("BUSY"))
    );
    let reply: Value = owner.handle(
        Request::Pop {
            n: 1,
            tiers: vec![0],
        },
        NOW,
    );
    assert_eq!(
        reply,
        Value::Array(Some(vec![
            Value::Int(i64::from(caps.retry_after_seconds)),
            Value::Array(Some(Vec::new())),
        ]))
    );

    // Reads still work.
    let reply: Value =
        owner.handle(Request::GetState { id: ChannelId(1) }, NOW);
    assert!(matches!(reply, Value::Bulk(Some(_))), "{reply:?}");
}

#[test]
fn reads_work_at_cap() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let caps: Caps = caps(4_096, u64::MAX, 0.1);
    let mut owner: Owner = owner_with(d.path(), caps);
    fill(&mut owner);

    let before: u64 = owner.busy_replies();
    for req in [
        Request::GetState { id: ChannelId(1) },
        Request::GetMeta { id: ChannelId(1) },
        Request::MGetMeta {
            fields: vec!["state".to_string()],
            ids: vec![ChannelId(1)],
        },
        Request::Counts,
        Request::SchedStats,
        Request::Info,
    ] {
        let reply: Value = owner.handle(req, NOW);
        assert!(
            !matches!(reply, Value::Error(_)),
            "a read was refused at the cap: {reply:?}"
        );
    }
    assert_eq!(owner.busy_replies(), before);
}

#[test]
fn busy_reply_is_busy_not_err() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let caps: Caps = caps(4_096, u64::MAX, 0.1);
    let mut owner: Owner = owner_with(d.path(), caps);
    fill(&mut owner);

    let reply: Value = owner.handle(enqueue_new(9_999), NOW);
    let Value::Error(text) = reply else {
        panic!("expected an error reply");
    };
    assert_eq!(text, "BUSY store full");
    assert!(!text.starts_with("ERR"), "BUSY was wrapped as ERR");
}

#[test]
fn refused_command_writes_nothing() {
    let d: tempfile::TempDir = tempfile::tempdir().unwrap();
    let caps: Caps = caps(4_096, u64::MAX, 0.1);
    let mut owner: Owner = owner_with(d.path(), caps);
    fill(&mut owner);

    let missing: ChannelId = ChannelId(9_999);
    assert!(owner.store.get(missing).is_none());
    let wal_before: u64 = owner.store.wal_bytes();
    let delta_before: u64 = owner.store.delta_bytes();

    let reply: Value = owner.handle(enqueue_new(9_999), NOW);
    assert!(
        matches!(reply, Value::Error(ref text) if text.starts_with("BUSY"))
    );

    assert_eq!(owner.store.wal_bytes(), wal_before);
    assert_eq!(owner.store.delta_bytes(), delta_before);
    assert!(owner.store.get(missing).is_none());
}

fn expected(full: bool, used_up: bool, kind: CommandKind) -> Admission {
    if !full {
        return Admission::Accept;
    }
    match kind {
        CommandKind::Read | CommandKind::Admin => Admission::Accept,
        _ if used_up => Admission::Refuse,
        CommandKind::Finish => Admission::Reserve,
        CommandKind::NewWork | CommandKind::Pop => Admission::Refuse,
    }
}

const ALL_KINDS: [CommandKind; 5] = [
    CommandKind::NewWork,
    CommandKind::Pop,
    CommandKind::Finish,
    CommandKind::Read,
    CommandKind::Admin,
];

#[test]
fn admit_table() {
    let caps: Caps = Caps {
        delta_soft: 500,
        delta_hard: 1_000,
        wal_soft: 2_000,
        wal_hard: 4_000,
        reserve_fraction: 0.1,
        retry_after_seconds: 7,
    };
    // (delta fill, WAL fill, full, reserve used up)
    let fills: [(u64, u64, bool, bool); 6] = [
        (0, 0, false, false),
        (999, 3_999, false, false),
        (1_000, 0, true, false),
        (1_100, 0, true, true),
        (0, 4_000, true, false),
        (0, 4_400, true, true),
    ];
    for (delta, wal, full, used_up) in fills {
        for kind in ALL_KINDS {
            assert_eq!(
                admit(kind, delta, wal, &caps),
                expected(full, used_up, kind),
                "kind {kind:?} at delta {delta} wal {wal}"
            );
        }
    }
}

#[test]
fn over_soft_table() {
    let caps: Caps = Caps {
        delta_soft: 500,
        delta_hard: 1_000,
        wal_soft: 2_000,
        wal_hard: 4_000,
        reserve_fraction: 0.1,
        retry_after_seconds: 7,
    };
    assert!(!over_soft(499, 1_999, &caps));
    assert!(over_soft(500, 0, &caps));
    assert!(over_soft(0, 2_000, &caps));
}

#[test]
fn every_request_has_a_kind() {
    let id: ChannelId = ChannelId(1);
    let update_tier: UpdateTierArgs = UpdateTierArgs {
        id,
        expected: None,
        new_count: None,
        next_full: None,
        tier: 0,
        interval: 60,
        missing_base: 60,
        catch_all_tier: 0,
        catch_all_interval: 60,
        unpublished_retries: 3,
        topic: false,
        with_progress: false,
    };
    let cases: Vec<(Request, CommandKind)> = vec![
        (enqueue_new(1), CommandKind::NewWork),
        (
            Request::Promote {
                id,
                tier: 0,
                fields: Vec::new(),
            },
            CommandKind::NewWork,
        ),
        (
            Request::Pop {
                n: 1,
                tiers: vec![0],
            },
            CommandKind::Pop,
        ),
        (Request::Release { id, token: 1, delay_seconds: 0 }, CommandKind::Finish),
        (Request::Touch { id, token: 1 }, CommandKind::Finish),
        (Request::GetMeta { id }, CommandKind::Read),
        (
            Request::SetMeta {
                id,
                fields: Vec::new(),
            },
            CommandKind::Finish,
        ),
        (
            Request::DelMeta {
                id,
                fields: Vec::new(),
            },
            CommandKind::Finish,
        ),
        (Request::GetState { id }, CommandKind::Read),
        (
            Request::MGetMeta {
                fields: Vec::new(),
                ids: Vec::new(),
            },
            CommandKind::Read,
        ),
        (Request::Counts, CommandKind::Read),
        (Request::Info, CommandKind::Read),
        (Request::SchedStats, CommandKind::Read),
        (Request::UpdateTier(update_tier), CommandKind::Finish),
        (
            Request::Progress {
                id,
                existing: false,
            },
            CommandKind::Finish,
        ),
        (
            Request::RetryMissing {
                id,
                now: NOW,
                missing_base: 60,
                catch_all_tier: 0,
                catch_all_interval: 60,
                unpublished_retries: 3,
            },
            CommandKind::Finish,
        ),
        (Request::Backoff { id, seconds: 60 }, CommandKind::Finish),
        (
            Request::Mark {
                id,
                state: State::Scheduled,
                note: None,
                last_error: None,
                extras: Vec::new(),
            },
            CommandKind::Finish,
        ),
        (
            Request::Unmark {
                id,
                score: None,
                tier: None,
            },
            CommandKind::Finish,
        ),
        (
            Request::Force {
                id,
                mode: ForceMode::Default,
                source: ForceSource::Unknown,
            },
            CommandKind::NewWork,
        ),
        (Request::ClearForce { id }, CommandKind::Finish),
        (
            Request::MarkPartial {
                id,
                last_error: None,
                retry_seconds: 60,
                max_retries: 3,
                expected: None,
            },
            CommandKind::Finish,
        ),
        (
            Request::MarkSoft {
                id,
                last_error: None,
                hard_threshold: 3,
                retry_seconds: 60,
            },
            CommandKind::Finish,
        ),
        (Request::ReapSoft, CommandKind::Finish),
        (
            Request::NotFoundConfirmed {
                id,
                last_error: None,
                threshold: 3,
                retry_seconds: 60,
            },
            CommandKind::Finish,
        ),
        (
            Request::UpdateParked {
                id,
                state: State::Scheduled,
                extras: Vec::new(),
            },
            CommandKind::Finish,
        ),
    ];
    assert_eq!(cases.len(), 26, "every Request variant is covered");
    for (req, want) in cases {
        assert_eq!(req.kind(), want, "wrong kind for {req:?}");
    }
}
