#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use backlog_core::resp::Value;

    use crate::backpressure::Caps;
    use crate::commands::{EnqueueMode, Request, SourceSpec};
    use crate::import::IMPORT_DIR;
    use crate::owner::{Owner, OwnerConfig};
    use crate::store::StoreConfig;

    const NOW: u32 = 1_700_000_000;

    fn store_config(tiers: u8) -> StoreConfig {
        StoreConfig {
            tiers: usize::from(tiers),
            ..StoreConfig::default()
        }
    }

    fn open(dir: &Path) -> Owner {
        Owner::open(
            dir,
            &store_config(2),
            OwnerConfig {
                tiers: 2,
                lease_seconds: 60,
                caps: Caps::default(),
            },
            NOW,
        )
        .unwrap()
    }

    fn id(n: u128) -> String {
        crate::id::ChannelId(n).to_string()
    }

    fn row(
        id: &str,
        state: &str,
        tier: u8,
        due: Option<u32>,
        fields: &str,
        blobs: &str,
    ) -> String {
        let due: String = match due {
            Some(due) => due.to_string(),
            None => "null".to_string(),
        };
        format!(
            "{{\"id\":\"{id}\",\"state\":\"{state}\",\"tier\":{tier},\
             \"due\":{due},\"fields\":{fields},\"blobs\":{blobs}}}"
        )
    }

    fn begin(owner: &mut Owner) -> Value {
        owner.handle(Request::ImportBegin, NOW)
    }

    fn batch(owner: &mut Owner, rows: &[String]) -> Value {
        owner.handle(
            Request::ImportBatch {
                rows: rows.to_vec(),
            },
            NOW,
        )
    }

    fn end(owner: &mut Owner) -> Value {
        owner.handle(Request::ImportEnd, NOW)
    }

    fn map_int(value: &Value, key: &str) -> Option<i64> {
        let Value::Map(pairs) = value else {
            return None;
        };
        for (name, number) in pairs {
            let Value::Bulk(Some(name)) = name else {
                continue;
            };
            if name == key.as_bytes()
                && let Value::Int(number) = number
            {
                return Some(*number);
            }
        }
        None
    }

    fn sample_rows() -> Vec<String> {
        vec![
            row(
                &id(1),
                "scheduled",
                0,
                Some(10),
                "{\"parked_subscriber_count\":\"5\"}",
                "{\"note\":\"one\"}",
            ),
            row(&id(2), "not_found", 1, None, "{}", "{}"),
            row(
                &id(3),
                "scheduled",
                0,
                Some(20),
                "{\"successful_scrapes\":\"2\"}",
                "{\"handle\":\"three\"}",
            ),
            row(&id(4), "no_videos", 1, None, "{}", "{}"),
            row(&id(5), "scheduled", 1, Some(30), "{}", "{}"),
            row(&id(6), "topic", 0, None, "{}", "{}"),
        ]
    }

    fn run_import(dir: &Path, batches: &[&[usize]], rows: &[String]) {
        let mut owner: Owner = open(dir);
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        for indices in batches {
            let batch_rows: Vec<String> =
                indices.iter().map(|i| rows[*i].clone()).collect();
            let reply: Value = batch(&mut owner, &batch_rows);
            assert!(matches!(reply, Value::Int(_)), "{reply:?}");
        }
        let reply: Value = end(&mut owner);
        assert!(matches!(reply, Value::Map(_)), "{reply:?}");
    }

    fn files(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
        fn walk(root: &Path, at: &Path, out: &mut Vec<(PathBuf, Vec<u8>)>) {
            let mut entries: Vec<PathBuf> = fs::read_dir(at)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .collect();
            entries.sort();
            for path in entries {
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    let rel: PathBuf =
                        path.strip_prefix(root).unwrap().to_path_buf();
                    out.push((rel, fs::read(&path).unwrap()));
                }
            }
        }
        let mut out: Vec<(PathBuf, Vec<u8>)> = Vec::new();
        walk(dir, dir, &mut out);
        out
    }

    #[test]
    fn import_is_deterministic() {
        let a: tempfile::TempDir = tempfile::tempdir().unwrap();
        let b: tempfile::TempDir = tempfile::tempdir().unwrap();
        let rows: Vec<String> = sample_rows();
        let all: Vec<usize> = (0..rows.len()).collect();
        run_import(a.path(), &[&all], &rows);
        run_import(b.path(), &[&[5, 3], &[1, 0, 4, 2]], &rows);
        let left: Vec<(PathBuf, Vec<u8>)> = files(a.path());
        let right: Vec<(PathBuf, Vec<u8>)> = files(b.path());
        assert_eq!(
            left.iter()
                .map(|(path, _)| path.clone())
                .collect::<Vec<_>>(),
            right
                .iter()
                .map(|(path, _)| path.clone())
                .collect::<Vec<_>>()
        );
        for ((path, one), (_, two)) in left.iter().zip(&right) {
            if path.file_name().is_some_and(|name| name == "MANIFEST") {
                continue;
            }
            assert_eq!(one, two, "{} differs", path.display());
        }
        assert!(!a.path().join(IMPORT_DIR).exists());
    }

    #[test]
    fn import_refused_when_not_empty() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        let reply: Value = owner.handle(
            Request::Enqueue {
                id: crate::id::ChannelId(1),
                mode: EnqueueMode::Scheduled,
                source: SourceSpec::Label("test".to_string()),
                priority: false,
                tier: 0,
            },
            NOW,
        );
        assert_eq!(reply, Value::Int(1));
        let reply: Value = begin(&mut owner);
        assert!(
            matches!(&reply, Value::Error(text)
                if text.contains("store not empty")),
            "{reply:?}"
        );
    }

    #[test]
    fn import_counts_reply() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> = vec![
            row(&id(1), "scheduled", 0, Some(10), "{}", "{}"),
            row(&id(2), "not_found", 1, None, "{}", "{}"),
            row(&id(3), "scheduled", 1, Some(20), "{}", "{}"),
        ];
        assert_eq!(batch(&mut owner, &rows), Value::Int(3));
        let reply: Value = end(&mut owner);
        assert_eq!(map_int(&reply, "rows"), Some(3), "{reply:?}");
        assert_eq!(map_int(&reply, "state:scheduled"), Some(2));
        assert_eq!(map_int(&reply, "state:not_found"), Some(1));
        assert_eq!(map_int(&reply, "state:topic"), Some(0));
        assert_eq!(map_int(&reply, "tier:0"), Some(1));
        assert_eq!(map_int(&reply, "tier:1"), Some(1));
    }

    /// `ABORT` drops the spool, so the export can start over without a
    /// server restart, and the store never sees the abandoned rows.
    #[test]
    fn abort_drops_the_spool_and_reopens() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> = vec![
            row(&id(1), "scheduled", 0, Some(10), "{}", "{}"),
            row(&id(2), "scheduled", 1, Some(20), "{}", "{}"),
        ];
        assert_eq!(batch(&mut owner, &rows), Value::Int(2));
        let dir: PathBuf = d.path().join(IMPORT_DIR);
        assert!(fs::read_dir(&dir).unwrap().count() > 0, "nothing spooled");
        assert_eq!(owner.handle(Request::ImportAbort, NOW), Value::Int(2));
        assert_eq!(
            fs::read_dir(&dir).map(|d| d.count()).unwrap_or(0),
            0,
            "the spool survived the abort"
        );
        assert_eq!(
            owner.handle(Request::ImportAbort, NOW),
            Value::Int(0),
            "a second abort has nothing to drop"
        );
        // A fresh import starts from zero rows.
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        assert_eq!(batch(&mut owner, &rows[..1]), Value::Int(1));
        let reply: Value = end(&mut owner);
        assert_eq!(map_int(&reply, "rows"), Some(1), "{reply:?}");
    }

    /// A run that died mid-import used to wedge the server: `BEGIN`
    /// answered "import in progress" for ever and the only way out was a
    /// restart. `ABORT` is that way out.
    #[test]
    fn abort_clears_an_import_a_dead_client_left_behind() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        assert!(owner.import_in_progress());
        // The client goes away; its import stays open.
        assert_eq!(owner.handle(Request::ImportAbort, NOW), Value::Int(0));
        assert!(!owner.import_in_progress());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
    }

    #[test]
    fn import_rejects_unknown_field() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let good: String = row(&id(1), "scheduled", 0, Some(10), "{}", "{}");
        let bad_id: String = id(2);
        let bad: String = row(
            &bad_id,
            "scheduled",
            0,
            Some(10),
            "{\"not_a_field\":\"x\"}",
            "{}",
        );
        let reply: Value = batch(&mut owner, &[good, bad]);
        let Value::Error(text) = &reply else {
            panic!("batch reply: {reply:?}");
        };
        assert!(text.contains("not_a_field"), "{text}");
        assert!(text.contains(&bad_id), "{text}");
        // No row of the batch was kept, the valid one included.
        let state = owner.import.as_ref().expect("the import is still open");
        assert_eq!(state.rows, 0);
        let reply: Value = end(&mut owner);
        assert_eq!(map_int(&reply, "rows"), Some(0), "{reply:?}");
        assert_eq!(owner.store.counts().by_state.iter().sum::<u64>(), 0);
    }

    #[test]
    fn import_duplicate_id_rejected() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> = vec![
            row(&id(1), "scheduled", 0, Some(10), "{}", "{}"),
            row(&id(1), "scheduled", 0, Some(20), "{}", "{}"),
        ];
        assert_eq!(batch(&mut owner, &rows), Value::Int(2));
        let reply: Value = end(&mut owner);
        assert!(
            matches!(&reply, Value::Error(text)
                if text.contains("duplicate id")),
            "{reply:?}"
        );
        assert_eq!(owner.store.counts().by_state.iter().sum::<u64>(), 0);
        assert!(!owner.import_in_progress());
        assert!(!d.path().join(IMPORT_DIR).exists());
    }

    #[test]
    fn import_then_pop_and_restart() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> = vec![
            row(&id(1), "scheduled", 0, Some(30), "{}", "{}"),
            row(&id(2), "scheduled", 0, Some(10), "{}", "{}"),
            row(&id(3), "scheduled", 0, Some(20), "{}", "{}"),
        ];
        assert_eq!(batch(&mut owner, &rows), Value::Int(3));
        assert!(matches!(end(&mut owner), Value::Map(_)));
        let expected: Vec<u128> = vec![2, 3, 1];
        drop(owner);
        let mut owner: Owner = open(d.path());
        assert_eq!(pop_ids(&mut owner, 3), expected);
        // Release the leases; all three are requeued and pop again.
        let tokens: Vec<(u128, u64)> = lease_tokens(&owner);
        for (raw, token) in tokens {
            let reply: Value = owner.handle(
                Request::Release {
                    id: crate::id::ChannelId(raw),
                    token,
                    delay_seconds: 0,
                },
                NOW,
            );
            assert_eq!(reply, Value::Int(1));
        }
        let after: Vec<u128> = pop_ids(&mut owner, 3);
        assert_eq!(after.len(), 3, "{after:?}");
    }

    fn pop_ids(owner: &mut Owner, n: usize) -> Vec<u128> {
        let reply: Value = owner.handle(
            Request::Pop {
                n,
                tiers: vec![0, 1],
            },
            NOW,
        );
        let Value::Array(Some(batch)) = reply else {
            panic!("pop reply: {reply:?}");
        };
        let Value::Array(Some(items)) = &batch[1] else {
            panic!("pop batch: {batch:?}");
        };
        items
            .iter()
            .map(|item| {
                let Value::Array(Some(triple)) = item else {
                    panic!("pop item: {item:?}");
                };
                let Value::Bulk(Some(id)) = &triple[0] else {
                    panic!("pop id: {item:?}");
                };
                let text: &str = std::str::from_utf8(id).unwrap();
                crate::id::ChannelId::parse(text).unwrap().0
            })
            .collect()
    }

    fn lease_tokens(owner: &Owner) -> Vec<(u128, u64)> {
        owner
            .leases
            .snapshot()
            .into_iter()
            .map(|(id, _tier, _deadline, token)| (id.0, token))
            .collect()
    }

    #[test]
    fn commands_refused_during_import() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let reply: Value = owner.handle(
            Request::Enqueue {
                id: crate::id::ChannelId(1),
                mode: EnqueueMode::Scheduled,
                source: SourceSpec::Label("test".to_string()),
                priority: false,
                tier: 0,
            },
            NOW,
        );
        assert!(
            matches!(&reply, Value::Error(text)
                if text.contains("import in progress")),
            "{reply:?}"
        );
        let get: Value = owner.handle(
            Request::GetMeta {
                id: crate::id::ChannelId(1),
            },
            NOW,
        );
        assert!(matches!(get, Value::Error(_)), "{get:?}");
        // Reads stay available.
        assert!(matches!(owner.handle(Request::Info, NOW), Value::Map(_)));
        assert!(matches!(owner.handle(Request::Counts, NOW), Value::Map(_)));
        assert!(!matches!(
            owner.handle(Request::SchedStats, NOW),
            Value::Error(_)
        ));
        assert!(matches!(end(&mut owner), Value::Map(_)));
    }

    /// Two ids whose partitions are ordered: `END` writes the first
    /// before it reads the second.
    fn ordered_ids() -> (u128, u128) {
        let part = |n: u128| crate::id::ChannelId(n).partition();
        let low: u128 = (1u128..1_000).min_by_key(|n| part(*n)).unwrap();
        let high: u128 = (1u128..1_000).max_by_key(|n| part(*n)).unwrap();
        assert!(part(low) < part(high));
        (low, high)
    }

    #[test]
    fn failed_end_leaves_store_importable() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        let (low, high) = ordered_ids();
        let due: Option<u32> = Some(NOW + 7_200);
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> = vec![
            row(&id(low), "scheduled", 0, due, "{}", "{}"),
            row(&id(high), "scheduled", 1, due, "{}", "{}"),
            row(&id(high), "scheduled", 1, due, "{}", "{}"),
        ];
        assert_eq!(batch(&mut owner, &rows), Value::Int(3));
        let reply: Value = end(&mut owner);
        assert!(
            matches!(&reply, Value::Error(t) if t.contains("duplicate")),
            "{reply:?}"
        );
        // Nothing the failed END wrote may survive: no generation file
        // and no schedule entry, so the next BEGIN is accepted.
        let written: Vec<PathBuf> = files(d.path())
            .into_iter()
            .map(|(path, _)| path)
            .filter(|path| path.to_string_lossy().ends_with(".00000001"))
            .collect();
        assert!(written.is_empty(), "{written:?}");
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        assert_eq!(batch(&mut owner, &rows[..2]), Value::Int(2));
        let reply: Value = end(&mut owner);
        assert_eq!(map_int(&reply, "state:scheduled"), Some(2), "{reply:?}");
    }

    #[test]
    fn import_rejects_due_on_unscheduled_state() {
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> =
            vec![row(&id(7), "not_found", 0, Some(10), "{}", "{}")];
        let reply: Value = batch(&mut owner, &rows);
        assert!(
            matches!(&reply, Value::Error(t)
                if t.contains("due") && t.contains(&id(7))),
            "{reply:?}"
        );
    }

    #[test]
    fn import_keeps_sync_mode_and_starts_cursor_at_first_due() {
        use crate::store::SyncMode;
        let d: tempfile::TempDir = tempfile::tempdir().unwrap();
        let mut owner: Owner = open(d.path());
        owner.store.set_sync_mode(SyncMode::Deferred);
        assert_eq!(begin(&mut owner), Value::Simple("OK".to_string()));
        let rows: Vec<String> = vec![
            row(&id(1), "scheduled", 0, Some(NOW + 7_200), "{}", "{}"),
            row(&id(2), "scheduled", 0, Some(NOW), "{}", "{}"),
        ];
        assert_eq!(batch(&mut owner, &rows), Value::Int(2));
        assert!(matches!(end(&mut owner), Value::Map(_)));
        assert_eq!(owner.store.sync_mode(), SyncMode::Deferred);
        let near: PathBuf =
            d.path().join(format!("sched/0/near.{:010}", NOW / 3_600));
        assert!(near.exists(), "cursor hour is not the first due's");
    }
}
