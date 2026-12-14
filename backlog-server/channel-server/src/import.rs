//! Bulk import of exported channel state: `CHANNEL.IMPORT.BEGIN`,
//! `CHANNEL.IMPORT.BATCH` and `CHANNEL.IMPORT.END`.
//!
//! A row is Task 26's export schema:
//!
//! ```text
//! {"id": "UC…", "state": "<state name>", "tier": <int>,
//!  "due": <int|null>,
//!  "fields": {<Record::set_field name>: "<str>", …},
//!  "blobs": {<BlobField name>: "<str>", …}}
//! ```
//!
//! `BATCH` validates every row before appending any of them and spools
//! each row, length-prefixed, to the partition's `import/p<pp>.spill`.
//! `END` sorts each partition by ID, rejects a duplicate ID, writes
//! generation 1 of every non-empty partition with [`write_generation`],
//! writes the schedule files for the queued rows, writes `MANIFEST` with
//! `imported_at = now` and reopens the store from disk, so the in-RAM
//! state and a later restart follow the same code path.
//!
//! ## Determinism
//!
//! Generation files hold records in ID order; schedule entries are
//! added in ID order with a sequence derived only from the row (`1`
//! when it has a due time, else `0`), and no timestamp is written. The
//! same rows in any batch order and any batch split therefore produce
//! byte-identical generation and schedule files; only `MANIFEST`'s
//! `imported_at` may differ.
//!
//! `END` runs on the owner task and blocks it. That is accepted for a
//! one-off migration; every other command is refused while an import is
//! open (reads stay available).

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use backlog_core::pacing::{Pacer, WritePacing};
use backlog_core::resp::Value;
use serde_json::Map;
use serde_json::Value as JsonValue;

use crate::base::write_generation;
use crate::blobs::{BlobField, Blobs};
use crate::commands::{error_reply, int_value, meta_key, ok_reply};
use crate::id::{ChannelId, PARTITIONS};
use crate::manifest::{self, Manifest, PartitionRef};
use crate::owner::Owner;
use crate::record::{Flags, RECORD_LEN, Record, State};
use crate::schedule::{Schedule, ScheduleConfig};
use crate::store::GENERATION_FILES;

/// The import spool under a data directory.
pub const IMPORT_DIR: &str = "import";

/// An import in progress: one append handle per partition and the rows
/// accepted so far.
pub struct ImportState {
    /// `import/p<pp>.spill`, indexed by partition.
    pub spill: Vec<File>,
    /// Rows accepted so far over every batch.
    pub rows: u64,
    /// The earliest non-zero `due` accepted so far. `END` starts the
    /// schedule's cursor at its hour, so the files depend only on the
    /// rows and the first pop does not walk empty hours from 1970.
    pub min_due: Option<u32>,
}

/// One validated row, ready to spool.
struct PreparedRow {
    id: ChannelId,
    rec: Record,
    blobs: Blobs,
    due: Option<u32>,
}

/// Start an import. A leftover spool from a crash is deleted first.
pub(crate) fn begin(owner: &mut Owner) -> Value {
    if owner.import_in_progress() {
        return error_reply("import in progress");
    }
    if owner.snapshot_slot_taken() {
        return error_reply("snapshot in progress");
    }
    if !owner.import_ready() {
        return error_reply("store not empty");
    }
    let dir: PathBuf = owner.store.dir().join(IMPORT_DIR);
    if let Err(err) = reset_dir(&dir) {
        return error_reply(format!("import directory: {err}"));
    }
    let spill: Vec<File> = match open_spills(&dir) {
        Ok(spill) => spill,
        Err(err) => {
            let _ = fs::remove_dir_all(&dir);
            return error_reply(format!("import directory: {err}"));
        }
    };
    owner.set_import(ImportState {
        spill,
        rows: 0,
        min_due: None,
    });
    ok_reply()
}

/// Abandon an import: close the spool and delete it, returning the
/// number of rows that were dropped. Nothing reached the store, so this
/// costs only the export being fed; a client whose connection died can
/// start over without a server restart.
pub(crate) fn abort(owner: &mut Owner) -> Value {
    let discarded: u64 = owner.take_import().map_or(0, |state| state.rows);
    let dir: PathBuf = owner.store.dir().join(IMPORT_DIR);
    if let Err(err) = reset_dir(&dir) {
        return error_reply(format!("import directory: {err}"));
    }
    Value::Int(i64::try_from(discarded).unwrap_or(i64::MAX))
}

/// Validate and spool one batch. No row of a rejected batch is kept.
pub(crate) fn batch(owner: &mut Owner, rows: &[String], tiers: u8) -> Value {
    let Some(state) = owner.import_mut() else {
        return error_reply("no import in progress");
    };
    let mut prepared: Vec<PreparedRow> = Vec::with_capacity(rows.len());
    for text in rows {
        match parse_row(text, tiers) {
            Ok(row) => prepared.push(row),
            Err(message) => return error_reply(message),
        }
    }
    for row in &prepared {
        let bytes: Vec<u8> = encode_row(row);
        let partition: usize = usize::from(row.id.partition());
        if let Err(err) = state.spill[partition].write_all(&bytes) {
            return error_reply(format!("import write failed: {err}"));
        }
    }
    state.rows = state.rows.saturating_add(prepared.len() as u64);
    for due in prepared.iter().filter_map(|row| row.due) {
        if due != 0 {
            state.min_due = Some(state.min_due.map_or(due, |m| m.min(due)));
        }
    }
    Value::Int(i64::try_from(state.rows).unwrap_or(i64::MAX))
}

/// Publish the spool: sort, check duplicates, write generation 1 and
/// the schedule, write `MANIFEST`, reopen the owner and reply with the
/// per-state and per-tier counts.
pub(crate) fn end(owner: &mut Owner, now: u32) -> Value {
    let Some(state) = owner.take_import() else {
        return error_reply("no import in progress");
    };
    let min_due: Option<u32> = state.min_due;
    drop(state);
    let dir: PathBuf = owner.store.dir().to_path_buf();
    let spool: PathBuf = dir.join(IMPORT_DIR);
    if !owner.import_ready() {
        let _ = fs::remove_dir_all(&spool);
        return error_reply("store not empty");
    }
    let result: Result<u64, String> =
        publish(owner, &spool, &dir, now, min_due);
    let _ = fs::remove_dir_all(&spool);
    // Reopen either way: after a success RAM must follow the published
    // files; after a failure `cleanup` removed every file the import
    // wrote, and the reopen drops schedule handles into deleted files.
    if let Err(err) = owner.reopen(now) {
        return error_reply(format!("reopen after import failed: {err}"));
    }
    match result {
        Ok(rows) => counts_reply(owner, rows),
        Err(err) => error_reply(err),
    }
}

/// Write generation 1 and the schedule one partition at a time, so
/// peak memory is one partition's rows, then the manifest last: until
/// it is written, a crash leaves an empty store (`Store::open` deletes
/// unpublished generations).
fn publish(
    owner: &mut Owner,
    spool: &Path,
    dir: &Path,
    now: u32,
    min_due: Option<u32>,
) -> Result<u64, String> {
    let last_lsn: u64 = owner.store.next_lsn().saturating_sub(1);
    let pacer: Arc<Pacer> = Pacer::new(WritePacing::default());
    let tiers: u8 = owner.config().tiers;
    let schedule_config: ScheduleConfig = ScheduleConfig {
        tiers,
        ..ScheduleConfig::default()
    };
    let start: u32 = min_due.unwrap_or(now);
    let mut schedule: Schedule =
        Schedule::open(dir, &[], schedule_config, start)
            .map_err(|err| format!("opening the import schedule: {err}"))?;
    let mut due_index: Schedule = Schedule::open(
        dir,
        &[],
        ScheduleConfig {
            tiers: 1,
            near_prefix: "due",
            ..ScheduleConfig::default()
        },
        start,
    )
    .map_err(|err| format!("opening the import due index: {err}"))?;
    let mut written: Vec<u8> = Vec::new();
    let mut total: u64 = 0;
    for partition in 0..PARTITIONS {
        let p: u8 = u8::try_from(partition).expect("a partition number fits");
        let outcome: Result<u64, String> = publish_partition(
            dir,
            spool,
            p,
            last_lsn,
            &pacer,
            &mut schedule,
            &mut due_index,
        );
        match outcome {
            Ok(0) => {}
            Ok(rows) => {
                written.push(p);
                total += rows;
            }
            Err(err) => {
                cleanup(dir, &written);
                return Err(err);
            }
        }
    }
    let mut live = |_: ChannelId, _: u8, _: u32, _: u32| true;
    let leased = |_: ChannelId| false;
    let cursors = match schedule.checkpoint(&mut live, &leased) {
        Ok(cursors) => cursors,
        Err(err) => {
            cleanup(dir, &written);
            return Err(format!("rewriting the import schedule: {err}"));
        }
    };
    drop(schedule);
    let due_cursors = match due_index.checkpoint(&mut live, &leased) {
        Ok(cursors) => cursors,
        Err(err) => {
            cleanup(dir, &written);
            return Err(format!("rewriting the import due index: {err}"));
        }
    };
    drop(due_index);
    let mut manifest: Manifest = Manifest::empty(usize::from(tiers));
    for p in &written {
        manifest.partitions[usize::from(*p)] = PartitionRef {
            generation: 1,
            wal_cut: last_lsn,
        };
    }
    manifest.tiers = cursors;
    manifest.due = due_cursors.into_iter().next().unwrap_or_default();
    manifest.wal_start = last_lsn.saturating_add(1);
    manifest.sched_lsn = last_lsn;
    manifest.imported_at = Some(now);
    if let Err(err) = manifest::write(dir, &manifest) {
        cleanup(dir, &written);
        return Err(format!("writing the import manifest: {err}"));
    }
    Ok(total)
}

/// Read, sort and check one partition's spool, write its generation 1
/// and add its queued rows to the schedule. Returns the row count.
fn publish_partition(
    dir: &Path,
    spool: &Path,
    p: u8,
    last_lsn: u64,
    pacer: &Arc<Pacer>,
    schedule: &mut Schedule,
    due_index: &mut Schedule,
) -> Result<u64, String> {
    let mut rows: Vec<PreparedRow> = read_spill(&spill_path(spool, p))
        .map_err(|err| format!("reading the import spool: {err}"))?;
    if rows.is_empty() {
        return Ok(0);
    }
    rows.sort_by_key(|row| row.id);
    for pair in rows.windows(2) {
        if pair[0].id == pair[1].id {
            return Err(format!("duplicate id {}", pair[0].id));
        }
    }
    let items = rows.iter().map(|row| {
        let blobs: Option<Blobs> =
            (!row.blobs.is_empty()).then(|| row.blobs.clone());
        (row.id, row.rec, blobs)
    });
    write_generation(dir, p, 1, last_lsn, items, pacer)
        .map_err(|err| format!("writing partition {p}: {err}"))?;
    for row in &rows {
        if let Some(due) = row.due
            && let Err(err) =
                schedule.add(row.rec.tier, row.id, due, row.rec.sched_seq, 0)
        {
            remove_partition(dir, p);
            return Err(format!("writing the import schedule: {err}"));
        }
        if row.rec.state == State::SoftUnavailable && row.rec.next_retry > 0
            && let Err(err) = due_index.add(
                0,
                row.id,
                row.rec.next_retry,
                0,
                0,
            )
        {
            remove_partition(dir, p);
            return Err(format!("writing the import due index: {err}"));
        }
    }
    Ok(rows.len() as u64)
}

/// Undo a failed `END`: the generation files written so far and every
/// schedule file (the store was empty, so all of `sched/` is the
/// import's).
fn cleanup(dir: &Path, written: &[u8]) {
    for p in written {
        remove_partition(dir, *p);
    }
    let _ = fs::remove_dir_all(dir.join("sched"));
    let _ = fs::remove_dir_all(dir.join("due"));
}

fn remove_partition(dir: &Path, p: u8) {
    let part: PathBuf = dir.join(format!("p{p:02x}"));
    for stem in GENERATION_FILES {
        let _ = fs::remove_file(part.join(format!("{stem}.00000001")));
    }
}

/// The per-state and per-tier counts reply. "rows" is the import total;
/// `state:<name>` counts every record; `tier:<n>` counts queued
/// channels (due, no lease).
fn counts_reply(owner: &Owner, rows: u64) -> Value {
    let counts = owner.store.counts();
    let tiers: usize = usize::from(owner.config().tiers);
    let mut pairs: Vec<(Value, Value)> =
        Vec::with_capacity(1 + State::STATES.len() + tiers);
    pairs.push((meta_key("rows"), int_value(rows)));
    for state in State::STATES {
        let count: u64 = counts.by_state[state as usize];
        pairs.push((
            meta_key(&format!("state:{}", state.name())),
            int_value(count),
        ));
    }
    for tier in 0..tiers {
        let queued: u64 = counts.due_by_tier.get(tier).copied().unwrap_or(0);
        pairs.push((meta_key(&format!("tier:{tier}")), int_value(queued)));
    }
    Value::Map(pairs)
}

/// Parse and validate one row. Every error names the offending field
/// and the row's ID where it has one.
fn parse_row(text: &str, tiers: u8) -> Result<PreparedRow, String> {
    let value: JsonValue = serde_json::from_str(text)
        .map_err(|err| format!("bad row JSON: {err}"))?;
    let JsonValue::Object(map) = value else {
        return Err("row is not a JSON object".to_string());
    };
    let id: ChannelId = parse_id(&map)?;
    let state: State = parse_state(&map, id)?;
    let tier: u8 = parse_tier(&map, id, tiers)?;
    let due: Option<u32> = parse_due(&map, id)?;
    if due.is_some() && state != State::Scheduled {
        return Err(format!(
            "due for {id} needs state scheduled, not {}",
            state.name()
        ));
    }
    let mut rec: Record = Record {
        state,
        tier,
        ..Record::default()
    };
    if let Some(fields) = map.get("fields") {
        let JsonValue::Object(fields) = fields else {
            return Err(format!("fields for {id} is not an object"));
        };
        for (name, value) in fields {
            let Some(text) = value.as_str() else {
                return Err(format!("field {name} for {id} is not a string"));
            };
            if let Err(err) = rec.set_field(name, text) {
                return Err(format!("field {name} for {id}: {err}"));
            }
        }
    }
    let mut blobs: Blobs = Blobs::new();
    if let Some(entries) = map.get("blobs") {
        let JsonValue::Object(entries) = entries else {
            return Err(format!("blobs for {id} is not an object"));
        };
        for (name, value) in entries {
            let Some(field) = BlobField::from_name(name) else {
                return Err(format!("unknown blob field {name} for {id}"));
            };
            let Some(text) = value.as_str() else {
                return Err(format!(
                    "blob field {name} for {id} is not a string"
                ));
            };
            if let Err(err) = blobs.set(field, text) {
                return Err(format!("blob field {name} for {id}: {err}"));
            }
        }
    }
    rec.state = state;
    match due {
        Some(due) => {
            rec.next_due = due;
            rec.flags.insert(Flags::HAS_NEXT_DUE);
            rec.sched_seq = 1;
        }
        None => {
            rec.next_due = 0;
            rec.flags.remove(Flags::HAS_NEXT_DUE);
            rec.sched_seq = 0;
        }
    }
    Ok(PreparedRow {
        id,
        rec,
        blobs,
        due,
    })
}

fn parse_id(map: &Map<String, JsonValue>) -> Result<ChannelId, String> {
    let Some(value) = map.get("id") else {
        return Err("row has no id".to_string());
    };
    let Some(text) = value.as_str() else {
        return Err("row id is not a string".to_string());
    };
    ChannelId::parse(text).map_err(|err| format!("bad id {text:?}: {err}"))
}

fn parse_state(
    map: &Map<String, JsonValue>,
    id: ChannelId,
) -> Result<State, String> {
    let Some(value) = map.get("state") else {
        return Err(format!("row {id} has no state"));
    };
    let Some(text) = value.as_str() else {
        return Err(format!("state for {id} is not a string"));
    };
    State::from_name(text)
        .ok_or_else(|| format!("unknown state {text:?} for {id}"))
}

fn parse_tier(
    map: &Map<String, JsonValue>,
    id: ChannelId,
    tiers: u8,
) -> Result<u8, String> {
    let Some(value) = map.get("tier") else {
        return Err(format!("row {id} has no tier"));
    };
    let Some(number) = value.as_u64() else {
        return Err(format!("tier for {id} is not an integer"));
    };
    let tier: u8 = u8::try_from(number)
        .map_err(|_| format!("tier {number} out of range for {id}"))?;
    if tier >= tiers {
        return Err(format!(
            "tier {tier} out of range for {id}: {tiers} tiers"
        ));
    }
    Ok(tier)
}

fn parse_due(
    map: &Map<String, JsonValue>,
    id: ChannelId,
) -> Result<Option<u32>, String> {
    match map.get("due") {
        None | Some(JsonValue::Null) => Ok(None),
        Some(value) => {
            let Some(number) = value.as_u64() else {
                return Err(format!("due for {id} is not an integer"));
            };
            let due: u32 = u32::try_from(number)
                .map_err(|_| format!("due {number} out of range for {id}"))?;
            Ok(Some(due))
        }
    }
}

/// `[len u32][id u128][tier u8][due present u8][due u32][record]
/// [blobs len u32][blobs]`.
fn encode_row(row: &PreparedRow) -> Vec<u8> {
    let blobs: Vec<u8> = row.blobs.encode();
    let len: usize = 16 + 1 + 1 + 4 + RECORD_LEN + 4 + blobs.len();
    let mut out: Vec<u8> = Vec::with_capacity(4 + len);
    out.extend_from_slice(&(len as u32).to_le_bytes());
    out.extend_from_slice(&row.id.0.to_le_bytes());
    out.push(row.rec.tier);
    match row.due {
        Some(due) => {
            out.push(1);
            out.extend_from_slice(&due.to_le_bytes());
        }
        None => {
            out.push(0);
            out.extend_from_slice(&0u32.to_le_bytes());
        }
    }
    out.extend_from_slice(&row.rec.encode());
    out.extend_from_slice(&(blobs.len() as u32).to_le_bytes());
    out.extend_from_slice(&blobs);
    out
}

/// Read and decode one partition's spool. A missing file is empty.
fn read_spill(path: &Path) -> io::Result<Vec<PreparedRow>> {
    let bytes: Vec<u8> = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    let mut rows: Vec<PreparedRow> = Vec::new();
    let mut at: usize = 0;
    while at < bytes.len() {
        let len: usize = read_u32(&bytes, at)? as usize;
        at += 4;
        let body: &[u8] = bytes.get(at..at + len).ok_or_else(truncated)?;
        at += len;
        rows.push(decode_row(body)?);
    }
    Ok(rows)
}

fn decode_row(body: &[u8]) -> io::Result<PreparedRow> {
    let id: u128 = read_u128(body, 0)?;
    let tier: u8 = *body.get(16).ok_or_else(truncated)?;
    let has_due: u8 = *body.get(17).ok_or_else(truncated)?;
    let due: u32 = read_u32(body, 18)?;
    let rec_start: usize = 22;
    let rec_end: usize = rec_start + RECORD_LEN;
    let rec_bytes: &[u8] =
        body.get(rec_start..rec_end).ok_or_else(truncated)?;
    let mut rec: Record = Record::decode(rec_bytes);
    rec.tier = tier;
    let blobs_len: usize = read_u32(body, rec_end)? as usize;
    let blobs_start: usize = rec_end + 4;
    let blobs_bytes: &[u8] = body
        .get(blobs_start..blobs_start + blobs_len)
        .ok_or_else(truncated)?;
    let blobs: Blobs = Blobs::decode(blobs_bytes).map_err(|err| {
        io::Error::new(io::ErrorKind::InvalidData, err.to_string())
    })?;
    Ok(PreparedRow {
        id: ChannelId(id),
        rec,
        blobs,
        due: (has_due == 1).then_some(due),
    })
}

fn read_u32(bytes: &[u8], at: usize) -> io::Result<u32> {
    let slice: &[u8] = bytes.get(at..at + 4).ok_or_else(truncated)?;
    Ok(u32::from_le_bytes(slice.try_into().expect("four bytes")))
}

fn read_u128(bytes: &[u8], at: usize) -> io::Result<u128> {
    let slice: &[u8] = bytes.get(at..at + 16).ok_or_else(truncated)?;
    Ok(u128::from_le_bytes(slice.try_into().expect("16 bytes")))
}

fn truncated() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "truncated import spool")
}

fn spill_path(dir: &Path, p: u8) -> PathBuf {
    dir.join(format!("p{p:02x}.spill"))
}

fn reset_dir(dir: &Path) -> io::Result<()> {
    match fs::remove_dir_all(dir) {
        Ok(()) => {}
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    fs::create_dir_all(dir)
}

fn open_spills(dir: &Path) -> io::Result<Vec<File>> {
    let mut files: Vec<File> = Vec::with_capacity(PARTITIONS);
    for partition in 0..PARTITIONS {
        let p: u8 = u8::try_from(partition).expect("a partition fits");
        files.push(File::create(spill_path(dir, p))?);
    }
    Ok(files)
}

#[cfg(test)]
#[path = "import_tests.rs"]
mod import_tests;
