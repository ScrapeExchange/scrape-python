# Migrate channel-state-server from /mnt/backlog to /mnt/db

> **For Hermes:** ops rollout on hws (192.168.1.18). Not a feature: two repo
> changes (a backup-script fix and this document) plus host steps. Every
> command runs on hws as `steven`, with `sudo` where marked.

**Goal:** move the channel state server's data directory off the full
`/mnt/backlog` LV onto the new, empty XFS disk mounted at `/mnt/db`, without
losing queued/scraped channel state.

**Architecture:** the server keeps its whole store (`MANIFEST`, `p00`..`pff`,
`sched/`, `due/`, `wal/`, `snapshots/`) in one host directory, bind-mounted at
`/data`. Migration is: prepare the new directory, warm-copy while the server
runs, stop the server so it writes a clean final checkpoint, finish the copy,
switch `CHANNEL_DATA_DIR_HOST` in `.env`, start the container again. No code
path knows the host path, so nothing but that one setting changes.

**Tech stack:** Docker Compose (`scrape-python` project, profile `backlog`),
ext4 -> XFS, rsync, RESP ops commands (`CHANNEL.INFO`, `CHANNEL.COUNTS`).

---

## Why now (measured 2026-12-12 ~09:47 UTC)

`/dev/mapper/data-backlog` (ext4, 118 G) is 96 % full. The youtube:video
backlog queue's compaction (generation 544) must write ~31 GB of new base
before it can unlink generation 543 (~31 GB), so it fails with ENOSPC and
retries; every other writer on that LV, including the channel server's
periodic checkpoint, fails with it (`checkpoint failed: No space left on
device (os error 28)` at 02:54 and 09:30-09:32).

    /mnt/backlog/channel        21.6 GiB, 12,550 files, 267 dirs
    /mnt/backlog/youtube_video  57 G   (generation 543 base = 31 GB live,
                                        generation 544 being written now)
    /mnt/backlog/dryrun         26 G   (stale channel-store copy, Dec 9)
    /mnt/db                      3 T xfs, 2.9 T free, empty, on nvme1n1

Baseline to reproduce after cutover (`CHANNEL.INFO`):

    imported_at   1796948408
    records       113334246
    tiers         6
    queued        70841442
    leased        5470          (moves with traffic, not a check)
    delta_bytes   933560125
    delta_cap     2147483648
    wal_bytes     2219324010
    wal_cap       4294967296

`CHANNEL.COUNTS` is cheap and works too. **Do not use `CHANNEL.SCHEDSTATS`**:
it scans the whole schedule and did not return within 90 s on this store.

## Discovered blocker: the channel backup has never run

`/home/steven/backlog-backup.log` ends every night with:

    2026-12-12T03:41:31Z channel snapshot failed: (error) NOAUTH
    Authentication required.

The video backup works (it passes `-e REDISCLI_AUTH` into the container);
the channel block does not, because:

- `files/backlog-backup.sh:142` defaults `CHANNEL_REDIS_CLI` to
  `docker exec channel-server redis-cli` with no `-e REDISCLI_AUTH`, so the
  password prefix on line 146 is set on the host `docker exec` process and
  never reaches `redis-cli` inside the container;
- `CHANNEL_PASSWORD` is unset everywhere in the repo and on hws; the real
  secret is `CHANNEL_SERVER_PASSWORD` in `.env` (the video block reads
  `BACKLOG_PASSWORD`, which does exist).

Consequence for this plan: **there is no channel-state backup to roll back
to** until Task 2 lands. The old directory therefore stays until the fixed
script has produced one verified backup (Task 9).

## Constraints and decisions

- **Do not grow `data-backlog`.** The VG's ~107 G free space is reserved for
  Mongo LVM snapshots (`/etc/scrape/backup.env`, `LVM_SNAP_SIZE=100G`).
  Moving the channel store off the LV is the fix, not `lvextend`.
- **Destination path:** `/mnt/db/channel` (mirrors the old name).
- **Ownership must be `1002:1002`** (`scrape:backlog`): the container runs
  `user: "1002:1002"`.
- **`.env` is the only setting that changes** (`CHANNEL_DATA_DIR_HOST`).
  `CHANNEL_SERVER_DATA_DIR=/data` and the bind target stay as they are.
  On hws the checkout is `d42829c` (before the env-layering commits), so the
  key lives in `/home/steven/src/scrape-python/.env`. If the host has since
  pulled #123/#124, set it in `.env.host` instead: `env_split.py` lists
  `CHANNEL_DATA_DIR_HOST` in `HOST_KEY_EXACT`.
- **The nightly backup follows automatically** once fixed: the script loads
  the same env layers and uses `CHANNEL_DATA_DIR_HOST` for the
  `CHANNEL.SNAPSHOT` copy.
- **Keep the container's image and command unchanged** (`--pull never`,
  `--no-deps`).
- **Space for the stuck youtube compaction** comes from removing the stale
  `dryrun` copy (Task 1). The old channel directory is freed only later.
- **Never point `CHANNEL_BACKUP_TARGET` at `BACKLOG_BACKUP_TARGET`**: both
  blocks `rsync --delete` into `$target/<today>/`, so a shared target lets
  the channel copy delete the video backup. Production keeps them apart.

Expected downtime: the stop (final checkpoint, waits for an in-flight merge,
grace 15 min) plus a delta rsync. Budget 3-5 min, worst case 15 min.

---

## Task 1: Reclaim the stale dryrun copy (unblocks youtube compaction)

**Objective:** give the LV ~26 G of headroom before anything else moves, so
the youtube:video compaction can finish while the migration runs.

**Pre-check (must be empty of surprises):**

```bash
sudo du -sh /mnt/backlog/dryrun
sudo findmnt /mnt/backlog/dryrun          # expect: "not a mountpoint"
docker ps -a --format '{{.Names}}\t{{.Mounts}}' | grep dryrun   # no rows
sudo ls -la /mnt/backlog/dryrun /mnt/backlog/dryrun/channel-server | head
```

Expected: 26 G; no container mounts it; contents from 2026-12-09.
**This is a delete. Get Steven's explicit yes first.**

```bash
sudo rm -rf /mnt/backlog/dryrun
df -h /mnt/backlog          # expect Avail ~30 G
```

Then confirm the compaction recovers:

```bash
docker logs backlog-server --since 10m 2>&1 | grep -E "compaction"
```

Expected: the earlier `compaction failed`/`compaction started` pair, then no
further `os error 28`, and eventually `ids.00000543` gone from
`/mnt/backlog/youtube_video/base` (generation 544 published).

Done 2026-12-12 09:52 UTC: 26 G removed, LV went 96 % -> 62 % (44 G free),
last ENOSPC anywhere was 09:51:44, `ids.00000543` still live while the
restarted attempt writes `ids.00000544.tmp` (~1 GB/min, needs ~31 GB, so it
fits with ~12 G to spare at peak). Side finding: the `tiktok:video`
checkpoint and the channel server's lease expiry were also failing with
ENOSPC, so this one delete cleared three symptoms, not one.

## Task 2: Fix the channel backup auth (code, test-first)

**Objective:** make `CHANNEL.SNAPSHOT` authenticate, so the migration has a
real rollback and later nights have a backup at all.

**Files:**
- Modify: `files/backlog-backup.sh:124` (header), `:130` (header),
  `:141-147` (the channel block)
- Test: `tests/unit/test_backlog_backup_script.py`

**Step 1: extend the fake `docker` to answer `CHANNEL.SNAPSHOT`**

In `FAKE_DOCKER`, after the `BACKLOG.SNAPSHOT` branch:

```bash
if [[ "$*" == *"CHANNEL.SNAPSHOT"* ]]; then
    mkdir -p "$FAKE_HOST_DATA/snapshots/channel-1/gen"
    echo channel > "$FAKE_HOST_DATA/snapshots/channel-1/gen/base"
    echo '"/data/snapshots/channel-1"'
    exit 0
fi
```

**Step 2: let `_run` take overrides**

```python
    def _run(self, **extra: str) -> subprocess.CompletedProcess[str]:
```

and merge `extra` into `env` after the existing keys.

**Step 3: write the failing test**

```python
    def test_channel_snapshot_passes_the_password(self) -> None:
        '''The channel block passes REDISCLI_AUTH into the container.'''
        target: Path = self.tmp / 'channel-backups'
        result: subprocess.CompletedProcess[str] = self._run(
            CHANNEL_BACKUP_TARGET=str(target),
            CHANNEL_DATA_DIR_HOST=str(self.host_data),
            CHANNEL_SERVER_PASSWORD='secret-for-test',
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        log: str = self.log.read_text()
        self.assertIn(
            'exec -e REDISCLI_AUTH channel-server redis-cli', log,
        )
        self.assertIn('auth=secret-for-test', log)
        today: str = datetime.datetime.now(
            datetime.timezone.utc).strftime('%Y-%m-%d')
        self.assertEqual(
            (target / today / 'gen' / 'base').read_text(), 'channel\n',
        )
```

Add `import datetime` at the top of the test module.

**Step 4: run it, expect failure**

```bash
uv run python -m unittest tests.unit.test_backlog_backup_script -v
```

Expected: FAIL — the logged channel line is
`docker exec channel-server redis-cli` with no `auth=` line after it (the
video line has both). Full assertion message from the current script:

    AssertionError: 'exec -e REDISCLI_AUTH channel-server redis-cli'
    not found in 'exec -e REDISCLI_AUTH backlog-server redis-cli -p 6390
    --no-raw BACKLOG.SNAPSHOT youtube:video\nauth=secret-for-test\nexec
    channel-server redis-cli -p 6391 --no-raw CHANNEL.SNAPSHOT\n...'

**Step 5: fix the script**

Header (`:124`, `:130`):

```
#   CHANNEL_PASSWORD           RESP password (falls back to
#                              CHANNEL_SERVER_PASSWORD; unset for loopback)
#   CHANNEL_REDIS_CLI          default "docker exec -e REDISCLI_AUTH
#                              channel-server redis-cli"
```

Body, replacing `:141-147`:

```bash
        channel_password="${CHANNEL_PASSWORD:-${CHANNEL_SERVER_PASSWORD:-}}"
        read -r -a channel_cli <<< \
            "${CHANNEL_REDIS_CLI:-docker exec -e REDISCLI_AUTH \
channel-server redis-cli}"
        read -r -a channel_remove <<< \
            "${CHANNEL_REMOVE_SNAPSHOT:-docker exec channel-server \
rm -rf --}"

        channel_snapshot="$(REDISCLI_AUTH="$channel_password" \
            "${channel_cli[@]}" -p "$channel_port" --no-raw \
            CHANNEL.SNAPSHOT | tr -d '"')"
```

`set -a` in the env loop already exports `CHANNEL_SERVER_PASSWORD`, so
`docker exec -e REDISCLI_AUTH` (no value) takes it from the script's own
environment — exactly like the video block.

**Step 6: run the suite, expect pass**

```bash
uv run python -m unittest tests.unit.test_backlog_backup_script -v
# expect: 4 tests, OK
```

**Step 7: commit (own commit, no migration steps mixed in)**

```bash
git add files/backlog-backup.sh tests/unit/test_backlog_backup_script.py
git commit -m "Fix channel-server snapshot auth in backlog-backup"
```

Verified in a scratch harness against the current script and a patched copy:
the new test fails on the current script with the message above and passes
with the Step 5 code (also in its backslash-wrapped form); the three
existing tests stay green (`uv run python -m unittest
tests.unit.test_backlog_backup_script`, 3 tests OK on the unmodified
script).

## Task 3: Prepare the destination

**Objective:** an empty, correctly-owned directory on a separate physical disk.

```bash
findmnt -no SOURCE,FSTYPE,SIZE,AVAIL /mnt/db
# expect: /dev/mapper/db-db xfs 3T ~2.9T
lsblk -o NAME,SIZE,MOUNTPOINT | grep -A1 nvme1n1
# expect db-db on nvme1n1 - not data-backlog's nvme0n1
sudo mkdir -p /mnt/db/channel
sudo chown 1002:1002 /mnt/db/channel
sudo chmod 0755 /mnt/db/channel
sudo -u scrape test -w /mnt/db/channel && echo writable
sudo stat -c '%u:%g %a' /mnt/db/channel    # expect 1002:1002 755
```

Expected: `writable`.

Optional parity with `/mnt/backlog` (`rw,noatime`): `/mnt/db` is currently
`rw,relatime`. Add `noatime` to the `/mnt/db` line in `/etc/fstab`, then

```bash
sudo mount -o remount,noatime /mnt/db
findmnt -no OPTIONS /mnt/db        # expect noatime present
```

Keep `nofail`: `local-fs.target` completes before docker starts, and
`create_host_path: false` makes a missing directory fail the container start
loudly instead of silently creating it.

## Task 4: Warm copy while the server runs

**Objective:** copy ~21 G so the stopped window only carries the delta.

```bash
sudo rsync -aHAX --numeric-ids --info=progress2 \
    /mnt/backlog/channel/ /mnt/db/channel/
```

No `--delete` on this pass: the source is live and a stale file in the
destination is harmless until Task 6.

Expected: ~21 GiB copied, a few minutes. Writes landing during the copy are
superseded by Task 6's delta pass.

## Task 5: Record the pre-stop baseline

**Objective:** the numbers the post-start check compares against.

```bash
docker exec channel-server sh -c \
 'REDISCLI_AUTH="$CHANNEL_SERVER_PASSWORD" redis-cli -p 6391 --no-raw CHANNEL.INFO'
sudo stat -c '%n %s %Y' /mnt/backlog/channel/MANIFEST
sudo du -sB1 /mnt/backlog/channel | cut -f1
sudo find /mnt/backlog/channel -type f | wc -l
```

Write the four values down. Today: records 113334246, queued 70841442,
23,174,823,936 bytes, 12,550 files. MANIFEST size/date change every
checkpoint, so record them rather than comparing them to this document.

## Task 6: Stop the server and finish the copy

**Objective:** quiesce the store, take one consistent copy.

```bash
docker stop -t 900 channel-server
docker logs --tail 5 channel-server 2>&1
```

Expected last lines: `checkpoint written at shutdown`. If the log shows
`final checkpoint failed`, stop here and report — do not continue on an
unclean store.

```bash
sudo rsync -aHAX --numeric-ids --delete \
    /mnt/backlog/channel/ /mnt/db/channel/
sudo rsync -aHAXn --delete --itemize-changes \
    /mnt/backlog/channel/ /mnt/db/channel/     # dry run, expect no output
sudo du -sB1 /mnt/db/channel | cut -f1
sudo find /mnt/db/channel -type f | wc -l
sudo stat -c '%u:%g %a' /mnt/db/channel
```

Expected: the dry run prints nothing; byte total equals the Task 5 value;
file count equals the Task 5 count; ownership `1002:1002 755`. A `.tmp` file
under `p??/` is fine only if it was already in the source (a merge that
started before the stop); the server removes them at open.

## Task 7: Cut over

**Objective:** point the container at the new directory and start it.

```bash
cd /home/steven/src/scrape-python
cp -a .env .env.before-channel-move      # revert handle
sed -i 's|^CHANNEL_DATA_DIR_HOST=.*|CHANNEL_DATA_DIR_HOST=/mnt/db/channel|' .env
grep -n CHANNEL_DATA_DIR_HOST .env       # expect the new path once
docker compose --profile backlog config | grep -c 'source: /mnt/db/channel'
docker compose --profile backlog config | grep -c 'source: /mnt/backlog/channel'
```

Expected: `1` then `0`.

```bash
docker compose --profile backlog up -d --no-deps --pull never channel-server
sleep 5
docker ps --filter name=channel-server --format '{{.Status}}'
docker logs --tail 20 channel-server 2>&1
```

Expected: `listening addr=0.0.0.0:6391 metrics_addr=0.0.0.0:9397`, no
`fatal`, no `os error 28`.

## Task 8: Verify the server and the data

**Objective:** prove the store opened and matches the baseline.

```bash
docker exec channel-server sh -c \
 'REDISCLI_AUTH="$CHANNEL_SERVER_PASSWORD" redis-cli -p 6391 --no-raw CHANNEL.INFO'
docker exec channel-server sh -c \
 'REDISCLI_AUTH="$CHANNEL_SERVER_PASSWORD" redis-cli -p 6391 --no-raw CHANNEL.COUNTS'
curl -s localhost:9397/metrics | grep -E \
 '^channel_(fs_free_bytes|checkpoint_failures_total|queued|leases|wal_bytes)'
sudo ls -l /mnt/db/channel/MANIFEST      # mtime advances every checkpoint
sudo stat -c %Y /mnt/backlog/channel/MANIFEST   # must NOT advance
```

Expected:
- `records` and `queued` within a few thousand of the baseline (traffic
  moves them); `leased` back at a few thousand.
- `channel_fs_free_bytes` ~2.9e12 — the direct proof the server is writing
  to `/mnt/db` and not still to the old LV.
- `channel_checkpoint_failures_total` frozen at its pre-migration value.
- MANIFEST mtime on the new path advancing, the old path frozen at the
  Task 5 timestamp, and no new `checkpoint failed` lines over the next 10
  minutes:

```bash
docker logs --since 10m channel-server 2>&1 | grep -c 'checkpoint failed'  # 0
df -h /mnt/db /mnt/backlog
```

Then confirm clients came back: the channel scraper stops logging
connection errors and `leased` climbs to roughly its pre-stop value.

## Task 9: Run the fixed backup once, by hand

**Objective:** the first real channel-state backup, and the rollback material.

The script backs up the video queue as well, which takes ~10 min and rsyncs
to fileserver; that is the normal nightly behaviour, run it manually once.

**Pre-check (learned the hard way on 2026-12-12):** the channel target must
exist on fileserver and be writable by `steven`. `/mnt/hdd/backups` is
`root:root 0755`, and `channel/` was never created, so the first run died
with `mkdir: Permission denied` right after a successful snapshot:

```bash
ssh fileserver 'ls -ld /mnt/hdd/backups /mnt/hdd/backups/channel'
# expect the second to exist and be owned steven; today it does not:
#   drwxr-xr-x 8 root   root ... /mnt/hdd/backups
#   ls: cannot access '/mnt/hdd/backups/channel': No such file or directory
ssh fileserver 'sudo mkdir -p /mnt/hdd/backups/channel \
  && sudo chown steven:steven /mnt/hdd/backups/channel'
```

**Second finding (same run):** `CHANNEL.SNAPSHOT` runs on the owner task and
hard-links ~12,550 files; under load it takes 35-45 s, but the client bound
for a non-scan command is `conn::OWNER_WAIT` (30 s,
`backlog-core/src/conn.rs:35`). The client therefore gets
`ERR backlog busy, retry` while the server finishes the snapshot anyway,
leaving an orphan under `<data dir>/snapshots/` and no backup. Two orphans
(23 G and 22 G of hard links, mostly overlapping inodes) accumulated on
2026-12-12 this way. Until that is fixed, either run the backup in a quiet
window or make the copy by hand from a completed orphan snapshot:

```bash
sudo ls /mnt/backlog/channel/snapshots        # pick a finished one
rsync -a --delete /mnt/backlog/channel/snapshots/<stamp>/ \
    fileserver:/mnt/hdd/backups/channel/$(date -u +%Y-%m-%d)/
ssh fileserver 'ls /mnt/hdd/backups/channel/$(date -u +%Y-%m-%d) | wc -l'
# expect 260 top-level entries (MANIFEST, due, p00..pff, sched, wal)
```

A dry run against that copy still lists a few `sched/`/`due/` segments: the
live store appends to near segments that the snapshot hard-links, so the
snapshot is a growing view of the checkpointed tail, not a byte-identical
copy — the same caveat the nightly path has always had. Recoverability comes
from the checkpointed MANIFEST, not from byte equality.

```bash
cd /home/steven/src/scrape-python
sudo -u steven bash files/backlog-backup.sh 2>&1 | tail -5
ssh fileserver 'ls -l /mnt/hdd/backups/channel | tail -3'
```

Expected: `channel snapshot /mnt/db/channel/snapshots/...`, then
`channel backup copied to fileserver:/mnt/hdd/backups/channel/<today>`, and
today's date on fileserver. Also confirm no `snapshots/` directory is left
behind:

```bash
sudo ls /mnt/db/channel      # no snapshots/ entry
```

**Gate:** this must pass before Task 10. Until it does, the old directory is
the only rollback.

## Task 10: Remove the old directory

**Objective:** free ~21 G on the LV permanently.

Do this only after Task 8 passes **and** Task 9 produced a backup.

```bash
sudo mv /mnt/backlog/channel /mnt/backlog/channel.old-2026-12-12
# after a day of clean checkpoints:
sudo rm -rf /mnt/backlog/channel.old-2026-12-12
df -h /mnt/backlog
```

## Task 11: Monitoring and durability

- Point the disk-usage alert/dashboard at `/mnt/db` as well as
  `/mnt/backlog`.
- Note in the Grafana backlog row that `channel-server` state lives on
  `/mnt/db` (xfs, nvme1n1), so a future "no space left" grep does not send
  the next reader to the wrong volume.
- `/mnt/db` is `nofail`: after a disk failure the container refuses to start
  (good), but the night's failures will look like "connection refused" from
  the scraper side. Worth one line in the runbook.
- Watch for the ENOSPC family returning on the video queue: with the channel
  store gone the LV has room for one compaction cycle, not for unbounded
  base growth (generation 543 was 31 GB).

## Rollback

```bash
docker stop -t 900 channel-server
cd /home/steven/src/scrape-python
cp -a .env.before-channel-move .env     # or sed the path back
docker compose --profile backlog up -d --no-deps --pull never channel-server
```

Valid while `/mnt/backlog/channel` still exists (Tasks 7-9). After Task 10:
copy `/mnt/db/channel` back, or restore `fileserver:/mnt/hdd/backups/channel`
into an empty `<data dir>/channel/` and let the server recover from the
checkpoint (see the restore note at the top of `files/backlog-backup.sh`).

## Risks

| Risk | Mitigation |
|---|---|
| Stop takes the full 15 min (merge in flight) | `docker stop -t 900`; clean stop, not a kill |
| Copy inconsistent because the server was still writing | Task 6 runs after the stop and is verified by a silent rsync dry run |
| Backup script fix touches the shared video path | the video block is untouched; its test still asserts `-e REDISCLI_AUTH backlog-server` |
| `.env` edited on the wrong layer | `docker compose config` must render `/mnt/db/channel` before `up` |
| Backup silently keeps reading the old path | Task 9 runs the script by hand and reads the log line |
| Old dir deleted before a verified backup | Task 9 gate on Task 10 |
| Channel backup target shared with the video target | keep `CHANNEL_BACKUP_TARGET` distinct (`.../channel` vs `.../backlog`) |
