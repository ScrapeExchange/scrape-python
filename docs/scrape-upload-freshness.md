# Skip superseded scrapes in scrape-upload

When another host has already saved a newer scrape of the same channel or creator, delete the older pending file instead of uploading it.

Normally files are uploaded within an hour and there is nothing to skip. The case that matters is a long backlog. The queues hand a target to one scraper at a time, but not always on the same host. If uploads on one host fall behind by days or weeks, other hosts scrape and upload the same targets in the meantime, and the late host then uploads old data over new. The check is therefore kept small, and does almost nothing while uploads keep up.

It needs two things from the scrapers it covers: an output file named by a stable ID, and a scrape timestamp inside the payload.

## What is checked

| Target | Checked | Reason |
| --- | --- | --- |
| YouTube channel, RSS | from 100,000 subscribers by default | scraped again after an hour at the earliest; one version per channel would take too much memory, see Freshness record |
| YouTube channel, full | yes | scraped again after 7 days at the earliest |
| TikTok, Instagram, Twitch and OnlyFans creators | yes | scraped again after 1 to 7 days at the earliest |
| YouTube channel, partial | no | holds only some fields, so a newer scrape does not replace it |
| Videos | no | normally scraped once, and they would make up most of the index |

The intervals are the defaults for the largest accounts.

## Stable IDs in output filenames

The stable ID is the payload property that the schema marks as `platform_content_id`. Usernames and handles can be reassigned. With a username in the filename, the new owner's record overwrites the previous owner's pending record.

| Target | Filename today | Stable ID | New filename |
| --- | --- | --- | --- |
| YouTube video | `video-min-<video_id>`, `video-dlp-<video_id>` | `video_id` | unchanged |
| YouTube channel, full | `channel-<channel_id>` | `channel_id` | unchanged |
| YouTube channel, partial | `channel-<channel_id>` | `channel_id` | `channel-partial-<channel_id>` |
| YouTube channel, RSS | `channel-rss-<channel_id>` | `channel_id` | unchanged |
| TikTok video | `tiktok-video-<video_id>` | `video_id` | unchanged |
| TikTok creator | `tiktok-creator-<username>` | `sec_uid` | `tiktok-creatorid-<sec_uid>` |
| Instagram creator | `instagram-creator-<username>` | `user_id` | `instagram-creatorid-<user_id>` |
| Twitch creator | `twitch-creator-<username>` | `user_id` | `twitch-creatorid-<user_id>` |
| OnlyFans creator | `onlyfans-creator-<username>` | `user_id` | `onlyfans-creatorid-<user_id>` |

All names end in `.json.br`. The uploader also has a TikTok hashtag target, but this repository has no scraper that writes it. A future one should use `hashtag_id`.

- **New prefix.** `creatorid` keeps the two generations apart. Under the old prefix, an ID made of digits could not be told from a username made of digits.
- **Missing ID.** `user_id` is optional for Instagram and Twitch. Without it, write `instagram-creatorname-<username>` or `twitch-creatorname-<username>` and do not publish a version. The separate prefix keeps such a record from overwriting an existing file whose ID is known. Count these files.
- **ID validation.** Accept only letters, digits, `_` and `-` in an ID used in a filename. Treat anything else as a missing ID.
- **Partial channels.** A partial scrape holds only the fields it fetched and today replaces the full record at the same path. The separate file prevents that. The batch merger already combines files with the same channel ID, oldest first.
- **Twitch.** Keep the check that stops a scrape when the queue has a different `user_id` for the username. The matching check against the previous username-named file is no longer needed.
- **Queues, claims and creator maps** keep their current keys.

### Full and partial channel scrapes

One shared function classifies every channel scrape before it is written. Both the queue path and the list-driven path use it.

| Result | File | Publishes a version |
| --- | --- | --- |
| Complete: the `/about` page and all requested content succeeded | `channel-` | yes |
| Failed `/about` page or incomplete content | `channel-partial-`, fetched fields only | no |
| Metadata-only run | `channel-partial-`, fetched fields only | no |
| RSS | `channel-rss-` | yes, as the RSS variant |

The list-driven path currently writes a result with a failed `/about` page as a full record. It must follow this table too. Partial files are never checked against the index.

A partial write updates an existing pending partial file instead of replacing it. Under the file lock, the newly fetched fields replace the old ones, other fields stay, and `video_ids` are combined, including those from an already uploaded partial file. Otherwise a metadata-only run would erase playlists and video IDs that an earlier partial scrape had fetched but not yet uploaded.

A complete scrape deletes the channel's older partial files. If they stayed, the next partial scrape would carry their old fields over, and those would then override the complete record. If the scrape did not list all videos, their `video_ids` are added to the complete record first.

A partial write never keeps an old description or old external links. The channel may have lost subscribers since, so that these must now be masked.

### Readers of channel files

These changes must be in place before the scraper starts writing partial files:

- **Subscriber counts** (the rescrape gate and the retier lookup): consider full and partial files, pending and uploaded, and use the newest one that has a count.
- **`_union_previous_video_ids`:** combine the IDs from full and partial files, pending and uploaded.
- **Metadata backfill:** use full files only, and skip partial and RSS files in the directory scan as well.
- **Derived country lookup and the local "already scraped" filter:** use full files only.

Check any other code that matches on `channel-` or a creator prefix before its scraper switches.

### Existing files

Do not rename existing files. The uploader accepts all filename forms and takes the ID from the payload, so username-named files drain normally. If a newer scrape of the same creator is published, the freshness check removes the old username-named file like any other. If both end up in one batch, the merger combines them.

- **Merge key.** Merge creator files only by the ID in the payload. The merger currently falls back to the ID from the filename, so a record without a `user_id` for the username `123` could be combined with the account whose ID is `123`. A record without an ID gets its own row, and its result is matched by record index.
- **Merge order.** Where all files have a scrape timestamp, order them by it. Use mtime only otherwise.
- **Separate batches.** The order between batches is not guaranteed, as today. While both names are pending, the older record can arrive last. The next scrape corrects it.

An existing `channel-` file may hold a partial scrape. It has no timestamp, so it is uploaded as before and never deleted by this feature.

The uploader derives three things from a filename prefix today: which files to list, the ID, and the local ranking. Separate them. Old and new creator prefixes must not share a ranking group. Otherwise an uploaded `instagram-creatorid-123` could retire a pending `instagram-creator-123`, which belongs to a different account with the username `123`.

Also turn off local retirement by filename for creator files named by username. Today, a newer uploaded `instagram-creator-alex` retires a pending file with the same name, even if the username has changed owner in between.

**Corrupt files.** The uploader reschedules a corrupt creator file by treating the ID in its filename as a username, and then deletes the file. That is wrong for a `creatorid` file. Mark such a file invalid and keep it for inspection. The creator is scraped again on its normal schedule.

## Scrape timestamp

Use `scraped_timestamp` from the payload as the version, normalized to integer Unix microseconds. Unlike the file's mtime, it does not change when a file is moved, repaired, restored or rejected.

- TikTok, Instagram, Twitch and OnlyFans payloads already have it.
- YouTube payloads do not, and the YouTube schemas do not allow extra properties. Add it to complete channel and RSS files as a local-only field at the scrape call sites. The RSS scraper validates its record before writing, so it must add the field after that. In the uploader, read the version from the payload and then remove the field in the shared preparation step, before any processor runs. Removing it in the model is not enough, because RSS records are uploaded without going through the model.
- The metadata backfill must carry the original timestamp over when it rewrites a file. Without it, a delayed older scrape could replace the file, while the index still points to the newer version.

A file without a valid timestamp or stable ID stays eligible for upload and is never deleted by this feature.

## Freshness record

Use the scraper Dragonfly connection (`REDIS_DSN`), with one key per index generation, platform, entity type, stable ID and variant. The variant separates complete channel records from RSS records, and a version only supersedes files of its own variant. The generation is a setting. Changing it discards the whole index, see Rollout.

One shared function returns the key and version for a payload. Scrapers and uploader both use it. Its mapping from target to ID property is tested against the schemas.

The state that the queues already keep cannot be used instead. The channel server records the last attempt, not the last saved scrape. The creator queue sets `last_success_at` after the scrape, so it is always later than the timestamp in the file, and a host's own newest file would look superseded.

**Publishing.** When a scraper has durably saved a payload, it publishes the version with an atomic maximum, so retries and late writes cannot move it backward. The same operation refuses a version more than 10 minutes ahead of Dragonfly's clock. Only the scrape call sites publish. Repairs, backfills, failed scrapes and partial channel scrapes do not. A publication failure is logged and counted, and the saved file stays eligible.

**Margin.** A version supersedes a file only if it is more than 10 minutes newer. That is well below the shortest time between two scrapes, and well above the clock difference between hosts that synchronize their time. Hosts must run NTP or similar. Publishing and lookup also compare the host's clock with Dragonfly's, and do nothing if they differ by more than 5 minutes. A slow clock would otherwise make a new scrape look old.

**Lifetime and memory.** A version expires after 60 days by default. That must be longer than the longest backlog. A missing record is never evidence for deletion, so an expired one only means that the file is uploaded.

Complete channel scrapes and creators need few keys. RSS covers tens of millions of channels, so its versions are published only for channels with at least a configured number of subscribers. RSS files of other channels are uploaded as before, also after a backlog. Measure the memory per key before lowering the limit.

**Timeouts.** The shared Redis client has no read timeout by default and waits for a free connection. Give freshness calls their own client settings and a deadline that covers connecting, waiting and the command. Never hold a file lock during a Dragonfly call.

## Upload path

1. **Select.** While preparing a file, look up its version only if its scrape timestamp is more than an hour old. Bulk and background uploads share this path. The upload concurrency limits the number of simultaneous lookups. After a timeout or connection error, skip lookups for a minute, so that an outage does not slow uploads down.
2. **Decide.** A version newer by more than the margin suppresses the file. Missing or malformed records, lookup failures and timeouts leave it eligible, so a Dragonfly outage does not stop uploads.
3. **Delete.** Delete the file through `AssetFileManagement`, only if it still has the identity recorded when it was read. If it changed, treat it as a new candidate. If the deletion fails, keep the file for retry but do not upload it in this pass.

There is one check, while preparing the batch. A newer scrape that is published between the check and the upload is missed, and the old record is then uploaded as it is today. The window is short compared to the backlogs this is for. Closing it completely would need version-aware writes in the receiving API.

**Watch the backlog itself.** Publish the age of the oldest pending file per target, from a sample if the directory is very large, and alert when it passes a few hours. The check limits the damage of a backlog but does not prevent one.

### File locking

Checking the identity and then deleting or moving the file must be one step with respect to writers. Use an advisory lock per final path, taken by:

- writers, around their final rename
- the uploader, around the identity check plus the move or delete
- the stale-file cleanup that follows a write

Direct Brotli writers that target an upload directory must take the same lock. What a writer may replace depends on what it writes:

- **A new scrape** of a checked target never replaces a file with a newer timestamp, whether that file is still pending or already in `uploaded/`. A creator file named by username is not compared, because it can belong to a previous owner of the name. If it loses, it does not publish. Otherwise the index could point to a payload that no longer exists. A timestamp more than 10 minutes in the future does not count as newer, so one bad clock cannot block later scrapes.
- **The metadata backfill** replaces a file only if its identity is unchanged since the backfill read it. It syncs to disk like a scraper but does not publish.
- **The low-subscriber release and the yt-dlp converter** only create files. If the file exists, they leave it alone. The converter's `--overwrite` option is the exception, and must not be used on live directories.

Without the last two rules, a tool could replace a published payload with older data while the index still points other hosts to the newer version.

Change `brotli_read` to return recovered data without rewriting the file. Today it can overwrite a good file that was written after its read.

### Resumed bulk jobs

Store the submitted IDs, their order and the identity of every file, including merged ones, in the bulk state. On resume, use the stored IDs. Resume currently rebuilds them from filenames, which gives a username where the API reports `sec_uid` or `user_id`. If a file's identity does not match or is unknown, leave the file for a fresh scan. State written by an older uploader has no identities, so delete it and let all its files be uploaded again. The worst outcome is a duplicate upload.

## Existing behavior that stays

- **Local ranking.** `is_superseded` and the cleanup after a write keep comparing mtimes and ranking `video-dlp` above `video-min`. A newly saved scrape gets a later mtime than the pending and uploaded copies it replaces, even if the clock was set back.
- **Uploaded YouTube videos.** The uploader retires any pending file whose video ID is already recorded as uploaded, even if the file is a newer scrape. This feature does not change that.
- **Rejected or purged payloads.** A saved scrape stays the authority even if the API later rejects it. The older file may already be gone, and the asset then waits for its next scrape.

## Changes to other deletions

- **List-driven channel scraper.** `_skip_uploaded_channel` deletes a pending channel file when the handle is in the uploaded list, even if the file is newer than that upload. Keep skipping the scrape but stop deleting the file.
- **`remove_remote_scraped_asset_dupes.py`.** It keeps the copy with the newest mtime and deletes the others by path. Do not run it on directories that use this feature until it compares ID, variant and timestamp.

- **Low-subscriber release.** It deletes the `.low_subs` file whenever any normal copy of the video exists, even an older one or the other variant. Check that it is still the file that was read and write the normal copy in one step under the lock. Delete it only if it is still that file, and only after a successful release or if a normal copy of the same variant is at least as new. Otherwise keep it.

## Rollout

Each target moves through these steps on its own.

1. Deploy uploaders that accept the new filenames, remove the local-only timestamp, use stored IDs on resume, and take the file lock. Update the readers and tools listed above. Old and new versions must not run on the same directory together, so stop, upgrade and restart everything that uses a directory at once.
2. Switch the scrapers to the new filenames, durable writes and locking. This is useful without the freshness check, because it stops one creator's record from overwriting another's.
3. Publish versions for the checked targets, and run the freshness check in log-only mode, where it changes no files. Check ID coverage and the files it would have deleted.
4. Enable deletion. Only scrapes saved after step 3 have a version, so the check cannot clear a backlog that already existed then.

Do not roll an uploader back past step 1 while files with the new names are pending. It would skip the new creator files and misread the partial channel files.

If an older writer or tool has to run on these directories again, turn off suppression first. Change the index generation before turning it back on, because published versions may no longer have a matching payload.

Count by platform and entity: checks by outcome, files without an ID or timestamp, lookup timeouts, publication failures, refused future versions, identity mismatches and deletion failures.

## Tests

- **Filenames:** each scraper writes the filename in the table. A reassigned username leaves both creators' files in place. For Twitch, the queue's ID check still stops the scrape. A missing or unsafe ID falls back, does not publish and overwrites no file with a known ID. The uploader handles old and new names side by side, including a numeric username equal to another account's ID. Records without an ID are never merged with another account's record. A corrupt `creatorid` file is kept and its ID is never queued as a username.
- **Partial channels:** a partial scrape leaves a pending full file untouched, and `video_ids` are kept. Cover a failed `/about` page in both scraper paths, and a metadata-only run after a partial scrape that fetched playlists and video IDs.
- **Versions:** older, equal and newer timestamps, on both sides of the margin. Late publication cannot lower a version. Future versions are refused and do not block later scrapes locally. Different platforms, entities and variants never affect each other.
- **Timestamp handling:** the YouTube timestamp never reaches validation or the API, for RSS and full channels, in both upload modes. Backfilled files keep their timestamp and do not publish.
- **Upload:** in both modes, a newer scrape on a second host suppresses the old file. A file less than an hour old causes no lookup. Partial channel files and videos are never looked up.
- **Races:** file replaced during lookup, before deletion, while a corrupt or invalid file is being handled, and while its upload is in flight, including after a restart. A backfill, release or conversion never replaces a newer scrape.
- **Failures:** Dragonfly timeout, missing or malformed record, failed deletion, crash between saving and publishing.
- **Resume:** creator failures reported by stable ID match the right file, and files from an older uploader's state stay pending.

## Requirements for the hosts

- Data directories are local to one host. Several containers on that host may share one. On a network filesystem, first check that `flock` works between all processes that use the directory.
- The clocks of all scraper hosts are synchronized.
