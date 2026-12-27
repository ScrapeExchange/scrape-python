# Skip superseded scrapes in scrape-upload

When Dragonfly records a newer successful scrape of the same asset, delete the older pending file and omit its data from the upload. A newer scrape supersedes an older file as soon as the newer payload is saved, even while it is waiting for upload on another host.

This needs two things from every scraper: an output file named by a stable ID, and a scrape timestamp inside the payload.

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
- YouTube payloads do not, and the YouTube schemas do not allow extra properties. Add it as a local-only field at the scrape call sites. The RSS scraper validates its record before writing, so it must add the field after that. In the uploader, read the version from the payload and then remove the field in the shared preparation step, before any processor runs. Removing it in the model is not enough, because RSS records are uploaded without going through the model.
- The metadata backfill must carry the original timestamp over when it rewrites a file. Without it, a delayed older scrape could replace the file, while the index still points to the newer version.
- The low-subscriber release and the yt-dlp converter write no timestamp. Their output has no version, which is safe because it was never published.

A file without a valid timestamp or stable ID stays eligible for upload and is never deleted by this feature.

## Freshness record

Use the scraper Dragonfly connection (`REDIS_DSN`), with one key per index generation, platform, entity type, stable ID and variant. The generation is a setting. Changing it discards the whole index, see Rollout. Encode the tuple unambiguously. The variants are `video-min`, `video-dlp`, complete channel, channel RSS, and a single variant for every other target. A version only supersedes files of its own variant.

One shared function returns the key and version for a payload. Scrapers and uploader both use it. Its mapping from target to ID property is tested against the schemas.

**Publishing**

1. The scraper writes the payload, syncs the file, renames it, and syncs the directory. Without the syncs, a power loss could leave a published version whose payload is gone.
2. If the writer confirms that this exact payload was installed, the scraper publishes the version with an atomic maximum, so retries and late writes cannot move it backward.
3. The same atomic operation refuses a version that is ahead of Dragonfly's clock by more than the configured margin. This keeps a host with a fast clock from superseding valid files.

Only the scrape call sites publish. Generic Brotli writes, repairs, backfills, conversions, failed scrapes, availability markers and partial channel scrapes do not. A publication failure is logged and counted, and the saved file stays eligible. A crash between saving and publishing leaves that version unindexed, which only means an older file may still be uploaded.

**Clocks.** A remote version supersedes a file only if it is newer by more than the margin. Set the margin above the measured clock skew between scraper hosts. A host with a slow clock can have a newer scrape treated as older, so alert on clock offset.

**Lifetime.** Keep the index across process restarts. Begin with no per-key expiry, size Dragonfly for one entry per indexed asset, and measure memory growth. A missing record is never evidence for deletion.

**Timeouts.** The shared Redis client has no read timeout by default and waits for a free connection. Give freshness calls their own client settings and a deadline that covers connecting, waiting and the command. Never hold a file lock during a Dragonfly call.

## Upload path

1. **Prepare.** Read the payload and record the open file's device, inode, size and mtime as its file identity. Run the freshness check before processor actions that can move, mark or delete the file. Bulk and background uploads share this path. Use pipelined, bounded lookups.
2. **Decide.** A version newer by more than the margin suppresses the file. Missing or malformed records, lookup failures and timeouts leave it eligible, so a Dragonfly outage does not stop uploads.
3. **Delete.** Every move, mark or delete goes through `AssetFileManagement` and happens only if the file at that path still has the recorded identity. This includes the existing paths for superseded, corrupt, invalid, too old and already uploaded files. Record the identity before decoding, so that it is known for corrupt files too. If the file changed, treat it as a new candidate. If the deletion fails, keep the file for retry but do not upload it in this pass.
4. **Check again before sending.** `ExchangeClient.post` waits for the rate limiter and retries internally, so a check before the call is too early. Add an optional pre-send callback that runs after rate-limit admission and before every attempt: the first one, retries after a network error, token refresh or HTTP 429, and requeued background jobs. It aborts with its own exception type, which is not retried and not counted as a failed upload.
5. **Handle a stale batch.** If any file in a bulk batch was superseded, changed or removed, abandon the batch and return its remaining files to the queue. This includes files merged into another record. Do not rebuild the batch in place. A stale file that could not be deleted waits for a later sweep, so it cannot abort the same batch repeatedly. A superseded background job is dropped.
6. **Finish.** After success or rejection, move or delete a file only if its identity still matches. A replacement written in the meantime stays pending.

The pre-send check is the freshness decision point. A newer scrape can still be published between that check and API acceptance. Closing that gap would need version-aware writes in the receiving API.

### File locking

Checking the identity and then deleting or moving the file must be one step with respect to writers. Use an advisory lock per final path, taken by:

- writers, around their final rename
- the uploader, around the identity check plus the move or delete
- the stale-file cleanup that follows a write

Direct Brotli writers that target an upload directory must take the same lock. What a writer may replace depends on what it writes:

- **A new scrape** never replaces a file with a newer timestamp. If it loses, it does not publish. A timestamp that is ahead of the current time by more than the margin does not count as newer, so one bad clock cannot block later scrapes.
- **The metadata backfill** replaces a file only if its identity is unchanged since the backfill read it. It syncs to disk like a scraper but does not publish.
- **The low-subscriber release and the yt-dlp converter** only create files. If the file exists, they leave it alone. The converter's `--overwrite` option is the exception, and must not be used on live directories.

Without the last two rules, a tool could replace a published payload with older data while the index still points other hosts to the newer version.

Change `brotli_read` to return recovered data without rewriting the file. Today it can overwrite a good file that was written after its read.

### Resumed bulk jobs

Store the submitted IDs, their order and the identity of every file, including merged ones, in the bulk state. On resume, use the stored IDs. Resume currently rebuilds them from filenames, which gives a username where the API reports `sec_uid` or `user_id`. If a file's identity does not match or is unknown, leave the file for a fresh scan. State written by an older uploader has no identities, so delete it and let all its files be uploaded again. The worst outcome is a duplicate upload.

## Existing behavior that stays

- **Local ranking.** `is_superseded` and the cleanup after a write keep comparing mtimes and ranking `video-dlp` above `video-min`. This is a deliberate exception to the same-variant rule. It also applies across hosts: a published `video-min` can be replaced locally by a newer `video-dlp`, while its version still suppresses older `video-min` files elsewhere. The newer and higher-ranked payload is then the one that is kept.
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
3. Once every process that writes to the target's directories follows the locking and replacement rules, publish versions. Run the freshness check in log-only mode, where it changes no files, and check ID coverage, clock offset and the files it would have deleted.
4. Enable suppression and deletion.

Do not roll an uploader back past step 1 while files with the new names are pending. It would skip the new creator files and misread the partial channel files.

If an older writer or tool has to run on these directories again, turn off suppression first. Change the index generation before turning it back on, because published versions may no longer have a matching payload.

Count by platform and entity: checks by outcome, files without an ID or timestamp, lookup timeouts, publication failures, refused future versions, identity mismatches, abandoned batches and deletion failures.

## Tests

- **Filenames:** each scraper writes the filename in the table. A reassigned username leaves both creators' files in place. For Twitch, the queue's ID check still stops the scrape. A missing or unsafe ID falls back, does not publish and overwrites no file with a known ID. The uploader handles old and new names side by side, including a numeric username equal to another account's ID. Records without an ID are never merged with another account's record. A corrupt `creatorid` file is kept and its ID is never queued as a username.
- **Partial channels:** a partial scrape leaves a pending full file untouched, and `video_ids` are kept. Cover a failed `/about` page in both scraper paths, and a metadata-only run after a partial scrape that fetched playlists and video IDs.
- **Versions:** older, equal and newer timestamps, on both sides of the margin. Late publication cannot lower a version. Future versions are refused and do not block later scrapes locally. Different platforms, entities and variants never affect each other.
- **Timestamp handling:** the YouTube timestamp never reaches validation or the API, for RSS, full and partial channels and both video prefixes, in both upload modes. Backfilled files keep their timestamp. Backfilled, released and converted files do not publish.
- **Upload:** in both modes, a newer scrape on a second host suppresses the old file. Cover a newer scrape arriving during a rate-limit wait, a retry and a queued batch.
- **Races:** file replaced during lookup, before deletion, while a corrupt or invalid file is being handled, and while its upload is in flight, including after a restart. A backfill, release or conversion never replaces a newer scrape.
- **Failures:** Dragonfly timeout, missing or malformed record, failed deletion, crash between saving and publishing.
- **Resume:** creator failures reported by stable ID match the right file, and files from an older uploader's state stay pending.

## Open questions

Answer these for a target before enabling deletion on it.

- Which upload directories are shared between hosts, and do advisory locking and directory sync work on those filesystems?
- What is the measured clock skew between scraper hosts?
