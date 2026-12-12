#!/usr/bin/env bash
# Nightly backup of the backlog-server data directory.
#
# Asks the server for a hard-link snapshot of a consistent checkpoint,
# copies it to $BACKLOG_BACKUP_TARGET/<YYYY-MM-DD>/ with rsync
# (hard-linking unchanged files against the previous backup), deletes
# the local snapshot and prunes backups older than the keep window.
#
# Settings (from the environment or the env layers next to the
# docker-compose files
#   BACKLOG_PASSWORD          RESP password of the server
#   BACKLOG_PORT              RESP port (default 6390)
#   BACKLOG_QUEUE             queue to back up (default youtube:video)
#   BACKLOG_DATA_DIR          data dir as the server sees it (default /data)
#   BACKLOG_DATA_DIR_HOST     the same directory on this host
#   BACKLOG_BACKUP_TARGET     rsync destination, local path or host:path
#   BACKLOG_BACKUP_KEEP_DAYS  days of backups to keep (default 7)
#   REDIS_CLI                 command to run redis-cli (default
#                             "docker exec -e REDISCLI_AUTH backlog-server
#                             redis-cli"; -e passes the password into
#                             the container)
#   REMOVE_SNAPSHOT           command that deletes the snapshot, given
#                             its path as the server sees it (default
#                             "docker exec backlog-server rm -rf --", so
#                             it runs as the server's user, which owns
#                             the snapshot files)
#
# The user running this script must be able to read
# BACKLOG_DATA_DIR_HOST (e.g. by being in the server user's group).
#
# Restore: copy one backup directory to an empty
# <data dir>/<queue dir>/ and start the server; it recovers from the
# checkpoint like after a crash.
set -euo pipefail

ENV_DIR="$(cd "$(dirname "$0")/.." && pwd)"
# Layered settings, later overriding earlier, in the same order as
# scrape_exchange/env_files.py. A missing layer is skipped, so a host
# that still uses one .env file keeps working.
for env_name in "${ENV_FILE:-.env}" .env.base .env.secrets .env.host; do
    env_path=${env_name}
    if [[ ${env_path} != /* ]]; then
        env_path="${ENV_DIR}/${env_path}"
    fi
    if [[ -f ${env_path} ]]; then
        set -a
        # shellcheck disable=SC1090
        . "${env_path}"
        set +a
    fi
done

: "${BACKLOG_PASSWORD:?BACKLOG_PASSWORD is not set}"
: "${BACKLOG_DATA_DIR_HOST:?BACKLOG_DATA_DIR_HOST is not set}"
: "${BACKLOG_BACKUP_TARGET:?BACKLOG_BACKUP_TARGET is not set}"
PORT="${BACKLOG_PORT:-6390}"
QUEUE="${BACKLOG_QUEUE:-youtube:video}"
SERVER_DATA_DIR="${BACKLOG_DATA_DIR:-/data}"
KEEP_DAYS="${BACKLOG_BACKUP_KEEP_DAYS:-7}"
read -r -a CLI <<< \
    "${REDIS_CLI:-docker exec -e REDISCLI_AUTH backlog-server redis-cli}"
read -r -a REMOVE <<< \
    "${REMOVE_SNAPSHOT:-docker exec backlog-server rm -rf --}"

log() {
    printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2
}

snapshot="$(REDISCLI_AUTH="$BACKLOG_PASSWORD" "${CLI[@]}" \
    -p "$PORT" --no-raw BACKLOG.SNAPSHOT "$QUEUE" | tr -d '"')"
case "$snapshot" in
    "$SERVER_DATA_DIR"/snapshots/*) ;;
    *)
        log "snapshot failed: $snapshot"
        exit 1
        ;;
esac
local_snapshot="$BACKLOG_DATA_DIR_HOST/${snapshot#"$SERVER_DATA_DIR"/}"
# The snapshot belongs to the server's user, so remove it the same
# way it was made. A leftover snapshot pins a whole generation of data
# files on disk once compaction replaces them.
trap '"${REMOVE[@]}" "$snapshot" || log "could not remove $snapshot"' EXIT
log "snapshot $local_snapshot"

today="$(date -u +%Y-%m-%d)"
cutoff="$(date -u -d "-$KEEP_DAYS days" +%Y-%m-%d)"

if [[ "$BACKLOG_BACKUP_TARGET" == *:* ]]; then
    host="${BACKLOG_BACKUP_TARGET%%:*}"
    dir="${BACKLOG_BACKUP_TARGET#*:}"
    # Arguments are built locally on purpose.
    # shellcheck disable=SC2029
    run_target() { ssh "$host" "$@"; }
else
    dir="$BACKLOG_BACKUP_TARGET"
    run_target() { bash -c "$*"; }
fi

run_target "mkdir -p '$dir'"
previous="$(run_target "ls -1 '$dir'" | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' \
    | grep -v "^$today\$" | sort | tail -n 1 || true)"
link_dest=()
if [[ -n "$previous" ]]; then
    link_dest=(--link-dest="../$previous")
fi

rsync -a --delete "${link_dest[@]}" "$local_snapshot/" \
    "$BACKLOG_BACKUP_TARGET/$today/"
log "copied to $BACKLOG_BACKUP_TARGET/$today"

for old in $(run_target "ls -1 '$dir'" \
    | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' | sort); do
    if [[ "$old" < "$cutoff" ]]; then
        run_target "rm -rf -- '$dir/$old'"
        log "pruned $old"
    fi
done

# ── Channel state server ────────────────────────────────────────────
# Optional: set CHANNEL_BACKUP_TARGET to snapshot channel-server too.
# Its snapshot covers the whole store (every partition, the schedule and
# the WAL), so CHANNEL.SNAPSHOT takes no queue argument.
#
#   CHANNEL_PASSWORD           RESP password (falls back to
#                              CHANNEL_SERVER_PASSWORD; unset for loopback)
#   CHANNEL_PORT               RESP port (default 6391)
#   CHANNEL_DATA_DIR           data dir as the server sees it
#                              (default /data)
#   CHANNEL_DATA_DIR_HOST      the same directory on this host
#   CHANNEL_BACKUP_TARGET      rsync destination for the channel store
#   CHANNEL_BACKUP_KEEP_DAYS   days of backups to keep (default KEEP_DAYS)
#   CHANNEL_REDIS_CLI          default "docker exec -e REDISCLI_AUTH
#                              channel-server redis-cli"
#   CHANNEL_REMOVE_SNAPSHOT    default "docker exec channel-server rm -rf --"
#
# Runs in a subshell so its EXIT trap (which removes its own snapshot)
# cannot replace the video store's.
if [[ -n "${CHANNEL_BACKUP_TARGET:-}" ]]; then
    (
        : "${CHANNEL_DATA_DIR_HOST:?CHANNEL_DATA_DIR_HOST is not set}"
        channel_port="${CHANNEL_PORT:-6391}"
        channel_server_dir="${CHANNEL_DATA_DIR:-/data}"
        channel_keep="${CHANNEL_BACKUP_KEEP_DAYS:-$KEEP_DAYS}"
        channel_password="${CHANNEL_PASSWORD:-${CHANNEL_SERVER_PASSWORD:-}}"
        read -r -a channel_cli <<< \
            "${CHANNEL_REDIS_CLI:-docker exec -e REDISCLI_AUTH \
channel-server redis-cli}"
        read -r -a channel_remove <<< \
            "${CHANNEL_REMOVE_SNAPSHOT:-docker exec channel-server rm -rf --}"

        channel_snapshot="$(REDISCLI_AUTH="$channel_password" \
            "${channel_cli[@]}" -p "$channel_port" --no-raw \
            CHANNEL.SNAPSHOT | tr -d '"')"
        case "$channel_snapshot" in
            "$channel_server_dir"/snapshots/*) ;;
            *)
                log "channel snapshot failed: $channel_snapshot"
                exit 1
                ;;
        esac
        channel_relative="${channel_snapshot#"$channel_server_dir"/}"
        channel_local="$CHANNEL_DATA_DIR_HOST/$channel_relative"
        trap '"${channel_remove[@]}" "$channel_snapshot" \
            || log "could not remove $channel_snapshot"' EXIT
        log "channel snapshot $channel_local"

        channel_today="$(date -u +%Y-%m-%d)"
        channel_cutoff="$(date -u -d "-$channel_keep days" +%Y-%m-%d)"
        if [[ "$CHANNEL_BACKUP_TARGET" == *:* ]]; then
            channel_host="${CHANNEL_BACKUP_TARGET%%:*}"
            channel_dir="${CHANNEL_BACKUP_TARGET#*:}"
            # Arguments are built locally on purpose.
            # shellcheck disable=SC2029
            channel_target() { ssh "$channel_host" "$@"; }
        else
            channel_dir="$CHANNEL_BACKUP_TARGET"
            channel_target() { bash -c "$*"; }
        fi
        channel_target "mkdir -p '$channel_dir'"
        channel_previous="$(channel_target "ls -1 '$channel_dir'" \
            | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' \
            | grep -v "^$channel_today\$" | sort | tail -n 1 || true)"
        channel_link=()
        if [[ -n "$channel_previous" ]]; then
            channel_link=(--link-dest="../$channel_previous")
        fi
        rsync -a --delete "${channel_link[@]}" "$channel_local/" \
            "$CHANNEL_BACKUP_TARGET/$channel_today/"
        log "channel backup copied to $CHANNEL_BACKUP_TARGET/$channel_today"

        for channel_old in $(channel_target "ls -1 '$channel_dir'" \
            | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' | sort); do
            if [[ "$channel_old" < "$channel_cutoff" ]]; then
                channel_target "rm -rf -- '$channel_dir/$channel_old'"
                log "pruned channel backup $channel_old"
            fi
        done
    )
fi
