#!/usr/bin/env bash
# Copy the layered env files to a scraper host.
#
#   scripts/push_env.sh <ssh-host> [--restart] [--no-secrets] [--dry-run]
#
# The copies land in $ENV_DEST on the host (default ~/src/scrape-python)
# mode 0600. --restart then recreates every service with the same
# --env-file flags the compose file documents. Run from the checkout
# that holds the canonical .env.base / .env.secrets / .env.host.
set -euo pipefail

host=${1:-}
if [[ -z ${host} ]]; then
    echo "usage: $0 <ssh-host> [--restart] [--no-secrets] [--dry-run]" >&2
    exit 2
fi
shift

restart=0
secrets=1
dry_run=0
for argument in "$@"; do
    case ${argument} in
        --restart) restart=1 ;;
        --no-secrets) secrets=0 ;;
        --dry-run) dry_run=1 ;;
        *) echo "unknown option: ${argument}" >&2; exit 2 ;;
    esac
done

dest=${ENV_DEST:-~/src/scrape-python}
files=(.env.base .env.host)
if [[ ${secrets} -eq 1 ]]; then
    files=(.env.base .env.secrets .env.host)
fi
for file in "${files[@]}"; do
    if [[ ! -f ${file} ]]; then
        echo "missing ${file}; run tools/split_env.py first" >&2
        exit 1
    fi
done

rsync_args=(-av --chmod=F600)
if [[ ${dry_run} -eq 1 ]]; then
    rsync_args=(-avn --chmod=F600)
fi
rsync "${rsync_args[@]}" "${files[@]}" "${host}:${dest}/"

if [[ ${dry_run} -eq 1 ]]; then
    exit 0
fi
ssh "${host}" "cd ${dest} && test -s .env.base && test -s .env.host"

if [[ ${restart} -eq 1 ]]; then
    ssh "${host}" "cd ${dest} && docker compose \
        --env-file .env.secrets --env-file .env.host up -d"
fi
