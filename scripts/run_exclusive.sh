#!/usr/bin/env bash
# Run one command against the shared stack, never alongside another dev runner (KTD13).
# Output goes to docs/evidence/raw/<name>-<timestamp>.log; the last lines are echoed.
# Usage: bash scripts/run_exclusive.sh NAME -- COMMAND [ARGS...]
# Exit: the command's status, 3 if another dev container of this repo is running.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
name=${1:?usage: run_exclusive.sh NAME -- COMMAND [ARGS...]}
shift
[ "${1:-}" = "--" ] && shift
[ $# -gt 0 ] || { echo "run_exclusive: no command given" >&2; exit 2; }

active=$(docker ps -q --filter label=jobs.repo=streaming-reference-platform \
  --filter label=com.docker.compose.service=dev)
if [ -n "$active" ]; then
  echo "run_exclusive: another dev runner is active ($(echo $active)); not starting $name" >&2
  exit 3
fi

mkdir -p "$repo/docs/evidence/raw"
log="$repo/docs/evidence/raw/$name-$(date -u +%Y%m%dT%H%M%SZ).log"
set +e
"$@" > "$log" 2>&1
status=$?
set -e
tail -n 15 "$log"
echo "log: $log"
echo "exit: $status"
exit "$status"
