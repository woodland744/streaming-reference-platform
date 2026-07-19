#!/usr/bin/env bash
# Run one command against the shared stack, never alongside another runner (KTD13), and
# never when the running dc containers plus dev's limits would exceed the track budget.
# Output goes to docs/evidence/raw/<name>-<timestamp>.log; the last lines are echoed.
# Usage: bash scripts/run_exclusive.sh NAME -- COMMAND [ARGS...]
# Exit: the command's status; 3 if another runner holds the lock or a dev container of this
# repo is running; 4 if starting dev would break the budget.
#
# The lock (flock on RUN_EXCLUSIVE_LOCK, default docs/evidence/raw/.run_exclusive.lock) is
# held for the whole command. A command that itself calls run_exclusive.sh runs under the
# outer lock: RUN_EXCLUSIVE_HOLDER names the holder, and the inner call skips the lock.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
name=${1:?usage: run_exclusive.sh NAME -- COMMAND [ARGS...]}
shift
[ "${1:-}" = "--" ] && shift
[ $# -gt 0 ] || { echo "run_exclusive: no command given" >&2; exit 2; }
BUDGET_CPUS=3.0
BUDGET_MIB=5120

mkdir -p "$repo/docs/evidence/raw"
if [ -z "${RUN_EXCLUSIVE_HOLDER:-}" ]; then
  exec 9> "${RUN_EXCLUSIVE_LOCK:-$repo/docs/evidence/raw/.run_exclusive.lock}"
  if ! flock -n 9; then
    echo "run_exclusive: another runner holds the lock; not starting $name" >&2
    exit 3
  fi
  export RUN_EXCLUSIVE_HOLDER="$name"
fi

active=$(docker ps -q --filter label=jobs.repo=streaming-reference-platform \
  --filter label=com.docker.compose.service=dev)
if [ -n "$active" ]; then
  echo "run_exclusive: another dev runner is active ($(echo $active)); not starting $name" >&2
  exit 3
fi

# Running dc limits (every repo of the track) plus the dev service's own limits.
running=$(docker ps -q --filter label=jobs.team=dc)
# shellcheck disable=SC2086
limits=$( [ -z "$running" ] || docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' $running)
dev=$(docker compose --project-directory "$repo" -f "$repo/compose.yaml" --profile tools config --format json dev)
dev_cpus=$(printf '%s\n' "$dev" | sed -n 's/^ *"cpus": *\([0-9.]*\),*$/\1/p' | head -n 1)
dev_mem=$(printf '%s\n' "$dev" | sed -n 's/^ *"mem_limit": *"\{0,1\}\([0-9]*\)"\{0,1\},*$/\1/p' | head -n 1)
[ -n "$dev_cpus" ] && [ -n "$dev_mem" ] || { echo "run_exclusive: cannot read dev's limits" >&2; exit 2; }
verdict=$(printf '%s\n' "$limits" | awk -v dc="$dev_cpus" -v dm="$dev_mem" -v bc="$BUDGET_CPUS" -v bm="$BUDGET_MIB" '
  NF == 2 { cpus += $1 / 1e9; mib += $2 / 1048576 }
  END {
    cpus += dc; mib += dm / 1048576
    printf "%s %.2f CPUs and %.0f MiB with dev (budget %.2f CPUs, %d MiB)\n",
      (cpus > bc + 1e-9 || mib > bm) ? "over" : "ok", cpus, mib, bc, bm
  }')
if [ "${verdict%% *}" = over ]; then
  echo "run_exclusive: running dc containers would hold ${verdict#over }; not starting $name" >&2
  exit 4
fi

log="$repo/docs/evidence/raw/$name-$(date -u +%Y%m%dT%H%M%SZ).log"
set +e
"$@" > "$log" 2>&1
status=$?
set -e
tail -n 15 "$log"
echo "budget: ${verdict#ok }"
echo "log: $log"
echo "exit: $status"
exit "$status"
