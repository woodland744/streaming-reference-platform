#!/usr/bin/env bash
# Run one command against the shared stack, never alongside another runner (KTD13), and
# never when the running dc containers plus the services it starts would exceed the track
# budget (KTD26). Output goes to docs/evidence/raw/<name>-<timestamp>.log; the last lines
# are echoed.
# Usage: bash scripts/run_exclusive.sh [--starts "SERVICE..."] NAME -- COMMAND [ARGS...]
#   --starts  the compose services COMMAND starts (default: dev). Services already running
#             are not counted twice. `make up` and `make up-core` pass their profiles' services.
# Exit: the command's status; 3 if another runner holds the lock or a dev container of this
# repo is running; 4 if the start would break the budget or a dc container has no limit.
#
# The lock (flock on RUN_EXCLUSIVE_LOCK, default docs/evidence/raw/.run_exclusive.lock) is
# held for the whole command. A command that itself calls run_exclusive.sh runs under the
# outer lock: when RUN_EXCLUSIVE_HOLDER is set and the inherited fd 9 is that lock file, the
# inner call runs `flock -n 9` on it, which succeeds only because this open file description
# already holds the lock (flock locks belong to the description, which fd 9 shares with the
# outer call). Anything else takes the lock normally.
set -euo pipefail
# Command substitutions keep set -e (KTD55); a function called from if, &&, || or ! does not,
# so such calls go through ( set -e; ... ) with the status read outside the condition.
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
starts=dev
if [ "${1:-}" = "--starts" ]; then
  starts=${2:?--starts needs a service list}
  shift 2
fi
name=${1:?usage: run_exclusive.sh [--starts "SERVICE..."] NAME -- COMMAND [ARGS...]}
shift
[ "${1:-}" = "--" ] && shift
[ $# -gt 0 ] || { echo "run_exclusive: no command given" >&2; exit 2; }
BUDGET_CPUS=3.0
BUDGET_MIB=5120
project=${COMPOSE_PROJECT_NAME:-dc-streaming-reference-platform}  # the project COMMAND starts in (KTD56)
lockfile=${RUN_EXCLUSIVE_LOCK:-$repo/docs/evidence/raw/.run_exclusive.lock}

mkdir -p "$repo/docs/evidence/raw"
touch "$lockfile"
if [ -z "${RUN_EXCLUSIVE_HOLDER:-}" ] || ! [ /proc/$$/fd/9 -ef "$lockfile" ]; then
  exec 9> "$lockfile"
fi
if ! flock -n 9; then
  echo "run_exclusive: another runner holds the lock; not starting $name" >&2
  exit 3
fi
export RUN_EXCLUSIVE_HOLDER="$name"

active=$(docker ps -q --filter label=jobs.repo=streaming-reference-platform \
  --filter label=com.docker.compose.service=dev)
if [ -n "$active" ]; then
  echo "run_exclusive: another dev runner is active ($(echo $active)); not starting $name" >&2
  exit 3
fi

# Limits of every running dc container (all repos of the track share the budget), then of
# each service to start that is not already running in this project.
running=$(docker ps -q --filter label=jobs.team=dc)
# shellcheck disable=SC2086
limits=$( [ -z "$running" ] || docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.Name}}' $running)
up=" $(docker ps --filter "label=com.docker.compose.project=$project" \
  --format '{{.Label "com.docker.compose.service"}}' | tr '\n' ' ') "
new=""
for svc in $starts; do
  case "$up" in *" $svc "*) ;; *) new+="$svc " ;; esac
done
if [ -n "$new" ]; then
  # shellcheck disable=SC2086
  config=$(docker compose --project-directory "$repo" -f "$repo/compose.yaml" --profile '*' \
    config --format json $new)
  for svc in $new; do
    block=$(printf '%s\n' "$config" | awk -v s="    \"$svc\": {" '$0 == s {on = 1} on {print} on && $0 == "    }," {exit} on && $0 == "    }" {exit}')
    cpus=$(printf '%s\n' "$block" | sed -n 's/^ *"cpus": *\([0-9.]*\),*$/\1/p' | head -n 1)
    mem=$(printf '%s\n' "$block" | sed -n 's/^ *"mem_limit": *"\{0,1\}\([0-9]*\)"\{0,1\},*$/\1/p' | head -n 1)
    [ -n "$cpus" ] && [ -n "$mem" ] || { echo "run_exclusive: cannot read the limits of $svc" >&2; exit 2; }
    limits+=$'\n'"$(awk -v c="$cpus" 'BEGIN {printf "%d", c * 1e9}') $mem start:$svc"
  done
fi
verdict=$(printf '%s\n' "$limits" | awk -v bc="$BUDGET_CPUS" -v bm="$BUDGET_MIB" '
  NF >= 2 {
    if ($1 == 0 || $2 == 0) uncapped = uncapped " " $3
    cpus += $1 / 1e9; mib += $2 / 1048576
  }
  END {
    state = uncapped != "" ? "uncapped" : (cpus > bc + 1e-9 || mib > bm) ? "over" : "ok"
    printf "%s %.2f CPUs and %.0f MiB with the start (budget %.2f CPUs, %d MiB)%s\n",
      state, cpus, mib, bc, bm, uncapped != "" ? "; no limit:" uncapped : ""
  }')
case "${verdict%% *}" in
  over)
    echo "run_exclusive: running dc containers would hold ${verdict#over }; not starting $name" >&2
    exit 4 ;;
  uncapped)
    echo "run_exclusive: a running dc container has no CPU or memory limit (${verdict#*; }); not starting $name" >&2
    exit 4 ;;
esac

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
