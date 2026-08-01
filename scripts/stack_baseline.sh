#!/usr/bin/env bash
# Container identity baseline (KTD45). A container that restarts or is recreated gets a new
# cgroup, so its memory.events start again from zero; the baseline makes that visible.
#   snapshot                  print "service id started_at restart_count" for this project's containers
#   up PROFILE_ARGS...        snapshot, `docker compose PROFILE_ARGS up -d --wait`, then record in the
#                             baseline only the containers this start created or started; a container
#                             that changed before it (outside make up) keeps its old entry and fails
#                             check_compose (container_replaced)
#   accept SERVICE REASON     a scenario restarted SERVICE on purpose: take its current identity and
#                             log the reason
# The baseline is docs/evidence/raw/.stack-baseline; docker_facts.sh copies it into each facts dir.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
baseline="$repo/docs/evidence/raw/.stack-baseline"
accepted="$repo/docs/evidence/raw/stack-baseline-accepted.log"
project=dc-streaming-reference-platform
mkdir -p "$repo/docs/evidence/raw"
touch "$baseline"

snapshot() {
  local ids
  ids=$(docker ps -q --no-trunc --filter "label=com.docker.compose.project=$project")
  [ -z "$ids" ] && return 0
  # shellcheck disable=SC2086
  docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}} {{.Id}} {{.State.StartedAt}} {{.RestartCount}}' $ids | sort
}

entry() { awk -v s="$1" '$1 == s' "$2"; }

case "${1:-}" in
  snapshot)
    snapshot ;;
  up)
    shift
    before=$(mktemp)
    after=$(mktemp)
    trap 'rm -f "$before" "$after"' EXIT
    snapshot > "$before"
    docker compose --project-directory "$repo" -f "$repo/compose.yaml" "$@" up -d --wait --wait-timeout 300
    snapshot > "$after"
    updated=$(mktemp)
    while read -r service id started restarts; do
      old=$(entry "$service" "$baseline")
      pre=$(entry "$service" "$before")
      if [ -z "$old" ] || [ "$pre" != "$service $id $started $restarts" ]; then
        echo "$service $id $started $restarts" >> "$updated"   # new, or created/started by this up
      else
        echo "$old" >> "$updated"                               # unchanged by this up: keep the record
      fi
    done < "$after"
    # services not running now keep their entries (stopped extras are not a failure)
    awk 'NR == FNR {seen[$1] = 1; next} !($1 in seen)' "$updated" "$baseline" >> "$updated"
    sort "$updated" > "$baseline"
    rm -f "$updated"
    echo "stack baseline:"
    cat "$baseline" ;;
  accept)
    service=${2:?usage: accept SERVICE REASON}
    reason=${3:?usage: accept SERVICE REASON}
    current=$(snapshot | awk -v s="$service" '$1 == s')
    [ -n "$current" ] || { echo "stack_baseline: $service is not running" >&2; exit 1; }
    { awk -v s="$service" '$1 != s' "$baseline"; echo "$current"; } | sort > "$baseline.new"
    mv "$baseline.new" "$baseline"
    echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) accepted $current: $reason" >> "$accepted" ;;
  *)
    echo "usage: stack_baseline.sh snapshot | up PROFILE_ARGS... | accept SERVICE REASON" >&2
    exit 2 ;;
esac
