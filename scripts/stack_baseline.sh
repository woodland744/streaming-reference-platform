#!/usr/bin/env bash
# Container identity baseline (KTD45, KTD50). A container that restarts or is recreated gets a
# new cgroup, so its memory.events start again from zero; the baseline makes that visible.
#   snapshot                  print "service id started_at restart_count" for this project's
#                             running containers
#   up PROFILE_ARGS...        refuse if a baseline container died abnormally (OOM-killed, or an
#                             exit code other than 0 or 143); otherwise snapshot,
#                             `docker compose PROFILE_ARGS up -d --wait`, and record in the baseline
#                             only the containers this start created or started. A container that
#                             changed before it (outside make up) keeps its old entry and fails
#                             check_compose (container_replaced).
#   pre-action SERVICE OUT    before a deliberate restart: SERVICE's identity must equal its
#                             baseline entry and its memory.events max/oom/oom_kill must be 0;
#                             writes both to OUT (the evidence the restart is about to discard)
#   accept SERVICE REASON PRE DELTA
#                             after the deliberate restart: the same container (Id unchanged), a
#                             new StartedAt and exactly DELTA more restart-policy restarts than in
#                             PRE; then take its identity and log the reason
# The baseline is docs/evidence/raw/.stack-baseline-<project>, one per compose project (the
# interactive one, or a run project from run_project.sh, KTD56); docker_facts.sh copies the
# current project's into each facts dir.
set -euo pipefail
# Command substitutions keep set -e (KTD55); a function called from if, &&, || or ! does not,
# so such calls go through ( set -e; ... ) with the status read outside the condition.
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
project=${COMPOSE_PROJECT_NAME:-dc-streaming-reference-platform}
baseline="$repo/docs/evidence/raw/.stack-baseline-$project"
accepted="$repo/docs/evidence/raw/stack-baseline-accepted.log"
cgroup_root=${SRP_CGROUP_ROOT:-/sys/fs/cgroup}  # tests/infra/test_stack_baseline.sh points it elsewhere
mkdir -p "$repo/docs/evidence/raw"
touch "$baseline"
fail() { echo "stack_baseline: $*" >&2; exit 1; }

inspect() {  # inspect ID...: "service id started_at restart_count" per container
  docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}} {{.Id}} {{.State.StartedAt}} {{.RestartCount}}' "$@"
}
snapshot() {
  local ids
  ids=$(docker ps -q --no-trunc --filter "label=com.docker.compose.project=$project")
  [ -z "$ids" ] && return 0
  # shellcheck disable=SC2086
  inspect $ids | sort
}
container_of() {
  docker ps -aq --no-trunc --filter "label=com.docker.compose.project=$project" \
    --filter "label=com.docker.compose.service=$1" | head -n 1
}
entry() { awk -v s="$1" '$1 == s' "$2"; }
cgroup_events() {  # SERVICE: "max N oom N oom_kill N" from the running container's cgroup
  local id cg
  id=$(container_of "$1")
  cg=$(ls -d "$cgroup_root"/system.slice/docker-"$id".scope 2>/dev/null || ls -d "$cgroup_root"/docker/"$id")
  awk '$1 == "max" || $1 == "oom" || $1 == "oom_kill" {printf "%s%s %s", (n++ ? " " : ""), $1, $2} END {print ""}' \
    "$cg/memory.events"
}

case "${1:-}" in
  snapshot)
    snapshot ;;
  up)
    shift
    # A baseline container that is not running must have stopped cleanly; an OOM kill or a crash
    # would otherwise be laundered into a fresh baseline entry by this start.
    while read -r service id _; do
      [ -n "$service" ] || continue
      state=$(docker inspect -f '{{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}' "$id" 2>/dev/null || true)
      if [ -z "$state" ]; then
        # Removed (make down): its exit can no longer be judged, so the log says so.
        now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
        echo "$now $project removed $service $id: gone before this up; its exit was not judged" >> "$accepted"
        continue
      fi
      read -r running oom code <<< "$state"
      if [ "$running" = false ] && { [ "$oom" = true ] || { [ "$code" != 0 ] && [ "$code" != 143 ]; }; }; then
        fail "$service ($id) stopped abnormally (OOMKilled=$oom, exit $code); inspect it before starting the stack again"
      fi
    done < "$baseline"
    before=$(mktemp)
    after=$(mktemp)
    trap 'rm -f "$before" "$after"' EXIT
    snapshot > "$before"
    # stdin from /dev/null: a question from compose (e.g. a volume whose labels changed) fails the
    # start instead of waiting forever for an answer
    docker compose --project-directory "$repo" -f "$repo/compose.yaml" "$@" up -d --wait --wait-timeout 300 < /dev/null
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
  pre-action)
    service=${2:?usage: pre-action SERVICE OUT}
    out=${3:?usage: pre-action SERVICE OUT}
    current=$(snapshot | awk -v s="$service" '$1 == s')
    [ -n "$current" ] || fail "$service is not running"
    recorded=$(entry "$service" "$baseline")
    [ "$current" = "$recorded" ] || \
      fail "$service is '$current', not its baseline '$recorded'; an unexplained change came first"
    events=$(cgroup_events "$service")
    [ "$events" = "max 0 oom 0 oom_kill 0" ] || fail "$service memory.events before the deliberate action: $events"
    printf '%s\n%s\n' "$current" "$events" > "$out"
    echo "pre-action $service: $current; $events" ;;
  accept)
    service=${2:?usage: accept SERVICE REASON PRE DELTA}
    reason=${3:?usage: accept SERVICE REASON PRE DELTA}
    pre_file=${4:?usage: accept SERVICE REASON PRE DELTA}
    delta=${5:?usage: accept SERVICE REASON PRE DELTA}
    read -r _ pre_id pre_started pre_restarts < "$pre_file"
    recorded=$(entry "$service" "$baseline")
    [ "$recorded" = "$service $pre_id $pre_started $pre_restarts" ] || \
      fail "the baseline for $service changed since pre-action"
    current=$(snapshot | awk -v s="$service" '$1 == s')
    [ -n "$current" ] || fail "$service is not running"
    read -r _ id started restarts <<< "$current"
    [ "$id" = "$pre_id" ] || fail "$service was recreated ($pre_id -> $id), not restarted"
    [ "$started" != "$pre_started" ] || fail "$service did not restart"
    [ "$((restarts - pre_restarts))" = "$delta" ] || \
      fail "$service restarted $((restarts - pre_restarts)) time(s) by policy, expected $delta"
    { awk -v s="$service" '$1 != s' "$baseline"; echo "$current"; } | sort > "$baseline.new"
    mv "$baseline.new" "$baseline"
    now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    pre_line=$(tail -n 1 "$pre_file")
    echo "$now $project accepted $current (pre: $pre_line): $reason" >> "$accepted" ;;
  *)
    echo "usage: stack_baseline.sh snapshot | up PROFILE_ARGS... | pre-action SERVICE OUT | accept SERVICE REASON PRE DELTA" >&2
    exit 2 ;;
esac
