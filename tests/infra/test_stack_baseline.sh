#!/usr/bin/env bash
# The refusal branches of scripts/stack_baseline.sh (KTD45, KTD50), each with a control. A copy of
# the script runs in a temporary directory against a docker shim that serves container states,
# identities and memory.events from files, so no container is touched.
set -euo pipefail
shopt -s inherit_errexit
unset COMPOSE_PROJECT_NAME  # the copy under test always works on the interactive project

repo=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }

mkdir -p "$work/bin" "$work/repo/scripts" "$work/repo/docs/evidence/raw"
cp "$repo/scripts/stack_baseline.sh" "$work/repo/scripts/"
state="$work/state"
# The shim, from files under $STATE:
#   running          "service id" per running container
#   state.ID         "Running OOMKilled ExitCode" (no file: the container was removed)
#   ident.ID         "service id started_at restart_count"
cat > "$work/bin/docker" <<'EOF'
#!/usr/bin/env bash
args="$*"
case "$args" in
  *State.Running*)
    f="$STATE/state.${!#}"; [ -f "$f" ] || { echo "Error: No such object" >&2; exit 1; }; cat "$f" ;;
  *Config.Labels*)
    for id in "${@:4}"; do cat "$STATE/ident.$id"; done ;;
  "ps "*service=*)
    svc=${args##*service=}; awk -v s="$svc" '$1 == s {print $2}' "$STATE/running" ;;
  "ps "*)
    awk '{print $2}' "$STATE/running" ;;
  compose*) : ;;
  *) echo "docker shim: unexpected: $args" >&2; exit 9 ;;
esac
EOF
chmod +x "$work/bin/docker"
script="$work/repo/scripts/stack_baseline.sh"
baseline="$work/repo/docs/evidence/raw/.stack-baseline-dc-streaming-reference-platform"
accepted="$work/repo/docs/evidence/raw/stack-baseline-accepted.log"

reset() {  # reset BASELINE_LINE RUNNING_IDENT_LINE: one kafka container, cgroup events all zero
  rm -rf "$state" "$work/cgroup"
  mkdir -p "$state" "$work/cgroup/docker/K1" "$work/cgroup/docker/K2"
  printf '%s\n' "$1" > "$baseline"
  : > "$accepted"
  read -r svc id _ <<< "$2"
  echo "$svc $id" > "$state/running"
  echo "$2" > "$state/ident.$id"
  printf 'low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\n' > "$work/cgroup/docker/$id/memory.events"
}
run() {  # run ARGS...: sets status and output
  set +e
  output=$(STATE="$state" SRP_CGROUP_ROOT="$work/cgroup" PATH="$work/bin:$PATH" bash "$script" "$@" 2>&1)
  status=$?
  set -e
}
expect() {  # expect NAME WANT_STATUS TEXT: WANT_STATUS 0 = succeeds, 1 = refused with TEXT
  if [ "$2" = 0 ] && [ "$status" -eq 0 ]; then pass "$1"
  elif [ "$2" = 1 ] && [ "$status" -ne 0 ] && [[ "$output" == *"$3"* ]]; then pass "$1"
  else fail "$1: exit $status: $output"; fi
}

# up: a baseline container that is not running must have stopped cleanly.
for case in "true 137 refuse" "false 137 refuse" "false 1 refuse" "false 0 allow" "false 143 allow"; do
  read -r oom code verdict <<< "$case"
  reset "kafka K1 2026-01-01T00:00:00Z 0" "kafka K2 2026-01-02T00:00:00Z 0"
  echo "false $oom $code" > "$state/state.K1"
  run up --profile core
  if [ "$verdict" = refuse ]; then expect "up refuses OOMKilled=$oom exit $code" 1 "stopped abnormally"
  else expect "up allows OOMKilled=$oom exit $code" 0 ""; fi
done
reset "kafka K1 2026-01-01T00:00:00Z 0" "kafka K2 2026-01-02T00:00:00Z 0"
run up --profile core   # K1 has no state file: removed
expect "up allows a removed container" 0 ""
if grep -q "dc-streaming-reference-platform removed kafka K1" "$accepted"; then pass "up records the removed container in the accepted log"
else fail "up did not record the removed container: $(cat "$accepted")"; fi

# pre-action: identity must equal the baseline, memory.events must be zero.
reset "kafka K1 2026-01-01T00:00:00Z 0" "kafka K1 2026-01-01T00:00:00Z 0"
run pre-action kafka "$work/pre.txt"
expect "pre-action passes at the baseline with zero events" 0 ""
reset "kafka K1 2026-01-01T00:00:00Z 0" "kafka K1 2026-01-03T00:00:00Z 1"
run pre-action kafka "$work/pre.txt"
expect "pre-action refuses an identity that left its baseline" 1 "not its baseline"
reset "kafka K1 2026-01-01T00:00:00Z 0" "kafka K1 2026-01-01T00:00:00Z 0"
printf 'max 1\noom 0\noom_kill 0\n' > "$work/cgroup/docker/K1/memory.events"
run pre-action kafka "$work/pre.txt"
expect "pre-action refuses non-zero memory.events" 1 "memory.events before the deliberate action"

# accept: same Id, new StartedAt, exactly DELTA restarts.
pre_line="kafka K1 2026-01-01T00:00:00Z 0"
for case in "K1 2026-01-05T00:00:00Z 1 1 accept -" \
            "K1 2026-01-01T00:00:00Z 0 0 refuse did-not-restart" \
            "K2 2026-01-05T00:00:00Z 0 0 refuse was-recreated" \
            "K1 2026-01-05T00:00:00Z 2 1 refuse by-policy"; do
  read -r id started restarts delta verdict text <<< "$case"
  reset "$pre_line" "kafka $id $started $restarts"
  printf '%s\nmax 0 oom 0 oom_kill 0\n' "$pre_line" > "$work/pre.txt"
  run accept kafka "test" "$work/pre.txt" "$delta"
  if [ "$verdict" = accept ]; then
    expect "accept takes a restart with delta $delta" 0 ""
    grep -q "dc-streaming-reference-platform accepted kafka K1 2026-01-05T00:00:00Z 1" "$accepted" || fail "accept did not log the restart"
  else
    expect "accept refuses: ${text//-/ }" 1 "${text//-/ }"
  fi
done

[ "$failures" -eq 0 ] || { echo "test_stack_baseline: $failures failure(s)" >&2; exit 1; }
echo "test_stack_baseline: passed"
