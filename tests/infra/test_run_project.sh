#!/usr/bin/env bash
# Run-scoped compose projects (KTD56).
# Live part: with this run's core stack up (project A), a second run project B with its own owner
# token starts postgres. Tearing B down with another token is refused and leaves B as it was;
# with B's token it removes B's container, network and volume; every A container (same Id and
# StartedAt, still running) and every A volume is unchanged throughout.
# Stub part (docker is a shim that only logs): bad names and tokens are refused before any docker
# call; a run whose make fails tears down exactly its own project, once; an interrupted run
# (SIGINT to its process group, through timeout) still tears down its project from the trap.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
a=${COMPOSE_PROJECT_NAME:-dc-streaming-reference-platform}
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }
work=$(mktemp -d)
b="dc-streaming-reference-platform-run-negctl-$(date -u +%Y%m%dt%H%M%Sz)-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
b_token=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
other_token=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
markers="$repo/docs/evidence/raw/.run-owner"
sleep 0 &
dead_pid=$!
wait "$dead_pid"
cleanup() {
  bash scripts/run_project.sh down "$b" "$b_token" > /dev/null 2>&1 || true  # only B, which this test made
  rm -f "$markers/$b"
  rm -rf "$work"
}
trap cleanup EXIT

state() {  # state PROJECT: sorted "id started running" of its containers, then its volumes
  local ids
  ids=$(docker ps -aq --no-trunc --filter "label=com.docker.compose.project=$1")
  if [ -n "$ids" ]; then
    # shellcheck disable=SC2086
    docker inspect -f '{{.Id}} {{.State.StartedAt}} {{.State.Running}}' $ids | sort
  fi
  docker volume ls -q --filter "label=com.docker.compose.project=$1" | sort
}

before=$(state "$a")
[ -n "$before" ] || { echo "FAIL: project $a has nothing running; run under make test-host" >&2; exit 1; }

# B: one postgres, admitted by the preflight like any start, owned by B's token. The test is B's
# owner: it writes B's marker with the PID of a process that has exited, as a finished run's is.
mkdir -p "$markers"
echo "$b_token $dead_pid" > "$markers/$b"
COMPOSE_PROJECT_NAME=$b SRP_RUN_OWNER=$b_token bash scripts/run_exclusive.sh --starts postgres run-project-selftest -- \
  docker compose -p "$b" --profile core up -d --wait --wait-timeout 120 postgres > "$work/b-up.log" 2>&1 \
  || { cat "$work/b-up.log" >&2; echo "FAIL: could not start project $b" >&2; exit 1; }
b_state=$(state "$b")
grep -q "true$" <<< "$b_state" && grep -q "_postgres-data$" <<< "$b_state" \
  && pass "project $b runs postgres with its own volume" || fail "project $b did not start as expected: $b_state"

set +e
bash scripts/run_project.sh down "$b" "$other_token" > "$work/down-wrong.log" 2>&1
wrong=$?
set -e
[ "$wrong" -eq 3 ] && [ "$(state "$b")" = "$b_state" ] && pass "another token cannot tear $b down, and $b is unchanged" \
  || fail "another token: exit $wrong, $b now: $(state "$b")"

echo "$b_token $$" > "$markers/$b"   # an owner that is still alive
set +e
bash scripts/run_project.sh down "$b" "$b_token" > "$work/down-alive.log" 2>&1
alive=$?
set -e
[ "$alive" -eq 3 ] && [ "$(state "$b")" = "$b_state" ] && pass "$b is refused while its owning run is alive" \
  || fail "alive owner: exit $alive: $(cat "$work/down-alive.log")"
echo "$b_token $dead_pid" > "$markers/$b"

set +e
bash scripts/run_project.sh down "$b" "$b_token" > "$work/down-b.log" 2>&1
down_b=$?
set -e
[ ! -e "$markers/$b" ] && pass "the marker of $b is removed with it" || fail "the marker of $b was left"
[ "$down_b" -eq 0 ] && pass "project $b torn down with its own token" || fail "tearing down $b failed: $(cat "$work/down-b.log")"
[ -z "$(state "$b")" ] && pass "nothing of $b is left" || fail "left of $b: $(state "$b")"
after=$(state "$a")
[ "$after" = "$before" ] && pass "every container and volume of $a is unchanged" \
  || fail "$a changed: before: $before; after: $after"

# Stub part.
mkdir -p "$work/bin"
cat > "$work/bin/docker" <<'SHIM'
#!/usr/bin/env bash
echo "docker $*" >> "$SHIM_LOG"
case "$*" in *" down -v "*) sleep "${SHIM_DOWN_DELAY:-0}" ;; esac
exit 0
SHIM
chmod +x "$work/bin/docker"
shim() { SHIM_LOG="$work/shim.log" PATH="$work/bin:$PATH" "$@"; }

good=dc-streaming-reference-platform-run-ci-20260101t000000z-abcdef
for args in "dc-streaming-reference-platform $b_token" "some-other-project $b_token" "$a-x $b_token" \
            "$good-x $b_token" "$good not-a-token" "$good ${b_token}0"; do
  : > "$work/shim.log"
  set +e
  # shellcheck disable=SC2086
  shim bash scripts/run_project.sh down $args > /dev/null 2>&1
  refused=$?
  set -e
  if [ "$refused" -eq 2 ] && [ ! -s "$work/shim.log" ]; then pass "down refuses '$args' before any docker call"
  else fail "down did not refuse '$args' (exit $refused): $(cat "$work/shim.log")"; fi
done

# A run-pattern project this test does not own (no marker) is refused before any docker call.
: > "$work/shim.log"
set +e
shim bash scripts/run_project.sh down "$good" "$b_token" > /dev/null 2>&1
foreign=$?
set -e
[ "$foreign" -eq 3 ] && [ ! -s "$work/shim.log" ] && pass "a foreign run project (no marker) is refused before any docker call" \
  || fail "foreign run project: exit $foreign: $(cat "$work/shim.log")"

# A run whose make fails tears down exactly its own project, once.
: > "$work/shim.log"
set +e
shim bash scripts/run_project.sh stub no-such-target > "$work/stub.log" 2>&1
stub_status=$?
set -e
project=$(sed -n 's/^run_project: \(dc-[a-z0-9-]*\)$/\1/p' "$work/stub.log")
downs=$(grep -c " down " "$work/shim.log" || true)
if [ "$stub_status" -ne 0 ] && [[ "$project" =~ ^dc-streaming-reference-platform-run-stub- ]] && [ "$downs" -eq 1 ] \
   && grep -q -- "-p $project --profile \* down -v" "$work/shim.log"; then
  pass "a failing run still tears down exactly its own project ($project)"
else
  fail "stub run: exit $stub_status, project '$project', downs $downs: $(cat "$work/shim.log")"
fi

# An interrupted run: SIGINT to its whole process group (as Ctrl-C does) while make sleeps;
# timeout delivers it to the group. The trap tears the project down and the run exits 130.
printf 'sleeper:\n\tsleep 60\n' > "$work/sleeper.mk"
: > "$work/shim.log"
set +e
SHIM_LOG="$work/shim.log" PATH="$work/bin:$PATH" timeout --preserve-status -s INT 5 \
  bash scripts/run_project.sh intr -f "$work/sleeper.mk" sleeper > "$work/intr.log" 2>&1
intr_status=$?
set -e
project=$(sed -n 's/^run_project: \(dc-[a-z0-9-]*\)$/\1/p' "$work/intr.log")
if [ "$intr_status" -eq 130 ] && [[ "$project" =~ ^dc-streaming-reference-platform-run-intr- ]] \
   && grep -q -- "-p $project --profile \* down -v" "$work/shim.log" && grep -q "torn down" "$work/intr.log"; then
  pass "an interrupted run tears down its project from the trap and re-raises SIGINT (exit $intr_status)"
else
  fail "interrupted run: exit $intr_status, project '$project': $(cat "$work/intr.log") / $(cat "$work/shim.log")"
fi

# The three cases below start a run in the background with a long make target that records its
# process group, and act on it while make sleeps.
printf 'long:\n\tps -o pgid= -p $$$$ > "$(PGID_FILE)"; exec sleep 300\n' > "$work/long.mk"
start_long() {  # start_long NAME [DELAY]: sets runner, project, pgid_file
  pgid_file="$work/$1.pgid"
  : > "$work/shim.log"
  rm -f "$pgid_file"
  SHIM_LOG="$work/shim.log" SHIM_DOWN_DELAY="${2:-0}" PATH="$work/bin:$PATH" \
    bash scripts/run_project.sh "$1" -f "$work/long.mk" long PGID_FILE="$pgid_file" > "$work/$1.log" 2>&1 &
  runner=$!
  for _ in $(seq 100); do [ -s "$pgid_file" ] && break; sleep 0.1; done
  project=$(sed -n 's/^run_project: \(dc-[a-z0-9-]*\)$/\1/p' "$work/$1.log")
}

# Liveness is the run's flock, not its PID: with the run's shell SIGKILLed, make still holds the
# lock, so `down` is refused; once make's group is gone, `down` is allowed.
start_long orphan
read -r orphan_token _ < "$markers/$project"
kill -KILL "$runner"
wait "$runner" 2> /dev/null || true
set +e
shim bash scripts/run_project.sh down "$project" "$orphan_token" > "$work/orphan-down-1.log" 2>&1
while_alive=$?
kill -TERM -- "-$(tr -d ' ' < "$pgid_file")"
for _ in $(seq 50); do ps -o pid= -g "$(tr -d ' ' < "$pgid_file")" > /dev/null || break; sleep 0.1; done
shim bash scripts/run_project.sh down "$project" "$orphan_token" > "$work/orphan-down-2.log" 2>&1
after_exit=$?
set -e
if [ "$while_alive" -eq 3 ] && grep -q "still holds its lock" "$work/orphan-down-1.log" && [ "$after_exit" -eq 0 ] \
   && [ ! -e "$markers/$project" ]; then
  pass "down is refused while an orphaned make holds the run's lock, allowed once it exits"
else
  fail "orphaned run: refused $while_alive ($(cat "$work/orphan-down-1.log")), then $after_exit ($(cat "$work/orphan-down-2.log"))"
fi

# TERM reaches the trap at once: the run tears down within seconds, not after make's 300 s.
start_long prompt
began=$(date +%s)
kill -TERM "$runner"
set +e
wait "$runner"
prompt_status=$?
set -e
took=$(( $(date +%s) - began ))
if [ "$prompt_status" -eq 143 ] && [ "$took" -le 15 ] && grep -q "torn down" "$work/prompt.log" \
   && ! ps -o pid= -g "$(tr -d ' ' < "$pgid_file")" > /dev/null; then
  pass "TERM during a long target tears down in ${took}s and stops make (exit 143)"
else
  fail "prompt TERM: exit $prompt_status after ${took}s: $(cat "$work/prompt.log")"
fi

# A second TERM during the teardown (the down takes 4 s here) does not cut it short.
start_long secondterm 4
kill -TERM "$runner"
for _ in $(seq 50); do grep -q "tearing down" "$work/secondterm.log" && break; sleep 0.1; done
sleep 1
kill -TERM "$runner" 2> /dev/null || true
set +e
wait "$runner"
second_status=$?
set -e
downs=$(grep -c " down -v " "$work/shim.log" || true)
if [ "$second_status" -eq 143 ] && grep -q "torn down" "$work/secondterm.log" && [ "$downs" -eq 1 ] \
   && [ ! -e "$markers/$project" ]; then
  pass "a TERM during the teardown is ignored: it finishes and leaves nothing"
else
  fail "second TERM: exit $second_status, downs $downs: $(cat "$work/secondterm.log")"
fi

# Live: a run killed (SIGTERM to its group) after its make started postgres: the project is gone.
printf 'killed:\n\tbash scripts/run_exclusive.sh --starts postgres run-project-killtest -- docker compose --profile core up -d --wait --wait-timeout 120 postgres\n\tsleep 300\n' \
  > "$work/killed.mk"
set +e
timeout --preserve-status -s TERM 60 bash scripts/run_project.sh kill -f "$work/killed.mk" killed > "$work/kill.log" 2>&1
kill_status=$?
set -e
project=$(sed -n 's/^run_project: \(dc-[a-z0-9-]*\)$/\1/p' "$work/kill.log")
started=$(grep -c "run-project-killtest" "$work/kill.log" || true)
if [ "$kill_status" -eq 143 ] && [ -n "$project" ] && [ "$started" -gt 0 ] && [ -z "$(state "$project")" ] \
   && [ -z "$(docker network ls -q --filter "label=com.docker.compose.project=$project")" ] && [ ! -e "$markers/$project" ]; then
  pass "a run killed mid-make leaves nothing of $project (exit $kill_status)"
else
  fail "killed run: exit $kill_status, project '$project', left: $(state "$project"): $(tail -5 "$work/kill.log")"
fi
[ "$(state "$a")" = "$before" ] && pass "and $a is still unchanged" || fail "$a changed after the killed run"

[ "$failures" -eq 0 ] || { echo "test_run_project: $failures failure(s)" >&2; exit 1; }
echo "test_run_project: passed"
