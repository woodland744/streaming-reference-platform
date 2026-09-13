#!/usr/bin/env bash
# Host-side test for scripts/run_exclusive.sh (needs the Docker CLI, so it cannot run in dev).
# Needs the core profile running (make test-host starts it). Starts its own holder
# containers and lock holder, and removes only those.
set -euo pipefail
# Command substitutions keep set -e (KTD55); a function called from if, &&, || or ! does not,
# so such calls go through ( set -e; ... ) with the status read outside the condition.
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
fail() { echo "FAIL: $*" >&2; exit 1; }
holders=()
# A private lock file, so the wrapper under test takes a lock of its own even when
# make test-host runs this script under an outer run_exclusive.sh.
lockdir=$(mktemp -d "$repo/docs/evidence/raw/exclusive-selftest.XXXXXX")
lock="$lockdir/lock"
# flock -o keeps the lock in the flock process only, so killing it releases the lock.
release_lock() {
  [ -n "${lock_pid:-}" ] || return 0
  pkill -P "$lock_pid" 2> /dev/null || true
  kill "$lock_pid" 2> /dev/null || true
  wait "$lock_pid" 2> /dev/null || true
  lock_pid=
}
cleanup() {
  [ ${#holders[@]} -eq 0 ] || docker rm -f "${holders[@]}" > /dev/null
  release_lock
  rm -f "$lock" && rmdir "$lockdir"
}
trap cleanup EXIT
wrapper() { env -u RUN_EXCLUSIVE_HOLDER RUN_EXCLUSIVE_LOCK="$lock" bash scripts/run_exclusive.sh "$@"; }
expect_refusal() {  # expected-status expected-message [--starts "SERVICES"]
  local want=$1 text=$2
  shift 2
  set +e
  msg=$(wrapper "$@" exclusive-selftest -- echo should-not-run 2>&1)
  status=$?
  set -e
  [ "$status" -eq "$want" ] || fail "expected exit $want, got $status: $msg"
  case "$msg" in *"$text"*) ;; *) fail "expected '$text' in: $msg" ;; esac
  case "$msg" in *should-not-run*) fail "the command ran: $msg" ;; esac
}

kafka=$(docker ps -q --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME:-dc-streaming-reference-platform}" \
  --filter label=com.docker.compose.service=kafka)
[ -n "$kafka" ] || fail "start the core profile first (make up-core)"

# 1. With nothing else running, the command runs and its output lands in a log file.
out=$(wrapper exclusive-selftest -- echo hello-from-runner) || fail "free run exited $?"
log=$(printf '%s\n' "$out" | sed -n 's/^log: //p')
[ -f "$log" ] || fail "no log file reported: $out"
grep -qx hello-from-runner "$log" || fail "log $log lacks the command output"

# 2. A failing command's exit status is passed through.
set +e
wrapper exclusive-selftest -- sh -c 'exit 7' > /dev/null
status=$?
set -e
[ "$status" -eq 7 ] || fail "expected exit 7 from the wrapped command, got $status"

# 3. While another process holds the lock, the wrapper refuses before checking anything else.
flock -o "$lock" sleep 60 &
lock_pid=$!
for _ in $(seq 50); do
  flock -n "$lock" true 2> /dev/null || break
  sleep 0.1
done
expect_refusal 3 "another runner holds the lock"
# RUN_EXCLUSIVE_HOLDER alone does not skip the lock: fd 9 must really be the lock file.
set +e
msg=$(RUN_EXCLUSIVE_HOLDER=forged RUN_EXCLUSIVE_LOCK="$lock" \
  bash scripts/run_exclusive.sh exclusive-selftest -- echo should-not-run 2>&1 9>&-)
status=$?
set -e
[ "$status" -eq 3 ] || fail "a forged RUN_EXCLUSIVE_HOLDER skipped the lock: exit $status: $msg"
# Even with fd 9 open on the lock file, a description that does not hold the lock cannot skip it.
set +e
msg=$(RUN_EXCLUSIVE_HOLDER=forged RUN_EXCLUSIVE_LOCK="$lock" \
  bash scripts/run_exclusive.sh exclusive-selftest -- echo should-not-run 2>&1 9>"$lock")
status=$?
set -e
[ "$status" -eq 3 ] || fail "fd 9 on the lock file without holding it skipped the lock: exit $status: $msg"
release_lock

# 3b. A genuine nested call runs under the outer lock instead of refusing.
out=$(wrapper exclusive-selftest -- env RUN_EXCLUSIVE_LOCK="$lock" \
  bash scripts/run_exclusive.sh exclusive-selftest-inner -- echo nested-ran) || fail "nested run exited $?: $out"
outer_log=$(printf '%s\n' "$out" | sed -n 's/^log: //p' | tail -n 1)
inner_log=$(sed -n 's/^log: //p' "$outer_log")
[ -f "$inner_log" ] || fail "no inner log in $outer_log: $out"
grep -qx nested-ran "$inner_log" || fail "the inner command did not run under the outer lock: $out"

# 4. While another labelled dev container runs, the wrapper refuses to start.
holders+=("$(docker compose run -d --rm --no-deps dev sleep 120)")
expect_refusal 3 "another dev runner is active"
# make up and make up-core use the same guard.
expect_refusal 3 "another dev runner is active" --starts "prometheus grafana"
docker rm -f "${holders[@]}" > /dev/null
holders=()

# 5a. Services already running are not counted twice: core plus core is still 1.80 CPUs.
out=$(wrapper --starts "kafka postgres flink-jobmanager flink-taskmanager" exclusive-selftest -- true) \
  || fail "starting the running core was refused: $out"
case "$out" in *"budget: 1.80 CPUs and 3264 MiB"*) ;; *) fail "unexpected budget line: $out" ;; esac

# 5b. A running dc container missing either limit makes every start refuse.
for limits in "" "--cpus 0.1" "--memory 64m --memory-swap 64m"; do
  # shellcheck disable=SC2086
  holders+=("$(docker run -d --rm $limits --label jobs.team=dc --label jobs.repo=exclusive-selftest \
    dc-streaming-reference-platform-python-runtime:local sleep 120)")
  expect_refusal 4 "has no CPU or memory limit"
  docker rm -f "${holders[@]}" > /dev/null
  holders=()
done

# 5. Core (1.80 CPUs) plus producer and probe (0.40) plus dev (1.00) is 3.20 CPUs: refused.
holders+=("$(docker compose run -d --rm --no-deps producer sleep 120)")
holders+=("$(docker compose run -d --rm --no-deps probe sleep 120)")
expect_refusal 4 "running dc containers would hold 3.20 CPUs"
# 6. make up beside them: analytics and ops (0.90) on top of 2.20 is 3.10 CPUs: refused.
expect_refusal 4 "running dc containers would hold 3.10 CPUs" \
  --starts "warehouse-runner dashboard prometheus grafana"

echo "test_run_exclusive: passed"
