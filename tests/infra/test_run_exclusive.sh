#!/usr/bin/env bash
# Host-side test for scripts/run_exclusive.sh (needs the Docker CLI, so it cannot run in dev).
# Needs the core profile running (make test-host starts it). Starts its own holder
# containers and lock holder, and removes only those.
set -euo pipefail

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
expect_refusal() {  # expected-status expected-message
  set +e
  msg=$(wrapper exclusive-selftest -- echo should-not-run 2>&1)
  status=$?
  set -e
  [ "$status" -eq "$1" ] || fail "expected exit $1, got $status: $msg"
  case "$msg" in *"$2"*) ;; *) fail "expected '$2' in: $msg" ;; esac
  case "$msg" in *should-not-run*) fail "the command ran: $msg" ;; esac
}

[ -n "$(docker ps -q --filter label=com.docker.compose.project=dc-streaming-reference-platform \
  --filter label=com.docker.compose.service=kafka)" ] || fail "start the core profile first (make up-core)"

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
release_lock

# 4. While another labelled dev container runs, the wrapper refuses to start.
holders+=("$(docker compose run -d --rm --no-deps dev sleep 120)")
expect_refusal 3 "another dev runner is active"
docker rm -f "${holders[@]}" > /dev/null
holders=()

# 5. Core (1.80 CPUs) plus producer and probe (0.40) plus dev (1.00) is 3.20 CPUs: refused.
holders+=("$(docker compose run -d --rm --no-deps producer sleep 120)")
holders+=("$(docker compose run -d --rm --no-deps probe sleep 120)")
expect_refusal 4 "running dc containers would hold 3.20 CPUs"

echo "test_run_exclusive: passed"
