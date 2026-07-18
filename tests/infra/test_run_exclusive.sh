#!/usr/bin/env bash
# Host-side test for scripts/run_exclusive.sh (needs the Docker CLI, so it cannot run in dev).
# Starts one labelled dev container itself and removes only that container.
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
fail() { echo "FAIL: $*" >&2; exit 1; }

# 1. With no dev container running, the command runs and its output lands in a log file.
out=$(bash scripts/run_exclusive.sh exclusive-selftest -- echo hello-from-runner) || fail "free run exited $?"
log=$(printf '%s\n' "$out" | sed -n 's/^log: //p')
[ -f "$log" ] || fail "no log file reported: $out"
grep -qx hello-from-runner "$log" || fail "log $log lacks the command output"

# 2. A failing command's exit status is passed through.
set +e
bash scripts/run_exclusive.sh exclusive-selftest -- sh -c 'exit 7' > /dev/null
status=$?
set -e
[ "$status" -eq 7 ] || fail "expected exit 7 from the wrapped command, got $status"

# 3. While another labelled dev container runs, the wrapper refuses to start.
holder=$(docker compose run -d --rm --no-deps dev sleep 120)
trap 'docker rm -f "$holder" > /dev/null' EXIT
set +e
msg=$(bash scripts/run_exclusive.sh exclusive-selftest -- echo should-not-run 2>&1)
status=$?
set -e
[ "$status" -eq 3 ] || fail "expected exit 3 while dev $holder runs, got $status: $msg"
case "$msg" in
  *"another dev runner is active"*) ;;
  *) fail "unexpected refusal message: $msg" ;;
esac
case "$msg" in
  *should-not-run*) fail "the command ran despite the active dev runner" ;;
esac

echo "test_run_exclusive: passed"
