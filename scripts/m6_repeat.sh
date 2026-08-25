#!/usr/bin/env bash
# Runs M6's timing-sensitive tests N times in this (dev) container, each run's output in its own
# file, and prints one summary line per run plus the totals; exit 1 unless every run passed.
# They are the real backend termination of the retry test, the killed runner, the lock-holder
# tick and the real-clock schedule and freshness tests. Usage: m6_repeat.sh N OUT_DIR
set -euo pipefail
shopt -s inherit_errexit
n=${1:?usage: m6_repeat.sh N OUT_DIR}
out=${2:?usage: m6_repeat.sh N OUT_DIR}
mkdir -p "$out"
tests=(
  tests/runner/test_retry_abandon.py
  tests/runner/test_lifecycle.py::test_a_tick_while_another_writer_holds_the_lock_is_skipped_and_starts_nothing
  tests/runner/test_schedule.py::test_a_stalled_live_source_is_blocked_stale_not_no_change
  tests/runner/test_schedule.py::test_the_schedule_command_runs_its_bounded_ticks
)
passed=0
for i in $(seq 1 "$n"); do
  set +e
  python -m pytest -q -p no:cacheprovider "${tests[@]}" > "$out/run-$i.txt" 2>&1
  status=$?
  set -e
  summary=$(tail -n 1 "$out/run-$i.txt")
  echo "run $i: exit $status: $summary"
  [ "$status" -ne 0 ] || passed=$((passed + 1))
done
echo "m6_repeat: $passed of $n runs passed (${#tests[@]} selections each)"
[ "$passed" -eq "$n" ]
