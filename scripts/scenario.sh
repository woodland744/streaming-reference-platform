#!/usr/bin/env bash
# Host-side stream scenario driver (KTD13, KTD40). Runs one scenario through Kafka and Flink
# into a database of its own, checks it against the oracle and against a loader run of the
# same scenario, then cancels the job and drops what this run created.
# Each step is one container at a time; run it under scripts/run_exclusive.sh (make scenario).
# Usage: bash scripts/scenario.sh SCENARIO
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
scenario=${1:?usage: scenario.sh SCENARIO}
case "$scenario" in
  duplicate|reorder|conflict|tombstone|uncancel|contract-rejections|late) ;;
  *) echo "scenario $scenario: not runnable on the stream yet (M3+)" >&2; exit 2 ;;
esac

run="$(date -u +%Y%m%dT%H%M%SZ)-$$"
slug=$(printf '%s' "$scenario" | tr -c 'a-z0-9\n' '_')
db="srp_stream_${slug}_$(printf '%s' "$run" | tr -c 'A-Za-z0-9\n' '_' | tr 'A-Z' 'a-z')"
topic="booking-${scenario}-${run}"
group="ingest-${scenario}-${run}"
out="docs/evidence/raw/scenario-${scenario}-${run}"
mkdir -p "$out"
config="scenarios/config/default.json"
setting() { sed -n "s/^ *\"$1\": *\([0-9]*\),*$/\1/p" "$config"; }

compose() { docker compose "$@"; }
# Every step reports its own container's cgroup memory peak and limit events on stderr when it
# ends, so the tools containers' memory is evidence too (they are gone before facts are taken).
measured='"$@"; s=$?; echo "cgroup memory.peak $(cat /sys/fs/cgroup/memory.peak) memory.max $(cat /sys/fs/cgroup/memory.max)" >&2
grep -E "^(max|oom|oom_kill) " /sys/fs/cgroup/memory.events | sed "s/^/cgroup memory.events /" >&2; exit $s'
dev() { compose run --rm --no-deps dev sh -c "$measured" sh "$@"; }
producer() { compose run --rm --no-deps -e PGHOST=postgres producer sh -c "$measured" sh "$@"; }
flink() {  # flink ACTION ARGS...: the -D options must precede the jar and the job arguments
  local action=$1
  shift
  compose run --rm --no-deps flink-client sh -c "$measured" sh \
    flink "$action" -Drest.address=flink-jobmanager -Drest.port=8081 "$@"
}

job=""
cleanup() {
  status=$?
  if [ -n "$job" ]; then
    flink cancel "$job" > "$out/cancel.log" 2>&1 || echo "cancel of $job failed; see $out/cancel.log" >&2
  fi
  producer python scripts/stream_scenario.py delete-topic "$topic" > "$out/delete-topic.log" 2>&1 || true
  if [ "${KEEP_DB:-0}" != 1 ]; then
    dev python scripts/stream_scenario.py drop-db "$db" > "$out/drop-db.log" 2>&1 || true
  fi
  echo "scenario $scenario: exit $status; logs in $out"
  exit "$status"
}
trap cleanup EXIT

echo "scenario $scenario: database $db, topic $topic"
dev python scripts/stream_scenario.py create-db "$db" > "$out/create-db.log" 2>&1
producer python scripts/stream_scenario.py ensure-topic "$topic" > "$out/topic.log" 2>&1

flink run -d /opt/job/booking-job.jar \
  --bootstrap kafka:9092 --topic "$topic" --group "$group" \
  --jdbc-url "jdbc:postgresql://postgres:5432/$db" \
  --window-size-ms "$(setting window_size_ms)" --watermark-delay-ms "$(setting watermark_delay_ms)" \
  --allowed-lateness-ms "$(setting allowed_lateness_ms)" --idle-timeout-ms "$(setting idle_timeout_ms)" \
  --checkpoint-interval-ms "$(setting checkpoint_interval_ms)" > "$out/submit.log" 2>&1
job=$(sed -n 's/.*JobID \([0-9a-f]\{32\}\).*/\1/p' "$out/submit.log" | head -n 1)
[ -n "$job" ] || { echo "no JobID in $out/submit.log" >&2; exit 1; }
echo "scenario $scenario: job $job"

producer python -m producer.produce "$scenario" --topic "$topic" --dsn "host=postgres dbname=$db" \
  > "$out/emission-manifest.json" 2> "$out/produce.log"
producer python scripts/stream_scenario.py wait "$db" "$scenario" > "$out/wait.log" 2>&1

# Cancel before checking, so dev runs beside core only (the test combination).
flink cancel "$job" > "$out/cancel.log" 2>&1
job=""
dev python scripts/stream_scenario.py check "$db" "$scenario" "$out/report.json" > "$out/check.log" 2>&1
echo "scenario $scenario: $(sed -n 's/^  "status": "\(.*\)",*$/\1/p' "$out/report.json" | tail -n 1)"
