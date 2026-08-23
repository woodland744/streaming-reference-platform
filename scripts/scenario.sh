#!/usr/bin/env bash
# Host-side stream scenario driver (KTD13, KTD40, KTD46, KTD48). Runs one scenario through Kafka
# and Flink into a database of its own and checks it against the oracle and against a loader run
# of the same input. Container lifecycle steps (stopping the JobManager or PostgreSQL) run here;
# every check runs in a container. Each step is one tools container at a time, except the outage
# run's metric sampler, which runs beside the producer (two 0.2-CPU containers), and the scheduled
# run's warehouse-runner (0.4 CPU, 512 MiB) beside the producer; both stay within the dev
# allowance run_exclusive counts. Run it under scripts/run_exclusive.sh (make scenario).
# Usage: bash scripts/scenario.sh SCENARIO      FAULT=off runs the crash scenario without its fault
#                                               (the negative control).
set -euo pipefail
# Command substitutions keep set -e (KTD55); a function called from if, &&, || or ! does not,
# so such calls go through ( set -e; ... ) with the status read outside the condition.
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
scenario=${1:?usage: scenario.sh SCENARIO}
fault=${FAULT:-on}
case "$scenario" in
  duplicate|reorder|conflict|tombstone|uncancel|contract-rejections|late) kind=plain ;;
  crash) kind=crash ;;
  jobmanager-restart) kind=jobmanager ;;
  replay) kind=replay ;;
  db-outage) kind=outage ;;
  scheduled) kind=scheduled ;;
  *) echo "scenario $scenario: not runnable on the stream" >&2; exit 2 ;;
esac
# The outage run uses seeded generated volume, enough for the sink's backpressure to reach the source.
OUTAGE_SEED=11
OUTAGE_COUNT=3000
OUTAGE_BEFORE=500
# The live scheduled run (U15): a short generated stream in two segments under the 60-second
# schedule; the second segment is produced once the first tick has sealed its manifest.
SCHEDULED_SEED=7
SCHEDULED_COUNT=400
SCHEDULED_FIRST=200
SCHEDULED_TICKS=6

run="$(date -u +%Y%m%dT%H%M%SZ)-$$"
label=$scenario
[ "$kind" = crash ] && [ "$fault" = off ] && label="$scenario-fault-off"
slug=$(printf '%s' "$label" | tr -c 'a-z0-9\n' '_')
db="srp_stream_${slug}_$(printf '%s' "$run" | tr -c 'A-Za-z0-9\n' '_' | tr 'A-Z' 'a-z')"
topic="booking-${label}-${run}"
group="ingest-${label}-${run}"
replay_id="replay-${run}"
out="docs/evidence/raw/scenario-${label}-${run}"
mkdir -p "$out"
config="scenarios/config/default.json"
setting() {  # NAME: the integer setting from the scenario configuration; fails when absent
  local value
  value=$(sed -n "s/^ *\"$1\": *\([0-9]*\),*$/\1/p" "$config")
  [ -n "$value" ] || { echo "scenario: no $1 in $config" >&2; return 1; }
  echo "$value"
}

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
restarts() {
  local id
  id=$(compose ps -q "$1")
  docker inspect -f '{{.RestartCount}}' "$id"
}

job=""
jobs=()
topic_created=0
postgres_stopped=0
sampler=""
scheduler=""

# Cancel every running job of this run: by JobID when known, otherwise by name in `flink list`.
cancel_job() {
  local ids
  flink list -r > "$out/list.log" 2>&1 || return 1
  ids=$(grep -F -e "$topic" -e "$replay_id" "$out/list.log" | sed -n 's/^.* : \([0-9a-f]\{32\}\) : .*$/\1/p' || true)
  for id in $ids; do
    flink cancel "$id" >> "$out/cancel.log" 2>&1 || return 1
  done
  job=""
}

# Drops only what this run created: the database carries the run's marker, and the topic is
# deleted only if this run created it. If a job cannot be cancelled, nothing is dropped.
cleanup() {
  status=$?
  # An interrupted outage run must not leave PostgreSQL down or its sampler running.
  for pid in "$sampler" "$scheduler"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2> /dev/null; then
      kill "$pid" 2> /dev/null || true
      wait "$pid" 2> /dev/null || true
    fi
  done
  if [ "$postgres_stopped" = 1 ]; then
    compose --profile core up -d --wait --wait-timeout 300 postgres >> "$out/postgres-start.log" 2>&1 || status=1
    echo "scenario $label: restarted PostgreSQL after an interrupted outage; its baseline was not accepted" >&2
    status=1
  fi
  # cancel_job may not run as the condition of the if: set -e would be off inside it (KTD55).
  set +e
  ( set -e; cancel_job )
  cancel_status=$?
  set -e
  if [ "$cancel_status" -ne 0 ]; then
    echo "scenario $label: could not cancel this run's jobs; keeping $db and $topic (see $out/cancel.log)" >&2
    exit 1
  fi
  if [ "$topic_created" = 1 ]; then
    producer python scripts/stream_scenario.py delete-topic "$topic" "$run" > "$out/delete-topic.log" 2>&1 || status=1
  fi
  if [ "${KEEP_DB:-0}" != 1 ]; then
    dev python scripts/stream_scenario.py drop-db "$db" "$run" > "$out/drop-db.log" 2>&1 || status=1
  fi
  echo "scenario $label: exit $status; logs in $out"
  exit "$status"
}
trap cleanup EXIT

submit() {  # submit LOG EXTRA_ARGS...: submits the job and appends its JobID to jobs
  local log=$1
  shift
  flink run -d /opt/job/booking-job.jar --bootstrap kafka:9092 --topic "$topic" \
    --jdbc-url "jdbc:postgresql://postgres:5432/$db" "$@" > "$out/$log" 2>&1
  job=$(sed -n 's/.*JobID \([0-9a-f]\{32\}\).*/\1/p' "$out/$log" | head -n 1)
  [ -n "$job" ] || { echo "no JobID in $out/$log" >&2; exit 1; }
  jobs+=("$job")
  echo "scenario $label: job $job ($log)"
}
default_args() {
  local window delay lateness idle interval
  window=$(setting window_size_ms)
  delay=$(setting watermark_delay_ms)
  lateness=$(setting allowed_lateness_ms)
  idle=$(setting idle_timeout_ms)
  interval=$(setting checkpoint_interval_ms)
  echo "--window-size-ms $window --watermark-delay-ms $delay --allowed-lateness-ms $lateness" \
       "--idle-timeout-ms $idle --checkpoint-interval-ms $interval"
}
produce() {  # produce MANIFEST ARGS...
  local manifest=$1
  shift
  producer python -m producer.produce "$@" --topic "$topic" --dsn "host=postgres dbname=$db" \
    > "$out/$manifest" 2>> "$out/produce.log"
}
steps() { producer python scripts/recovery_steps.py "$@"; }
# Produce the emissions before REF, wait until all are applied, then for a checkpoint triggered
# after them; its facts go to checkpoint.json (the crash and JobManager runs).
produce_until_checkpoint() {  # REF INDEX
  produce manifest-1.json "$scenario" --to-ref "$1"
  steps wait-count "$db" "$2" > "$out/wait-1.log" 2>&1
  steps wait-checkpoint "$job" > "$out/checkpoint.json" 2> "$out/wait-checkpoint.log"
}

echo "scenario $label: database $db, topic $topic"
dev python scripts/stream_scenario.py create-db "$db" "$run" > "$out/create-db.log" 2>&1
producer python scripts/stream_scenario.py ensure-topic "$topic" > "$out/topic.log" 2>&1
topic_created=1

if [ "$kind" = outage ] || [ "$kind" = scheduled ]; then
  args=$(default_args)
  # shellcheck disable=SC2086
  submit submit.log --group "$group" $args
else
  # A substitution inside an argument does not stop the script when it fails, so every step's
  # output is assigned first (KTD55).
  args=$(steps job-args "$scenario" --fault "$fault" 2> "$out/job-args.log")
  # shellcheck disable=SC2086
  submit submit.log --group "$group" $args
  refs=$(steps refs "$scenario" 2> "$out/refs.log")
  eval "$refs"
fi

case "$kind" in
  plain)
    produce emission-manifest.json "$scenario"
    producer python scripts/stream_scenario.py wait "$db" "$scenario" > "$out/wait.log" 2>&1
    cancel_job
    dev python scripts/stream_scenario.py check "$db" "$scenario" "$out/emission-manifest.json" "$out/report.json" \
      > "$out/check.log" 2>&1 ;;

  crash)
    # 40 events, then a completed checkpoint; the rest makes the sink halt the TaskManager after
    # commit 50 (fault on), between that checkpoint and the next. restart: on-failure brings it back.
    produce_until_checkpoint "$checkpoint_before" "$checkpoint_before_index"
    # The TaskManager's identity and memory.events just before the halt discards its cgroup.
    bash scripts/stack_baseline.sh pre-action flink-taskmanager "$out/pre-taskmanager.txt" > "$out/pre-action.log" 2>&1
    tm_before=$(restarts flink-taskmanager)
    produce manifest-2.json "$scenario" --from-ref "$checkpoint_before"
    steps wait-count "$db" "$total" > "$out/wait-2.log" 2>&1
    tm_after=$(restarts flink-taskmanager)
    if [ "$fault" = on ]; then
      # Exactly one restart-policy restart of the same container, or accept refuses.
      bash scripts/stack_baseline.sh accept flink-taskmanager "scenario $label run $run: injected halt" \
        "$out/pre-taskmanager.txt" 1 > "$out/baseline-accept.log" 2>&1
    fi
    checkpoint=$(cat "$out/checkpoint.json")
    printf '{"checkpoint": %s, "taskmanager_restarts": %s, "jobs": ["%s"], "fault": "%s"}\n' \
      "$checkpoint" "$((tm_after - tm_before))" "$job" "$fault" > "$out/recovery-facts.json"
    cancel_job
    dev python scripts/recovery_steps.py merge-manifests "$out/emission-manifest.json" "$out/manifest-1.json" \
      "$out/manifest-2.json" > "$out/merge.log" 2>&1
    dev python scripts/stream_scenario.py check "$db" "$scenario" "$out/emission-manifest.json" "$out/report.json" \
      --recovery "$out/recovery-facts.json" --fault "$fault" > "$out/check.log" 2>&1 ;;

  jobmanager)
    # Checkpoint after the first segment, apply the second, restart the JobManager before the next
    # checkpoint; without HA the job is gone and is resubmitted from the committed offsets (KTD7).
    first=$job
    produce_until_checkpoint "$checkpoint_before" "$checkpoint_before_index"
    produce manifest-2.json "$scenario" --from-ref "$checkpoint_before" --to-ref "$restart_before"
    steps wait-count "$db" "$restart_before_index" > "$out/wait-2.log" 2>&1
    # Where the resubmitted job must start, and the JobManager's state before its cgroup goes.
    steps group-offsets "$group" "$topic" > "$out/committed-offsets.json" 2> "$out/group-offsets.log"
    bash scripts/stack_baseline.sh pre-action flink-jobmanager "$out/pre-jobmanager.txt" > "$out/pre-action.log" 2>&1
    compose restart flink-jobmanager > "$out/jobmanager-restart.log" 2>&1
    compose --profile core up -d --wait --wait-timeout 300 >> "$out/jobmanager-restart.log" 2>&1
    bash scripts/stack_baseline.sh accept flink-jobmanager "scenario $label run $run: JobManager restart" \
      "$out/pre-jobmanager.txt" 0 > "$out/baseline-accept.log" 2>&1
    job=""
    args=$(steps job-args "$scenario" 2>> "$out/job-args.log")
    # shellcheck disable=SC2086
    submit resubmit.log --group "$group" $args
    produce manifest-3.json "$scenario" --from-ref "$restart_before"
    steps wait-count "$db" "$total" > "$out/wait-3.log" 2>&1
    checkpoint=$(cat "$out/checkpoint.json")
    committed=$(cat "$out/committed-offsets.json")
    printf '{"checkpoint": %s, "jobs": ["%s", "%s"], "committed_offsets": %s}\n' "$checkpoint" \
      "$first" "$job" "$committed" > "$out/recovery-facts.json"
    cancel_job
    dev python scripts/recovery_steps.py merge-manifests "$out/emission-manifest.json" "$out/manifest-1.json" \
      "$out/manifest-2.json" "$out/manifest-3.json" > "$out/merge.log" 2>&1
    dev python scripts/stream_scenario.py check "$db" "$scenario" "$out/emission-manifest.json" "$out/report.json" \
      --recovery "$out/recovery-facts.json" > "$out/check.log" 2>&1 ;;

  replay)
    # Live run, then a recorded full replay of the topic in bounded replay mode, then the live job
    # again; the replay is complete only if every record was a no-op and no digest moved (R11).
    produce emission-manifest.json "$scenario"
    producer python scripts/stream_scenario.py wait "$db" "$scenario" > "$out/wait.log" 2>&1
    offsets=$(dev python scripts/recovery_steps.py replay-record "$db" "$topic" "$out/emission-manifest.json" \
      "$replay_id" 2> "$out/replay-record.log")
    cancel_job
    # shellcheck disable=SC2086
    submit replay-submit.log --group "$replay_id" --replay-id "$replay_id" $offsets
    replay_job=$job
    steps wait-job "$replay_job" FINISHED > "$out/replay-wait.log" 2>&1
    job=""
    dev python scripts/recovery_steps.py replay-verify "$db" "$replay_id" "$replay_job" "$out/replay-report.json" \
      > "$out/replay-verify.log" 2>&1
    args=$(steps job-args "$scenario" 2>> "$out/job-args.log")
    # shellcheck disable=SC2086
    submit resubmit.log --group "$group" $args
    steps wait-count "$db" "$total" > "$out/wait-live.log" 2>&1
    sleep 15  # the live job re-reads anything past its committed offsets
    replay_report=$(cat "$out/replay-report.json")
    printf '{"replay": %s}\n' "$replay_report" > "$out/recovery-facts.json"
    cancel_job
    dev python scripts/stream_scenario.py check "$db" "$scenario" "$out/emission-manifest.json" "$out/report.json" \
      --recovery "$out/recovery-facts.json" > "$out/check.log" 2>&1 ;;

  outage)
    # Stop PostgreSQL while volume flows: the sink retries, backpressure reaches the source, and
    # after PostgreSQL returns every event is applied (R13).
    produce manifest-1.json --generated "$OUTAGE_SEED" "$OUTAGE_COUNT" --to-index "$OUTAGE_BEFORE"
    steps wait-count "$db" "$OUTAGE_BEFORE" > "$out/wait-1.log" 2>&1
    steps sample-metrics "$job" 130 > "$out/metric-samples.jsonl" 2> "$out/sampler.log" &
    sampler=$!
    sleep 12  # pre-stop samples: the baseline the outage is compared with
    bash scripts/stack_baseline.sh pre-action postgres "$out/pre-postgres.txt" > "$out/pre-action.log" 2>&1
    stop_ms=$(date +%s%3N)
    postgres_stopped=1
    compose stop postgres > "$out/postgres-stop.log" 2>&1
    produce manifest-2.json --generated "$OUTAGE_SEED" "$OUTAGE_COUNT" --from-index "$OUTAGE_BEFORE"
    sleep 30
    compose --profile core up -d --wait --wait-timeout 300 postgres > "$out/postgres-start.log" 2>&1
    postgres_stopped=0
    start_ms=$(date +%s%3N)
    printf '{"stop_requested_ms": %s, "started_ms": %s}\n' "$stop_ms" "$start_ms" > "$out/outage.json"
    bash scripts/stack_baseline.sh accept postgres "scenario $label run $run: PostgreSQL outage" \
      "$out/pre-postgres.txt" 0 > "$out/baseline-accept.log" 2>&1
    wait "$sampler"
    sampler=""
    steps wait-count "$db" "$OUTAGE_COUNT" --timeout 600 > "$out/wait-2.log" 2>&1
    cancel_job
    dev python scripts/recovery_steps.py merge-manifests "$out/emission-manifest.json" "$out/manifest-1.json" \
      "$out/manifest-2.json" > "$out/merge.log" 2>&1
    dev python scripts/recovery_steps.py check-generated "$db" "$OUTAGE_SEED" "$OUTAGE_COUNT" \
      "$out/emission-manifest.json" "$out/report.json" "$out/metric-samples.jsonl" "$out/outage.json" \
      > "$out/check.log" 2>&1 ;;

  scheduled)
    # A live scheduled run (U15, KTD62): the warehouse-runner service's schedule over the stream.
    # The first tick publishes the first segment in full; the second segment then flows in, a
    # later tick publishes it incrementally, and once input stops the ticks go no_change and
    # then blocked_stale.
    produce manifest-1.json --generated "$SCHEDULED_SEED" "$SCHEDULED_COUNT" --to-index "$SCHEDULED_FIRST"
    steps wait-count "$db" "$SCHEDULED_FIRST" > "$out/wait-1.log" 2>&1
    compose run --rm --no-deps -e SRP_DBNAME="$db" warehouse-runner sh -c "$measured" sh \
      python -m runner.cli schedule --input live --ticks "$SCHEDULED_TICKS" > "$out/schedule.log" 2>&1 &
    scheduler=$!
    steps wait-ticks "$db" 1 --timeout 180 > "$out/wait-tick.log" 2>&1
    produce manifest-2.json --generated "$SCHEDULED_SEED" "$SCHEDULED_COUNT" --from-index "$SCHEDULED_FIRST"
    steps wait-count "$db" "$SCHEDULED_COUNT" > "$out/wait-2.log" 2>&1
    wait "$scheduler"
    scheduler=""
    cancel_job
    dev python scripts/recovery_steps.py merge-manifests "$out/emission-manifest.json" "$out/manifest-1.json" \
      "$out/manifest-2.json" > "$out/merge.log" 2>&1
    dev python scripts/recovery_steps.py schedule-check "$db" "$SCHEDULED_COUNT" "$SCHEDULED_TICKS" \
      "$out/report.json" > "$out/check.log" 2>&1 ;;
esac
outcome=$(sed -n 's/^  "status": "\(.*\)",*$/\1/p' "$out/report.json" | tail -n 1)
echo "scenario $label: $outcome"
