#!/usr/bin/env bash
# Live runs of the m7 combination (U16, U17; KTD72): a real-time generated stream through Kafka and
# Flink into the booking database, the warehouse-runner service (schedule and SLO sampler) and the
# ops profile (Prometheus, Grafana), checked from the probe. Run it under scripts/run_exclusive.sh in
# a fresh run project (make monitoring-check, make slo-run): the booking database must start empty.
#
#   monitoring   6 minutes at 5 events/s with the continuous window; the probe checks every
#                Prometheus target and every Grafana panel query (scripts/check_monitoring.py).
#   reference    the R37 reference run: 9,600 events at 5 events/s (32 minutes) with the declared
#                injected pause of quality/windows/reference-30min.json, 30 one-minute samples from
#                2 minutes after the stream starts (startup is never scheduled), then the evaluator.
#                The probe checks the operations view mid-run too.
#
# Peak concurrent services: core plus warehouse-runner, prometheus, grafana, producer and probe
# (the m7 combination, 2.90 CPUs and 4928 MiB); dev and flink-client run only while those are not.
# Evidence goes to docs/evidence/raw/m7/live-<mode>-<stamp>/.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
gid=$(id -g)
export UID GID="${GID:-$gid}"
mode=${1:?usage: live_run.sh monitoring|reference}
SEED=31
MONITOR_AFTER_S=300          # the probe checks the operations view this long after the stream starts
FIRST_SAMPLE_DELAY_S=120     # the reference window's first sample: startup is never scheduled
case "$mode" in
  monitoring) count=1800; pause_args=(); window="" ;;
  reference)
    count=9600
    window=reference-30min.json
    # the injected pause is declared once, in the window file the sampler freezes
    pause_line=$(grep '"pause"' "quality/windows/$window")
    pause_at=$(printf '%s' "$pause_line" | sed -n 's/.*"after_event_index": *\([0-9]*\).*/\1/p')
    pause_s=$(printf '%s' "$pause_line" | sed -n 's/.*"seconds": *\([0-9]*\).*/\1/p')
    [ -n "$pause_at" ] && [ -n "$pause_s" ] || { echo "live_run: no pause in quality/windows/$window" >&2; exit 2; }
    pause_args=(--pause-at "$pause_at" --pause-s "$pause_s") ;;
  *) echo "live_run: unknown mode $mode" >&2; exit 2 ;;
esac
stamp=$(date -u +%Y%m%dT%H%M%SZ)
run="$stamp-$$"
out="docs/evidence/raw/m7/live-$mode-$run"
mkdir -p "$out"
topic="booking-live-$mode-$run"
group="ingest-live-$mode-$run"
OPS=(warehouse-runner prometheus grafana)

# shellcheck source=scripts/lib_flink.sh
source scripts/lib_flink.sh
compose() { docker compose "$@"; }
dev() { compose run --rm --no-deps -T dev "$@"; }
producer() { compose run --rm --no-deps -T producer "$@"; }
flink() {
  local action=$1
  shift
  compose run --rm --no-deps -T flink-client flink "$action" -Drest.address=flink-jobmanager -Drest.port=8081 "$@"
}

job=""
producer_pid=""
ops_started=0
cleanup() {
  status=$?
  if [ -n "$producer_pid" ] && kill -0 "$producer_pid" 2> /dev/null; then
    kill "$producer_pid" 2> /dev/null || true
    wait "$producer_pid" 2> /dev/null || true
  fi
  if [ "$ops_started" = 1 ]; then
    compose logs --no-color "${OPS[@]}" > "$out/ops.log" 2>&1 || true
    compose stop "${OPS[@]}" > "$out/ops-stop.log" 2>&1 || status=1
  fi
  if [ -n "$job" ]; then
    flink cancel "$job" > "$out/cancel.log" 2>&1 || { echo "live_run: could not cancel job $job" >&2; status=1; }
  fi
  echo "live_run $mode: exit $status; evidence in $out"
  exit "$status"
}
trap cleanup EXIT

# 1. The booking database, empty and migrated, with the generator's dimensions.
dev python database/migrate.py > "$out/migrate.log" 2>&1
runs=$(dev python -c 'import psycopg; print(psycopg.connect().execute("SELECT count(*) FROM ingest.ledger").fetchone()[0])')
[ "$runs" = 0 ] || { echo "live_run: the booking database is not empty ($runs ledger rows)" >&2; exit 1; }
dev python -m loader.load --generated-dimensions "$SEED" > "$out/dimensions.log" 2>&1

# 2. The topic and the Flink job writing to the booking database.
producer python scripts/stream_scenario.py ensure-topic "$topic" > "$out/topic.log" 2>&1
submit_job "$topic" "$group" "jdbc:postgresql://postgres:5432/booking" "$out/submit.log"
job=$JOB

# 3. The stream (real time, 5 events/s), then the runner service and the ops profile.
started_at=$(date -u +%s)
producer python -m producer.produce --generated "$SEED" "$count" --live "${pause_args[@]}" --topic "$topic" \
  --dsn "host=postgres dbname=booking" > "$out/manifest.json" 2> "$out/produce.log" &
producer_pid=$!
if [ -n "$window" ]; then
  first=$(date -u -d "@$((started_at + FIRST_SAMPLE_DELAY_S))" +%Y-%m-%dT%H:%M:%S+00:00)
  export SRP_SLO_WINDOW="/workspace/quality/windows/$window" SRP_SLO_WINDOW_ID="$mode-$run" SRP_SLO_FIRST_SAMPLE_AT="$first"
fi
ops_started=1
compose up -d --no-deps "${OPS[@]}" > "$out/ops-up.log" 2>&1
printf '{"mode": "%s", "run": "%s", "seed": %s, "count": %s, "topic": "%s", "job": "%s", "stream_started_at": %s, "window_id": "%s"}\n' \
  "$mode" "$run" "$SEED" "$count" "$topic" "$job" "$started_at" "${SRP_SLO_WINDOW_ID:-}" > "$out/run.json"

# 4. The operations view, checked while the stream runs.
sleep "$MONITOR_AFTER_S"
set +e
compose run --rm --no-deps -T probe python /workspace/check_monitoring.py > "$out/monitoring.json" 2> "$out/monitoring.err"
monitoring=$?
set -e
echo "live_run $mode: monitoring check exit $monitoring"

# 5. The end of the stream; for the reference run, the end of the window and its evaluation.
wait "$producer_pid"
producer_pid=""
if [ "$mode" = reference ]; then
  # -a: the service has usually exited already (the sampler ends after its 30th sample)
  runner=$(compose ps -aq warehouse-runner)
  [ -n "$runner" ] || { echo "live_run: no warehouse-runner container" >&2; exit 1; }
  timeout 600 docker wait "$runner" > "$out/runner-exit.txt"
  ops_started=0
  compose logs --no-color "${OPS[@]}" > "$out/ops.log" 2>&1
  compose stop "${OPS[@]}" > "$out/ops-stop.log" 2>&1
  set +e
  dev python -m quality.evaluator "$SRP_SLO_WINDOW_ID" "$out/report.json" --manifest "$out/manifest.json" \
    > "$out/evaluator.log" 2>&1
  evaluated=$?
  set -e
  # 0: every objective passed; 3: one failed (reported as observed); anything else is an error
  [ "$evaluated" = 0 ] || [ "$evaluated" = 3 ] || { echo "live_run: the evaluator failed ($evaluated)" >&2; exit 1; }
  dev python scripts/render_reference.py "$out" > "$out/reference.md"
fi
[ "$monitoring" = 0 ] || { echo "live_run: the monitoring check failed (see $out/monitoring.json)" >&2; exit 1; }
echo "live_run $mode: done"
