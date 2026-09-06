# Sourced by scripts/live_run.sh and scripts/demo.sh: submit the booking job with the default
# scenario settings (KTD6, KTD7) and set JOB to its JobID. A setting missing from the config, or a
# submission without a JobID, stops the caller (set -e). scripts/scenario.sh keeps its own copy
# (its evidence was produced with it).
FLINK_CONFIG=scenarios/config/default.json

flink_setting() {  # flink_setting NAME: the integer setting, or a failure when absent
  local value
  value=$(sed -n "s/^ *\"$1\": *\([0-9]*\),*$/\1/p" "$FLINK_CONFIG")
  [ -n "$value" ] || { echo "no $1 in $FLINK_CONFIG" >&2; return 1; }
  echo "$value"
}

submit_job() {  # submit_job TOPIC GROUP JDBC_URL LOG: runs the job detached; sets JOB
  local window delay lateness idle checkpoint
  window=$(flink_setting window_size_ms)
  delay=$(flink_setting watermark_delay_ms)
  lateness=$(flink_setting allowed_lateness_ms)
  idle=$(flink_setting idle_timeout_ms)
  checkpoint=$(flink_setting checkpoint_interval_ms)
  docker compose run --rm --no-deps -T flink-client flink run -d -Drest.address=flink-jobmanager -Drest.port=8081 \
    /opt/job/booking-job.jar --bootstrap kafka:9092 --topic "$1" --group "$2" --jdbc-url "$3" \
    --window-size-ms "$window" --watermark-delay-ms "$delay" --allowed-lateness-ms "$lateness" \
    --idle-timeout-ms "$idle" --checkpoint-interval-ms "$checkpoint" > "$4" 2>&1
  JOB=$(sed -n 's/.*JobID \([0-9a-f]\{32\}\).*/\1/p' "$4")
  JOB=${JOB%%$'\n'*}
  [ -n "$JOB" ] || { echo "no JobID in $4" >&2; return 1; }
}
