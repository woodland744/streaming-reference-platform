#!/usr/bin/env bash
# `make demo` (U19, R39): the demo combination on the interactive stack. It migrates the booking
# database, loads the generator's dimensions, submits the Flink job, streams generated bookings in
# real time (5 events/s for 20 minutes) and starts the warehouse-runner service, the dashboard,
# Prometheus and Grafana. It returns once every service is healthy and a generation is published,
# and leaves the stack running; `make down` removes it. Run it under scripts/run_exclusive.sh
# (make demo). dev and flink-client run before the analytics and ops services start, so the peak is
# the demo combination (2.90 CPUs, 5056 MiB).
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
SEED=31
COUNT=6000
run="$(date -u +%Y%m%dT%H%M%SZ)-$$"
topic="booking-demo-$run"
out="docs/evidence/raw/demo-$run"
mkdir -p "$out"
compose() { docker compose "$@"; }
dev() { compose run --rm --no-deps -T dev "$@"; }
psql_value() { compose exec -T postgres psql -U postgres -d booking -tAc "$1"; }

dev python database/migrate.py > "$out/migrate.log" 2>&1
dimensions=$(psql_value "SELECT count(*) FROM source.dimension_revision")
if [ "$dimensions" = 0 ]; then
  dev python -m loader.load --generated-dimensions "$SEED" > "$out/dimensions.log" 2>&1
fi
compose run --rm --no-deps -T producer python scripts/stream_scenario.py ensure-topic "$topic" > "$out/topic.log" 2>&1
config=scenarios/config/default.json
setting() { sed -n "s/^ *\"$1\": *\([0-9]*\),*$/\1/p" "$config"; }
window_ms=$(setting window_size_ms)
delay_ms=$(setting watermark_delay_ms)
lateness_ms=$(setting allowed_lateness_ms)
idle_ms=$(setting idle_timeout_ms)
checkpoint_ms=$(setting checkpoint_interval_ms)
compose run --rm --no-deps -T flink-client flink run -d -Drest.address=flink-jobmanager -Drest.port=8081 \
  /opt/job/booking-job.jar --bootstrap kafka:9092 --topic "$topic" --group "ingest-demo-$run" \
  --jdbc-url "jdbc:postgresql://postgres:5432/booking" --window-size-ms "$window_ms" \
  --watermark-delay-ms "$delay_ms" --allowed-lateness-ms "$lateness_ms" --idle-timeout-ms "$idle_ms" \
  --checkpoint-interval-ms "$checkpoint_ms" > "$out/submit.log" 2>&1
job=$(sed -n 's/.*JobID \([0-9a-f]\{32\}\).*/\1/p' "$out/submit.log" | head -n 1)
[ -n "$job" ] || { echo "demo: no JobID in $out/submit.log" >&2; exit 1; }
compose run -d --rm --no-deps producer python -m producer.produce --generated "$SEED" "$COUNT" --live --topic "$topic" \
  --manifest /dev/null > "$out/producer.log" 2>&1
compose --profile analytics --profile ops up -d --wait --wait-timeout 300 > "$out/up.log" 2>&1

published=""
for _ in $(seq 1 60); do
  published=$(psql_value "SELECT run_id FROM published.pointer" || true)
  [ -n "$published" ] && break
  sleep 5
done
[ -n "$published" ] || { echo "demo: no generation published within 5 minutes (see $out)" >&2; exit 1; }
printf '{"job": "%s", "topic": "%s", "published": "%s"}\n' "$job" "$topic" "$published" > "$out/demo.json"
cat <<EOF
demo: generation $published published; the stream runs for about 20 minutes.
  Dashboard   http://127.0.0.1:${DC_DASHBOARD_PORT:-18501}
  Grafana     http://127.0.0.1:${DC_GRAFANA_PORT:-13000}  (dashboard "Streaming reference platform: operations")
  Prometheus  http://127.0.0.1:${DC_PROMETHEUS_PORT:-19090}
  Flink UI    http://127.0.0.1:${DC_FLINK_UI_PORT:-18081}
Stop and remove everything with: make down
EOF
