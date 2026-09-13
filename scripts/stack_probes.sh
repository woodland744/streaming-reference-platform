#!/usr/bin/env bash
# Host-side probes of the running demo stack; every command is echoed before its output so
# the log shows what produced each value. Usage: bash scripts/stack_probes.sh > LOG
set -uo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
export UID GID="${GID:-$(id -g)}"
compose() { docker compose --project-directory "$repo" -f "$repo/compose.yaml" "$@"; }
probe() { echo "\$ $*"; "$@"; echo "[exit $?]"; echo; }

date -u +%Y-%m-%dT%H:%M:%SZ
for svc in flink-jobmanager flink-taskmanager; do
  probe compose exec -T "$svc" sh -c \
    'id; f=/opt/flink/checkpoints/.probe-$(hostname); echo ok > "$f" && stat -c "%u:%g %n" "$f" && rm "$f" && echo removed'
done
probe compose exec -T kafka id
probe compose exec -T postgres psql -U postgres -d booking -Atc \
  "select name, setting, unit from pg_settings where name in ('shared_buffers', 'max_connections', 'TimeZone') order by name"
probe curl -sS "http://127.0.0.1:${DC_PROMETHEUS_PORT:-19090}/api/v1/targets?state=active"
probe curl -sS -u admin:admin "http://127.0.0.1:${DC_GRAFANA_PORT:-13000}/api/datasources/uid/prometheus/health"
probe curl -sS "http://127.0.0.1:${DC_FLINK_UI_PORT:-18081}/config"
probe curl -sS -o /dev/null -w '%{http_code}\n' -X POST "http://127.0.0.1:${DC_FLINK_UI_PORT:-18081}/jars/upload"
probe curl -sS "http://127.0.0.1:${DC_DASHBOARD_PORT:-18501}/_stcore/health"
