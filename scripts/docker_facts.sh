#!/usr/bin/env bash
# Collect Docker facts on the host, where the Docker CLI is (dev has no Docker socket).
# Writes a new facts directory for scripts/check_compose.py and scripts/evidence.py:
#   compose.json, negative/<reason>.json, host.json, containers.json, processes.jsonl,
#   stats.jsonl, images.json
# containers.json covers every running jobs.team=dc container (the track budget is shared)
# plus any container of this compose project, labelled or not.
# Usage: bash scripts/docker_facts.sh OUT_DIR   (OUT_DIR must not exist yet)
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
out=${1:?usage: docker_facts.sh OUT_DIR}
project=dc-streaming-reference-platform
export UID GID="${GID:-$(id -g)}"

if [ -e "$out" ]; then
  echo "docker_facts: $out already exists; refusing to overwrite" >&2
  exit 2
fi
mkdir -p "$out/negative"

compose() { docker compose --project-directory "$repo" -f "$repo/compose.yaml" "$@"; }
# Control characters are dropped; backslash and quote are escaped.
json_str() { printf '"%s"' "$(printf '%s' "$1" | tr -d '\000-\037' | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g')"; }

compose --profile '*' config --format json > "$out/compose.json"
for overlay in "$repo"/tests/infra/negative/*.yaml; do
  compose -f "$overlay" --profile '*' config --format json > "$out/negative/$(basename "$overlay" .yaml).json"
done

dirty=false
[ -n "$(git -C "$repo" status --porcelain)" ] && dirty=true
{
  printf '{"uid": %d, "gid": %d, "repo_root": %s, ' "$(id -u)" "$(id -g)" "$(json_str "$repo")"
  printf '"collected_at": %s, ' "$(json_str "$(date -u +%Y-%m-%dT%H:%M:%SZ)")"
  printf '"git_commit": %s, "git_dirty": %s, ' "$(json_str "$(git -C "$repo" rev-parse HEAD)")" "$dirty"
  printf '"docker_version": %s, ' "$(json_str "$(docker version --format '{{.Server.Version}}')")"
  printf '"compose_version": %s}\n' "$(json_str "$(docker compose version --short)")"
} > "$out/host.json"

# The container identity baseline recorded by make up / make up-core (KTD45).
[ -f "$repo/docs/evidence/raw/.stack-baseline" ] && cp "$repo/docs/evidence/raw/.stack-baseline" "$out/baseline.txt"

images=$(compose --profile '*' config --images | sort -u)
# shellcheck disable=SC2086
docker image inspect $images > "$out/images.json"

ids=$( { docker ps -q --no-trunc --filter label=jobs.team=dc
         docker ps -q --no-trunc --filter "label=com.docker.compose.project=$project"; } | sort -u)
if [ -z "$ids" ]; then
  echo '[]' > "$out/containers.json"
  : > "$out/processes.jsonl"
  : > "$out/stats.jsonl"
  exit 0
fi
# shellcheck disable=SC2086
docker inspect $ids > "$out/containers.json"
# shellcheck disable=SC2086
docker stats --no-stream --format '{{json .}}' $ids > "$out/stats.jsonl"

# Every process in each container's cgroup, read from the host /proc: the uid the kernel
# reports and its resident memory, plus the kernel-enforced limits and memory.events
# (max = the limit was hit, oom/oom_kill = the OOM killer ran). Health checks start and
# exit processes all the time, so a pid that is gone by the time it is read is skipped.
: > "$out/processes.jsonl"
for id in $ids; do
  service=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$id")
  cg=$(ls -d /sys/fs/cgroup/system.slice/docker-"$id".scope 2>/dev/null || ls -d /sys/fs/cgroup/docker/"$id")
  procs=""
  while read -r pid; do
    status=$(cat "/proc/$pid/status" 2>/dev/null) || continue
    name=$(printf '%s\n' "$status" | sed -n 's/^Name:[[:space:]]*//p')
    uid=$(printf '%s\n' "$status" | awk '/^Uid:/ {print $2}')
    rss=$(printf '%s\n' "$status" | awk '/^VmRSS:/ {print $2}')
    [ -n "$uid" ] || continue
    procs+="${procs:+, }{\"pid\": $pid, \"name\": $(json_str "$name"), \"uid\": $uid, \"rss_kb\": ${rss:-0}}"
  done < "$cg/cgroup.procs"
  events=$(awk '$1 == "max" || $1 == "oom" || $1 == "oom_kill" {printf "%s\"%s\": %s", (n++ ? ", " : ""), $1, $2}' "$cg/memory.events")
  printf '{"service": %s, "container_id": %s, "memory_max": %s, "memory_current": %s, "cpu_max": %s, "memory_events": {%s}, "procs": [%s]}\n' \
    "$(json_str "$service")" "$(json_str "$id")" "$(json_str "$(cat "$cg/memory.max")")" \
    "$(cat "$cg/memory.current")" "$(json_str "$(cat "$cg/cpu.max")")" "$events" "$procs" >> "$out/processes.jsonl"
done
