#!/usr/bin/env bash
# Run-scoped compose projects (KTD56). Every CI, oracle and scenario run brings up its own stack
# under a project name of its own, dc-streaming-reference-platform-run-<kind>-<stamp>-<random>,
# and tears down only that project at the end, whatever the outcome. A second runner's
# `down -v` can then never remove another run's containers, networks or volumes; run_exclusive.sh
# stays the preflight that keeps two runners (and a run beside a stack) from starting at all.
# The base project, dc-streaming-reference-platform, is the interactive stack (make up / down).
#
# Usage: bash scripts/run_project.sh KIND MAKE_ARGS...   run `make MAKE_ARGS` in a new run project
#        bash scripts/run_project.sh down PROJECT        tear down one run project (refuses others)
# The shared Maven cache volume is external, so no teardown removes it.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
base=dc-streaming-reference-platform
cache=dc-streaming-reference-platform_m2-cache
run_pattern="^$base-run-[a-z0-9]+-[0-9]{8}t[0-9]{6}z-[0-9a-f]{6}\$"

down() {  # down PROJECT: only a run project, and only its own resources
  local project=$1
  [[ "$project" =~ $run_pattern ]] || { echo "run_project: refusing to tear down a project that is not a run project" >&2; return 2; }
  docker compose --project-directory "$repo" -f "$repo/compose.yaml" -p "$project" --profile '*' \
    down -v --remove-orphans --timeout 30
}

case "${1:-}" in
  down)
    down "${2:?usage: run_project.sh down PROJECT}"
    exit 0 ;;
  "")
    echo "usage: run_project.sh KIND MAKE_ARGS... | run_project.sh down PROJECT" >&2
    exit 2 ;;
esac

kind=$1
shift
[[ "$kind" =~ ^[a-z0-9]{1,16}$ ]] || { echo "run_project: KIND must match [a-z0-9]{1,16}" >&2; exit 2; }
stamp=$(date -u +%Y%m%dt%H%M%Sz)
nonce=$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
project="$base-run-$kind-$stamp-$nonce"
export COMPOSE_PROJECT_NAME=$project

# The Maven cache outlives every run: an external volume, created once with the track labels.
if ! docker volume inspect "$cache" > /dev/null 2>&1; then
  docker volume create --label jobs.team=dc --label jobs.repo=streaming-reference-platform "$cache" > /dev/null
fi

echo "run_project: $project"
set +e
( set -e; make -C "$repo" "$@" )
status=$?
set -e
set +e
( set -e; down "$project" )
down_status=$?
set -e
echo "run_project: $project torn down (exit $down_status); run exit $status"
[ "$status" -ne 0 ] || status=$down_status
exit "$status"
