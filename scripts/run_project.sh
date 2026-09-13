#!/usr/bin/env bash
# Run-scoped compose projects (KTD56). Every CI, oracle and scenario run brings up its own stack
# under a project name of its own, dc-streaming-reference-platform-run-<kind>-<stamp>-<random>,
# and tears down only that project at the end, whatever the outcome. A second runner's
# `down -v` can then never remove another run's containers, networks or volumes; run_exclusive.sh
# stays the preflight that keeps two runners (and a run beside a stack) from starting at all.
# The base project, dc-streaming-reference-platform, is the interactive stack (make up / down).
#
# Ownership is a marker, not a name: the run draws a random owner token and writes it, with its
# PID, to docs/evidence/raw/.run-owner/<project>; every container, network and volume of its
# project carries the token as the label jobs.run (compose.yaml). The run also holds a flock on
# docs/evidence/raw/.run-owner/<project>.lock through fd 8, which make, compose and every other
# child inherit, so the lock is held while any process of the run lives, even after the run's
# own shell was killed. Teardown needs the marker file and its token and removes the project only
# if everything in it carries the token; from outside the run (`down`) it also needs `flock -n`
# on the lock, so it refuses while anything of the run is alive. A project with no marker is
# refused before any docker call.
# Signals: make runs in its own process group in the background while this shell waits, so INT
# and TERM reach the trap at once; the trap forwards the signal to make's group, waits for it
# (TERM after 10 s), tears down with INT and TERM ignored, and re-raises the signal.
#
# Usage: bash scripts/run_project.sh KIND MAKE_ARGS...        run `make MAKE_ARGS` in a new run project
#        bash scripts/run_project.sh down PROJECT OWNER_TOKEN tear down a run project this token owns
# The shared Maven cache volume is external, so no teardown removes it.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
base=dc-streaming-reference-platform
cache=dc-streaming-reference-platform_m2-cache
run_pattern="^$base-run-[a-z0-9]+-[0-9]{8}t[0-9]{6}z-[0-9a-f]{6}\$"
token_pattern='^[0-9a-f]{32}$'
markers="$repo/docs/evidence/raw/.run-owner"

owned() {  # owned PROJECT TOKEN: every resource of PROJECT carries jobs.run=TOKEN (and one exists)
  local project=$1 token=$2 labels
  labels=$( { docker ps -aq --filter "label=com.docker.compose.project=$project" \
                | xargs -r docker inspect -f '{{index .Config.Labels "jobs.run"}}'
              docker volume ls -q --filter "label=com.docker.compose.project=$project" \
                | xargs -r docker volume inspect -f '{{index .Labels "jobs.run"}}'
              docker network ls -q --filter "label=com.docker.compose.project=$project" \
                | xargs -r docker network inspect -f '{{index .Labels "jobs.run"}}'; } | sort -u)
  [ -z "$labels" ] && return 0            # nothing exists: nothing to remove
  [ "$labels" = "$token" ]
}

down() {  # down PROJECT TOKEN [external]: only a run project whose marker holds this token
  local project=$1 token=$2 external=${3:-} rc marker_token marker_pid
  [[ "$project" =~ $run_pattern ]] || { echo "run_project: refusing to tear down a project that is not a run project" >&2; return 2; }
  [[ "$token" =~ $token_pattern ]] || { echo "run_project: refusing: no valid owner token" >&2; return 2; }
  [ -f "$markers/$project" ] || { echo "run_project: refusing: $project has no owner marker" >&2; return 3; }
  read -r marker_token marker_pid < "$markers/$project"
  [ "$marker_token" = "$token" ] || { echo "run_project: refusing: the marker of $project holds another token" >&2; return 3; }
  if [ -n "$external" ]; then
    if kill -0 "$marker_pid" 2> /dev/null; then
      echo "run_project: refusing: the run that owns $project (pid $marker_pid) is still alive" >&2
      return 3
    fi
    exec 7> "$markers/$project.lock"
    if ! flock -n 7; then
      echo "run_project: refusing: a process of the run that owns $project still holds its lock" >&2
      return 3
    fi
  fi
  set +e
  ( set -e; owned "$project" "$token" )
  rc=$?
  set -e
  [ "$rc" -eq 0 ] || { echo "run_project: refusing to tear down $project: not everything in it carries this run's owner token" >&2; return 3; }
  docker compose --project-directory "$repo" -f "$repo/compose.yaml" -p "$project" --profile '*' \
    down -v --remove-orphans --timeout 30
  rm -f "$markers/$project" "$markers/$project.lock"
}

case "${1:-}" in
  down)
    down "${2:?usage: run_project.sh down PROJECT OWNER_TOKEN}" "${3:?usage: run_project.sh down PROJECT OWNER_TOKEN}" external
    exit $? ;;
  "")
    echo "usage: run_project.sh KIND MAKE_ARGS... | run_project.sh down PROJECT OWNER_TOKEN" >&2
    exit 2 ;;
esac

kind=$1
shift
[[ "$kind" =~ ^[a-z0-9]{1,16}$ ]] || { echo "run_project: KIND must match [a-z0-9]{1,16}" >&2; exit 2; }
stamp=$(date -u +%Y%m%dt%H%M%Sz)
nonce=$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')
token=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
project="$base-run-$kind-$stamp-$nonce"
export COMPOSE_PROJECT_NAME=$project SRP_RUN_OWNER=$token

status=1
make_pid=""
stop_make() {  # stop_make SIGNAL: forward SIGNAL to make's group, then TERM and KILL if it lingers
  [ -n "$make_pid" ] || return 0
  kill -s "$1" -- "-$make_pid" 2> /dev/null || return 0
  local waited=0
  while kill -0 "$make_pid" 2> /dev/null; do
    sleep 0.5
    waited=$((waited + 1))
    [ "$waited" -ne 20 ] || kill -s TERM -- "-$make_pid" 2> /dev/null || true
    [ "$waited" -ne 40 ] || kill -s KILL -- "-$make_pid" 2> /dev/null || true
  done
}
teardown() {  # teardown [SIGNAL]: stop make, tear down this run's project, then exit or re-raise
  trap '' INT TERM   # a second signal must not cut the teardown short
  trap - EXIT
  local down_status
  set +e
  [ -z "${1:-}" ] || stop_make "$1"
  echo "run_project: tearing down $project"
  ( set -e; down "$project" "$token" )
  down_status=$?
  echo "run_project: $project torn down (exit $down_status); run exit $status"
  [ "$status" -ne 0 ] || status=$down_status
  exec 8>&-
  if [ -n "${1:-}" ]; then
    trap - "$1"
    kill -s "$1" $$
  fi
  exit "$status"
}
trap 'teardown' EXIT
trap 'status=130; teardown INT' INT
trap 'status=143; teardown TERM' TERM
mkdir -p "$markers"
echo "$token $$" > "$markers/$project"
exec 8> "$markers/$project.lock"
flock -n 8 || { echo "run_project: cannot lock $project" >&2; exit 1; }

# The Maven cache outlives every run: an external volume, created once with the track labels.
if ! docker volume inspect "$cache" > /dev/null 2>&1; then
  docker volume create --label jobs.team=dc --label jobs.repo=streaming-reference-platform "$cache" > /dev/null
fi

echo "run_project: $project"
set -m   # make gets a process group of its own (and default INT handling) to forward signals to
make -C "$repo" "$@" < /dev/null &   # no terminal input for a background group
make_pid=$!
set +m
set +e
wait "$make_pid"
status=$?
set -e
make_pid=""
