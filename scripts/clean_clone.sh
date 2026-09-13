#!/usr/bin/env bash
# The U19 clean-clone check (R39): clone HEAD into a marked scratch directory and, from that clone,
# run the documented path. `make demo` runs under a compose project of its own, and the script
# asserts that its stack published a generation. Teardown removes only that project, since this
# script created it. Then `make verify` runs in the clone. Run from the repo root with no
# interactive stack up. The clone shares the image tags and the Maven cache volume, and its run
# projects have unique names.
# Output: docs/evidence/raw/m7/clean-clone-<stamp>/ (demo.log, verify.log, result.json).
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
out="$repo/docs/evidence/raw/m7/clean-clone-$stamp"
mkdir -p "$out"
commit=$(git rev-parse HEAD)
dirty=$(git status --porcelain)
[ -z "$dirty" ] || { echo "clean_clone: the tree is dirty; commit first" >&2; exit 2; }
# shellcheck source=scripts/scratch.sh
source "$repo/scripts/scratch.sh"
# shellcheck source=scripts/lib_teardown.sh
source "$repo/scripts/lib_teardown.sh"
scratch_reclaim "$repo/docs/evidence/raw"
scratch_create "$repo/docs/evidence/raw"
lower=$(printf '%s' "$stamp" | tr 'A-Z' 'a-z')   # compose project names are lowercase
project="dc-streaming-reference-platform-clone-$lower-$$"
demo_up=0
cleanup() {
  status=$?
  if [ "$demo_up" = 1 ]; then
    set +e
    ( set -e; teardown_project "$project" "$scratch/repo/compose.yaml" "$out/demo-down.log" )
    [ $? = 0 ] || status=1
    set -e
  fi
  # the clone's own evidence (run logs, headers) lives in the scratch directory: keep a copy
  if [ -d "$scratch/repo/docs/evidence/raw" ]; then
    cp -r "$scratch/repo/docs/evidence/raw" "$out/clone-raw" 2> "$out/copy.err" || status=1
  fi
  scratch_release
  echo "clean_clone: exit $status; evidence in $out"
  exit "$status"
}
trap cleanup EXIT

git clone --quiet --no-local "$repo" "$scratch/repo"
cloned=$(git -C "$scratch/repo" rev-parse HEAD)
[ "$cloned" = "$commit" ] || { echo "clean_clone: the clone is at $cloned, not $commit" >&2; exit 1; }
untracked=$(git -C "$scratch/repo" status --porcelain --ignored)
[ -z "$untracked" ] || { echo "clean_clone: the fresh clone has untracked or ignored files" >&2; exit 1; }

demo_up=1
set +e
(cd "$scratch/repo" && COMPOSE_PROJECT_NAME="$project" make demo) > "$out/demo.log" 2>&1
demo=$?
set -e
[ "$demo" = 0 ] || { echo "clean_clone: make demo failed ($demo, see $out/demo.log)" >&2; exit 1; }
published=$(COMPOSE_PROJECT_NAME="$project" docker compose -f "$scratch/repo/compose.yaml" exec -T postgres \
  psql -U postgres -d booking -tAc "SELECT run_id FROM published.pointer")
[ -n "$published" ] || { echo "clean_clone: the demo stack has no published generation" >&2; exit 1; }
healthy=$(COMPOSE_PROJECT_NAME="$project" docker compose -f "$scratch/repo/compose.yaml" ps --format '{{.Service}} {{.Health}}')
printf '%s\n' "$healthy" > "$out/demo-health.txt"
unhealthy=$(printf '%s\n' "$healthy" | grep -v -e ' healthy$' -e '^producer ' || true)
[ -z "$unhealthy" ] || { echo "clean_clone: services not healthy: $unhealthy" >&2; exit 1; }
teardown_project "$project" "$scratch/repo/compose.yaml" "$out/demo-down.log"
demo_up=0

set +e
(cd "$scratch/repo" && make verify) > "$out/verify.log" 2>&1
verify=$?
set -e
printf '{"commit": "%s", "project": "%s", "published": "%s", "demo": %s, "verify": %s}\n' \
  "$commit" "$project" "$published" "$demo" "$verify" > "$out/result.json"
[ "$verify" = 0 ] || { echo "clean_clone: make verify failed ($verify, see $out/verify.log)" >&2; exit 1; }
echo "clean_clone: demo published $published and verify passed at $commit"
