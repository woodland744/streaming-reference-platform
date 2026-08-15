#!/usr/bin/env bash
# Controls for the oracle container (KTD57): the oracle check passes as composed, and fails at
# the step under test when (1) a directory of the implementation is mounted into it (the
# filesystem walk), or (2) a committed fixture differs by one byte from what the helpers write
# (the byte-for-byte regeneration), or (3) the implementation is mounted under an innocent name,
# inside or outside /oracle (the content walk and the image manifest). Each run is a `compose run` of the oracle service with one
# extra mount; the changed fixture is a copy in a mkdtemp directory under docs/evidence/raw.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }
scratch=$(mktemp -d "$repo/docs/evidence/raw/oracle-selftest.XXXXXX")
trap 'rm -rf "$scratch"' EXIT

oracle() {  # oracle NAME EXTRA_RUN_ARGS...: sets status and report (the JSON on stdout)
  local name=$1 files=(-f compose.yaml)
  shift
  [ -z "${OVERRIDE:-}" ] || files+=(-f "$OVERRIDE")
  set +e
  bash scripts/run_exclusive.sh --starts oracle "oracle-selftest-$name" -- \
    docker compose "${files[@]}" run --rm --no-deps "$@" oracle > "$scratch/$name.out" 2>&1
  status=$?
  set -e
  report=$(ls -t docs/evidence/raw/oracle-selftest-"$name"-*.log | head -n 1)
}
field() {  # field PART: that part's problems, one per line (parsed in the oracle image, not on the host)
  docker compose run --rm --no-deps -T oracle python -I -c 'import json, sys
t = sys.stdin.read()
print("\n".join(json.loads(t[t.index("{"):t.rindex("}") + 1])[sys.argv[1]]["problems"]))' "$1" < "$report"
}

oracle composed
if [ "$status" -eq 0 ] && [ -z "$(field walk)$(field regeneration)$(field replay)$(field ingestion_replay)$(field planted_errors)" ]; then
  pass "the oracle check passes as composed"
else fail "the oracle check failed as composed (exit $status): $(cat "$scratch/composed.out")"; fi

oracle walk -v "$repo/producer:/oracle/committed/producer:ro"
problems=$(field walk)
if [ "$status" -ne 0 ] && [[ "$problems" == *"forbidden directory /oracle/committed/producer"* ]] \
   && [ -z "$(field regeneration)$(field replay)" ]; then
  pass "a mounted producer/ fails the filesystem walk, and only the walk"
else fail "a mounted producer/ was not caught by the walk (exit $status): $problems"; fi

# Renamed mounts: a name check alone would miss these; the content walk must not.
oracle renamed-inside -v "$repo/producer:/oracle/committed/fixtures-extra:ro"
problems=$(field walk)
if [ "$status" -ne 0 ] && [[ "$problems" == *"/oracle/committed/fixtures-extra/canonical.py: committed file outside the regenerated directories"* ]] \
   && [ -z "$(field regeneration)$(field replay)" ]; then
  pass "producer/ mounted under an innocent name in /oracle fails the content walk"
else fail "a renamed producer/ mount was not caught (exit $status): $problems"; fi

# rev-dc's case: inside a committed generated tree, where a name check sees only "lib". A bind
# cannot nest inside the read-only scenarios mount, so the scenarios tree is replaced by a copy
# that also holds producer/'s files under lib/.
mkdir -p "$scratch/scenarios-with-lib/lib"
cp scenarios/*.json "$scratch/scenarios-with-lib/"
cp -r scenarios/config "$scratch/scenarios-with-lib/"
cp producer/*.py "$scratch/scenarios-with-lib/lib/"
# A compose override replaces the mount with the same target (a -v cannot).
printf 'services:\n  oracle:\n    volumes:\n      - type: bind\n        source: %s\n        target: /oracle/committed/scenarios\n        read_only: true\n' \
  "$scratch/scenarios-with-lib" > "$scratch/override.yaml"
OVERRIDE="$scratch/override.yaml" oracle renamed-in-tree
problems=$(field walk)
if [ "$status" -ne 0 ] && [[ "$problems" == *"/oracle/committed/scenarios/lib/canonical.py: committed file that is not JSON"* ]]; then
  pass "producer/ mounted at /oracle/committed/scenarios/lib fails the content walk"
else fail "producer/ at committed/scenarios/lib was not caught by the walk (exit $status): $problems"; fi

oracle renamed-outside -v "$repo/database:/usr/local/share/misc-data:ro"
problems=$(field walk)
if [ "$status" -ne 0 ] && [[ "$problems" == *"/usr/local/share/misc-data/migrate.py: not one of the image's files"* ]] \
   && [ -z "$(field regeneration)$(field replay)" ]; then
  pass "database/ mounted under an innocent name outside /oracle fails the image manifest"
else fail "a renamed database/ mount was not caught (exit $status): $problems"; fi

# A file mounted where the helpers' README would be (it is not mounted) fails the walk.
oracle readme -v "$repo/producer/canonical.py:/oracle/authoring/README.md:ro"
problems=$(field walk)
if [ "$status" -ne 0 ] && [[ "$problems" == *"/oracle/authoring/README.md: not an expected oracle file"* ]]; then
  pass "producer/canonical.py mounted as the authoring README fails the walk"
else fail "a file mounted as the README was not caught (exit $status): $problems"; fi

cp scenarios/duplicate.json "$scratch/duplicate.json"
printf ' ' >> "$scratch/duplicate.json"
oracle drift -v "$scratch/duplicate.json:/oracle/committed/scenarios/duplicate.json:ro"
problems=$(field regeneration)
if [ "$status" -ne 0 ] && [ "$problems" = "differs: scenarios/duplicate.json" ] && [ -z "$(field walk)" ]; then
  pass "a one-byte fixture change fails the regeneration at that file"
else fail "a one-byte fixture change was not caught (exit $status): $problems"; fi

[ "$failures" -eq 0 ] || { echo "test_oracle_isolation: $failures failure(s)" >&2; exit 1; }
echo "test_oracle_isolation: passed"
