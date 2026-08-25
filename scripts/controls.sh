# Mutation controls in a scratch clone of HEAD (sourced; M6 onward). `controls_setup NAME` makes
# docs/evidence/raw/NAME-<stamp>/ and a marked, locked scratch clone; `control` changes one text
# of the clone, runs the test that guards it in dev, requires that test to fail at the assertion
# under test (the line pytest marks with ">" contains EXPECTED_TEXT), then restores the clone with
# git and verifies the restore; a failed restore stops the run. scripts/m5_controls.sh predates
# this file and keeps its own copy (its evidence was produced with it).
# The caller sets -euo pipefail and inherit_errexit, and runs from the repo root.

controls_setup() {  # controls_setup NAME
  repo=$(pwd)
  export UID GID="${GID:-$(id -g)}"
  out="docs/evidence/raw/$1-$(date -u +%Y%m%dT%H%M%SZ)"
  mkdir -p "$out"
  # shellcheck source=scripts/scratch.sh
  source "$repo/scripts/scratch.sh"
  scratch_reclaim "$repo/docs/evidence/raw"   # leftovers of controls that died without their trap
  scratch_create "$repo/docs/evidence/raw"     # marked and locked for this run's lifetime
  trap 'scratch_release' EXIT
  git clone --quiet --local "$repo" "$scratch/repo"
  scratch_rel=${scratch#"$repo"/}
  clone_rel=$scratch_rel/repo
  failures=0
}


# control NAME FILE OLD NEW TEST EXPECTED_TEXT: OLD must occur exactly once in FILE
control() {
  local name=$1 file=$2 old=$3 new=$4 test=$5 expected=$6 status
  printf '%s' "$old" > "$scratch/old"
  printf '%s' "$new" > "$scratch/new"
  set +e
  docker compose run --rm --no-deps dev sh -c '
    cd "$1" && python - "$2" "$3" "$4" <<"PY" && python -m pytest -q -x "$5" > "$6" 2>&1
import sys
path, old, new = sys.argv[1], open(sys.argv[2]).read(), open(sys.argv[3]).read()
text = open(path).read()
assert text.count(old) == 1, f"{path}: the mutated text must occur exactly once"
open(path, "w").write(text.replace(old, new))
PY
  ' sh "$clone_rel" "$file" "/workspace/$scratch_rel/old" "/workspace/$scratch_rel/new" "$test" \
    "/workspace/$out/$name.txt" > "$out/$name.run.log" 2>&1
  status=$?
  set -e
  # the line pytest marks with ">" is where the test failed; it must be the assertion under test
  grep -E '^>' "$out/$name.txt" > "$out/$name.failed-at" || true
  if [ "$status" -ne 0 ] && grep -q "FAILED" "$out/$name.txt" && grep -qF -- "$expected" "$out/$name.failed-at"; then
    echo "ok: $name fails at: $expected"
  else
    echo "FAIL: $name: exit $status, expected failure text not found (see $out/$name.txt)" >&2
    failures=$((failures + 1))
  fi
  git -C "$scratch/repo" checkout --quiet -- .
  if ! git -C "$scratch/repo" diff --quiet; then
    echo "FAIL: restoring the clone after $name failed; stopping" >&2
    exit 1
  fi
}

