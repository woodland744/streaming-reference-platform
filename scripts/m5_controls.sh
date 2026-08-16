#!/usr/bin/env bash
# M5 mutation controls (KTD60), run in a scratch clone of HEAD, never in the shared tree. Each
# control changes one line of the clone, runs the test that guards it in dev, and requires that
# test to fail at the assertion under test (its failure text names it); then it restores the
# clone with git and verifies the restore before the next control. A failed restore stops the run.
# "Fails at" means the line pytest marks with ">" in the failure is the expected assertion.
# Needs the core stack (run it through `make m5-evidence`). Writes docs/evidence/raw/<out>/.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
out="docs/evidence/raw/m5-controls-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$out"
scratch=$(mktemp -d "$repo/docs/evidence/raw/scratch.XXXXXX")
trap 'rm -rf "$scratch"' EXIT
git clone --quiet --local "$repo" "$scratch/repo"
scratch_rel=${scratch#"$repo"/}
clone_rel=$scratch_rel/repo
failures=0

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

control pointer-per-query booking-analytics/dashboard/views.py \
  '    rows = metrics.run_sql(conn, name, run_id, f)
    QUERY_LOG.append((run_id, name))' \
  '    run_id = metrics.published_run(conn)["run_id"]
    rows = metrics.run_sql(conn, name, run_id, f)
    QUERY_LOG.append((run_id, name))' \
  tests/dashboard/test_app.py::test_a_publication_during_a_script_run_does_not_change_its_run \
  'assert len(views.QUERY_LOG) == 7 and {r for r, _ in views.QUERY_LOG} == {first}'

control mean-of-ratios booking-analytics/sql/metrics/cancellation_rate.sql \
  'sum(m.cancelled_bookings)::numeric / nullif(sum(m.bookings), 0) as rate' \
  'avg(m.cancelled_bookings::numeric / nullif(m.bookings, 0)) as rate' \
  tests/analytics/test_metrics.py::test_a_multi_region_rate_is_the_ratio_of_sums \
  'assert rate[("north", "south")]["rate"] == Decimal("0.25")'

control unpublished-rows booking-analytics/dbt/models/published/published_mart_booking_daily.sql \
  'where m.run_id in (select p.run_id from {{ source('"'"'ops'"'"', '"'"'publication'"'"') }} as p)' \
  'where true' \
  tests/analytics/test_metrics.py::test_a_run_that_was_never_published_returns_nothing \
  'assert (values["bookings"], values["cancellation_rate"], values["active_booking_value_minor"],'

control inclusive-date-to booking-analytics/metrics.py \
  '"date_to": self.date_to + timedelta(days=1)' \
  '"date_to": self.date_to' \
  "tests/analytics/test_metrics.py::test_every_expected_metric_matches_the_oracle[mixed-currency]" \
  'assert got == expected["metrics"]'

control empty-cohort-zero booking-analytics/dashboard/app.py \
  'c_rate.metric("Cancellation rate", NO_RATE)' \
  'c_rate.metric("Cancellation rate", "0.0 %")' \
  tests/dashboard/test_app.py::test_an_empty_cohort_shows_the_empty_state_not_zero_percent \
  'assert cards(at)["Cancellation rate"] == "—" and cards(at)["Bookings"] == "0"'

[ "$failures" -eq 0 ] || { echo "m5_controls: $failures control(s) did not fail as required" >&2; exit 1; }
echo "m5_controls: passed ($out)"
