#!/usr/bin/env bash
# The M6 make targets against a stack's booking database (KTD65): load date-region-move phase 1
# as the loader, `make warehouse-run INPUT=fixture` publishes it, phase 2 then publishes again,
# and `make warehouse-backfill` over [2026-05-01, 2026-05-02) publishes a backfill with the
# published manifest's hash. Each make target runs its own warehouse-runner container (the
# lock-held skip is AE8's test). Run it in a fresh run project (make m6-evidence): the booking
# database must start empty.
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."
export UID GID="${GID:-$(id -g)}"
dev() { docker compose run --rm --no-deps -T dev "$@"; }
sql() {  # sql QUERY: one value from the booking database, as the superuser (dev)
  dev python -c 'import sys, psycopg; print(psycopg.connect(autocommit=True).execute(sys.argv[1]).fetchone()[0])' "$1"
}
state_of() {
  sql "SELECT state FROM ops.run_event WHERE run_id = '$1' ORDER BY event_id DESC LIMIT 1"
}
# Substitutions are assigned before use: an argument's substitution is never checked (KTD55).
fail() { echo "m6_targets: FAIL: $*" >&2; exit 1; }

make --no-print-directory migrate
runs=$(sql "SELECT count(*) FROM ops.run")
[ "$runs" = 0 ] || fail "the booking database already has runs"
dev python -m loader.load date-region-move --phase 1
make --no-print-directory warehouse-run INPUT=fixture
first=$(sql "SELECT run_id FROM ops.published_pointer")
state=$(state_of "$first")
[ "$state" = published ] || fail "the first warehouse-run ended $state"
dev python -m loader.load date-region-move --phase 2
make --no-print-directory warehouse-run INPUT=fixture
second=$(sql "SELECT run_id FROM ops.published_pointer")
state=$(state_of "$second")
[ "$second" != "$first" ] && [ "$state" = published ] || fail "the second warehouse-run ended $state"
make --no-print-directory warehouse-backfill FROM=2026-05-01 TO=2026-05-02 INPUT=fixture
backfill=$(sql "SELECT run_id FROM ops.published_pointer")
meta=$(sql "SELECT build_mode || ' ' || interval_from || ' ' || interval_to || ' ' || base_run_id FROM ops.run_meta WHERE run_id = '$backfill'")
[ "$meta" = "backfill 2026-05-01 2026-05-02 $second" ] || fail "the backfill run is '$meta'"
same=$(sql "SELECT count(DISTINCT manifest_hash) FROM ops.run WHERE run_id IN ('$second', '$backfill')")
[ "$same" = 1 ] || fail "the backfill's manifest hash is not the published one's"
echo "m6_targets: first $first, second $second, backfill $backfill (base $second, same manifest)"
