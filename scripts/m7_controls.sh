#!/usr/bin/env bash
# M7 mutation controls (KTD70 onward): each mutation must make its guarding test fail at the
# assertion under test (scripts/controls.sh). Needs the core stack (run it through
# `make m7-controls`).
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."
# shellcheck source=scripts/controls.sh
source scripts/controls.sh
controls_setup m7-controls

# KTD70: required dimension attributes
control loader-accepts-missing-attribute loader/load.py \
  '        if missing_attribute(d):' \
  '        if False:' \
  tests/db/test_dimension_attributes.py::test_a_revision_without_a_required_attribute_is_rejected_at_load \
  'assert load.append_source(conn, good + bad, []) == ['

control loader-accepts-empty-attribute loader/load.py \
  '    return any(not isinstance(attributes.get(a), str) or attributes.get(a) == ""' \
  '    return any(not isinstance(attributes.get(a), str)' \
  tests/db/test_dimension_attributes.py::test_a_revision_without_a_required_attribute_is_rejected_at_load \
  'assert load.append_source(conn, good + bad, []) == ['

control database-accepts-missing-region database/migrations/0015_dimension_attributes.sql \
  "    WHEN 'property' THEN jsonb_typeof(attributes -> 'region') = 'string' AND attributes ->> 'region' <> ''" \
  "    WHEN 'property' THEN true" \
  "tests/db/test_dimension_attributes.py::test_the_database_refuses_a_direct_insert_without_the_attribute[property-attributes0]" \
  'with pytest.raises(psycopg.errors.CheckViolation):'

# Retention: a failed run is kept 7 days
control prune-a-young-failed-run warehouse-runner/runner/core.py \
  '            return f"a failed run younger than {FAILED_KEEP_DAYS} days"' \
  '            return None' \
  tests/runner/test_rollback_prune.py::test_a_failed_run_is_kept_for_seven_days \
  'with pytest.raises(ValueError, match="^refusing to prune: a failed run younger than 7 days$"):'

# KTD72: the evaluator, the indicators, the runner gauges and the monitoring check
control objective-ignored quality/evaluator.py \
  '"passed": bool(counted) and good * good_den >= len(counted) * good_num,' \
  '"passed": bool(counted),' \
  tests/quality/test_evaluator.py::test_simulation_two_bad_samples_fail \
  'assert (r["numerator"], r["denominator"], r["bad"]["stale"], r["passed"]) == (28, 30, 2, False)'

control completeness-counts-everything quality/indicators.sql \
  'SELECT e.event_id, l.accepted_at IS NOT NULL AND l.accepted_at <= %(deadline)s AS accepted' \
  'SELECT e.event_id, true AS accepted' \
  tests/quality/test_evaluator.py::test_completeness_flags_a_withheld_event_and_ignores_declared_invalid_ones \
  'assert checks["completeness"] == {**checks["completeness"], "numerator": 3, "denominator": 4,'

control backlog-counts-rejected warehouse-runner/runner/metrics.py \
  "SELECT count(*) FROM published.reconciliation WHERE status = 'pending'" \
  "SELECT count(*) FROM published.reconciliation" \
  tests/runner/test_runner_metrics.py::test_the_reconciliation_backlog_gauge_follows_the_pending_count \
  'assert pending == 1 and value("srp_reconciliation_pending") == pending'

control outcomes-missing-checked warehouse-runner/runner/core.py \
  '"superseded", "skipped",
            "checked")' \
  '"superseded", "skipped")' \
  tests/runner/test_runner_metrics.py::test_every_reported_state_is_a_metrics_outcome \
  'assert found <= set(metrics.OUTCOMES), found - set(metrics.OUTCOMES)'

control monitoring-accepts-empty-panel scripts/check_monitoring.py \
  '            if not values:' \
  '            if False:' \
  "tests/infra/test_check_monitoring.py::test_each_failure_is_named[empty-panel]" \
  'assert failures == [message]'

# KTD73, KTD75: the experiment's guard, the release checklist, the chunked manifest hash
control benchmark-ignores-hash scripts/benchmark_query.py \
  '    if digest != expected:' \
  '    if False:' \
  tests/benchmark/test_benchmark.py::test_it_refuses_a_dataset_whose_hash_differs_from_the_recorded_one \
  'with pytest.raises(SystemExit, match="refusing to report"):'

control checklist-accepts-any-status tests/infra/test_release_docs.py \
  '        if not STATUS.match(status):' \
  '        if False:' \
  "tests/infra/test_release_docs.py::test_the_check_rejects_each_broken_row[status]" \
  'assert message in problems(change(text), CHECKLIST.parent)'

# the chunk's line separator: the database digest must match the independent recomputation
control manifest-chunk-separator database/migrations/0018_manifest_digest.sql \
  "v_n)], E'\\n'), 'UTF8')), 'hex');" \
  "v_n)], E'\\t'), 'UTF8')), 'hex');" \
  tests/db/test_manifest.py::test_the_hash_is_chunked_and_matches_an_independent_recomputation_at_every_boundary \
  'assert got == (expected_hash(su, 2), expected_hash(su)), n'

[ "$failures" -eq 0 ] || { echo "m7_controls: $failures control(s) did not fail as required" >&2; exit 1; }
echo "m7_controls: passed ($out)"
