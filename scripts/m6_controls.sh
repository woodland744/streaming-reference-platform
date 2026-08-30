#!/usr/bin/env bash
# M6 mutation controls (KTD61-KTD65): each mutation of the runner, the dbt carry-forward, the
# replay mart check or the schedule must make its guarding test fail at the assertion under test
# (scripts/controls.sh). Needs the core stack (run it through `make m6-evidence`).
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."
# shellcheck source=scripts/controls.sh
source scripts/controls.sh
controls_setup m6-controls

# U13/U14: the runner
control no-transient-retry warehouse-runner/runner/core.py \
  'return "transient" if any(t in text.lower() for t in TRANSIENT_TEXT) else "semantic"' \
  'return "semantic"' \
  tests/runner/test_retry_abandon.py::test_a_terminated_connection_during_marts_succeeds_on_attempt_2 \
  'assert terminated and state == "published"'

control closed-connection-semantic warehouse-runner/runner/core.py \
  '                  "connection already closed")' \
  '                  )' \
  tests/runner/test_retry_abandon.py::test_dbt_failures_are_transient_by_their_text \
  'assert got == ["transient", "transient", "transient", "semantic", "semantic"]'

control sqlstate-not-transient warehouse-runner/runner/core.py \
  'return "transient" if code.startswith(TRANSIENT_SQLSTATE_CLASSES) else "contract"' \
  'return "contract"' \
  tests/runner/test_retry_abandon.py::test_database_errors_are_transient_by_sqlstate_class \
  'assert got == {"08006": "transient", "40001": "transient", "40P01": "transient", "57P01": "transient",'

control no-abandon warehouse-runner/runner/core.py \
  '            self.record_state(conn, run_id, "failed", "abandoned", "the runner restarted while the run was running")' \
  '            pass' \
  tests/runner/test_retry_abandon.py::test_a_killed_runner_leaves_an_abandoned_run_and_the_next_one_publishes \
  'assert states(db, run_id) == [("running", None), ("failed", "abandoned")]'

control prune-anything warehouse-runner/runner/core.py \
  'if run_id in self.protected(conn, keep):' \
  'if False:' \
  tests/runner/test_rollback_prune.py::test_pruning_refuses_protected_generations \
  'with pytest.raises(ValueError, match="refusing to prune")'

control rollback-without-hold warehouse-runner/runner/core.py \
  '                self.set_hold(conn, True, f"rolled back from {current} to {target}: {reason}")' \
  '                pass' \
  tests/runner/test_rollback_prune.py::test_a_rollback_holds_publication_until_cleared \
  'assert su.execute("SELECT held FROM ops.publication_hold").fetchone() == (True,)'

control backfill-recomputes-all booking-analytics/dbt/macros/run.sql \
  "{%- if build_mode() == 'full' -%}" \
  '{%- if true -%}' \
  tests/runner/test_backfill.py::test_a_backfill_recomputes_its_interval_and_copies_the_rest_of_a_perturbed_base \
  'assert rows(db, "fct_booking", backfill, outside) == rows(db, "fct_booking", base, outside)'

control reversal-not-grouped booking-analytics/dbt/models/runner/affected.sql \
  'coalesce(f.reversed_entry_id, f.fee_entry_id) as fee_group' \
  'f.fee_entry_id as fee_group' \
  tests/runner/test_equivalence.py::test_live_mode_equivalence_with_an_unresolved_fee_and_a_staged_reversal \
  'assert outputs["incremental_with_retry"][table] == outputs["full_rebuild"][table], (name, table, "incremental")'

control work-dir-kept warehouse-runner/runner/core.py \
  '            shutil.rmtree(work, ignore_errors=True)' \
  '            pass' \
  tests/runner/test_lifecycle.py::test_a_runner_without_a_work_dir_leaves_no_temporary_directory \
  'assert list(temp.iterdir()) == []'

control no-run-id-index booking-analytics/dbt/macros/run_scoped.sql \
  '  {%- if indexed.rows | length == 0 %}' \
  '  {%- if false %}' \
  tests/runner/test_lifecycle.py::test_every_run_scoped_table_is_indexed_by_run \
  'assert [t for t, _ in first] == tables and len(tables) > 10'

# U15: schedule, freshness, status, reconciliation
control no-own-run-skips warehouse-runner/runner/schedule.py \
  'while due <= finished and' \
  'while False and' \
  tests/runner/test_schedule.py::test_ticks_are_minute_aligned_and_each_missed_tick_is_one_skip \
  'assert [o for _, o in ticks][1:3] == ["skipped", "skipped"] and ticks[0][1] == "published"'

control no-freshness-gate warehouse-runner/runner/core.py \
  'if gated and self.input_mode == "live" and not self.fresh(conn):' \
  'if False:' \
  tests/runner/test_schedule.py::test_a_stalled_live_source_is_blocked_stale_not_no_change \
  'assert state == "blocked_stale" and pointer(db) == published'

control fixture-labelled-live booking-analytics/dashboard/status.py \
  's["input_label"] = "live" if s["input_mode"] == "live" else "closed input, not live"' \
  's["input_label"] = "live"' \
  tests/runner/test_schedule.py::test_a_fixture_run_is_labelled_closed_input_not_stale \
  'assert s["input_label"] == "closed input, not live"'

control rejected-shows-pending database/migrations/0011_reconciliation.sql \
  "                        WHERE r.identity = lr.event_id AND r.envelope_hash = lr.envelope_hash) THEN 'rejected'" \
  "                        WHERE r.identity = lr.event_id AND r.envelope_hash = lr.envelope_hash) THEN 'pending'" \
  tests/runner/test_schedule.py::test_late_events_reconcile_once_published_and_a_rejected_one_never_pends \
  'assert reconciliation() == {"lt-late1": "pending", "lt-late2": "rejected"}'

control schedule-ignores-ticks warehouse-runner/runner/cli.py \
  'schedule.Scheduler(runner).run_ticks(args.ticks)' \
  'schedule.Scheduler(runner).run_ticks(1)' \
  tests/runner/test_schedule.py::test_the_schedule_command_runs_its_bounded_ticks \
  'assert [o for o, _ in ticks] == ["ran", "ran"]'

# KTD64: check runs and the replay mart check
control check-publishes warehouse-runner/runner/core.py \
  '                if not publish:
                    self.record_state(conn, run_id, "checked")' \
  '                if False:
                    self.record_state(conn, run_id, "checked")' \
  tests/runner/test_check.py::test_a_check_run_builds_and_validates_but_never_publishes \
  'assert state == "checked" and pointer(db) == base'

control check-gated-by-freshness warehouse-runner/runner/core.py \
  'gated = publish and build_mode != "backfill"' \
  'gated = build_mode != "backfill"' \
  tests/runner/test_check.py::test_a_check_run_builds_and_validates_but_never_publishes \
  'assert state == "checked" and pointer(db) == base'

control mart-check-skipped scripts/recovery_steps.py \
  '            mart_failures, mart_facts = mart_check(db, marts)' \
  '            mart_failures, mart_facts = [], {}' \
  "tests/runner/test_check.py::test_a_changed_mart_fails_the_replay_mart_check[published_row]" \
  'assert (status, report["status"], completed) == (1, "failed", False)'

control mart-check-recorded-only scripts/recovery_steps.py \
  'if built.get(t) != published.get(t) or tables.get(t, {}).get("checksum") != marts["tables"].get(t))' \
  'if tables.get(t, {}).get("checksum") != marts["tables"].get(t))' \
  "tests/runner/test_check.py::test_a_changed_mart_fails_the_replay_mart_check[published_row]" \
  'assert (status, report["status"], completed) == (1, "failed", False)'

control mart-check-published-only scripts/recovery_steps.py \
  'if built.get(t) != published.get(t) or tables.get(t, {}).get("checksum") != marts["tables"].get(t))' \
  'if built.get(t) != published.get(t))' \
  "tests/runner/test_check.py::test_a_changed_mart_fails_the_replay_mart_check[recorded_checksum]" \
  'assert (status, report["status"], completed) == (1, "failed", False)'

control mart-check-ignores-manifest scripts/recovery_steps.py \
  '    if digest != marts["manifest_hash"]:' \
  '    if False:' \
  tests/runner/test_check.py::test_a_moved_manifest_fails_the_replay_mart_check \
  'assert (status, report["status"], completed) == (1, "failed", False)'

control steps-import-runner-eagerly scripts/recovery_steps.py \
  'from producer import canonical, credentials, scenarios  # noqa: E402' \
  'from producer import canonical, credentials, scenarios  # noqa: E402
from database import migrate  # noqa: E402,F401' \
  tests/db/test_recovery_checks.py::test_the_steps_import_with_only_the_producer_containers_mounts \
  'assert (proc.returncode, proc.stdout.strip()) == (0, "{0: 0, 1: 0, 2: 0}")'

[ "$failures" -eq 0 ] || { echo "m6_controls: $failures control(s) did not fail as required" >&2; exit 1; }
echo "m6_controls: passed ($out)"
