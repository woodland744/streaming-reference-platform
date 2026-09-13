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

control prune-recently-published warehouse-runner/runner/core.py \
  '            return f"published in the last {PRUNE_RECENT_MIN} minutes"' \
  '            return None' \
  tests/runner/test_rollback_prune.py::test_pruning_refuses_protected_generations \
  'with pytest.raises(ValueError, match=f"^refusing to prune: {rule}$")'

control prune-the-published-base warehouse-runner/runner/core.py \
  '            return "the published generation'\''s base"' \
  '            return None' \
  tests/runner/test_rollback_prune.py::test_pruning_refuses_protected_generations \
  'with pytest.raises(ValueError, match=f"^refusing to prune: {rule}$")'

control prune-a-running-runs-base warehouse-runner/runner/core.py \
  '            return "the base of a running run"' \
  '            return None' \
  tests/runner/test_rollback_prune.py::test_an_old_generation_of_a_finished_incremental_chain_can_be_pruned \
  'with pytest.raises(ValueError, match="^refusing to prune: the base of a running run$")'

control prune-a-running-run warehouse-runner/runner/core.py \
  '            return "a running run"' \
  '            return None' \
  tests/runner/test_rollback_prune.py::test_a_running_run_or_an_unfinished_replays_baseline_is_never_pruned \
  'with pytest.raises(ValueError, match="^refusing to prune: a running run$")'

control prune-a-replay-baseline warehouse-runner/runner/core.py \
  '            return "the mart baseline of an unfinished replay"' \
  '            return None' \
  tests/runner/test_rollback_prune.py::test_a_running_run_or_an_unfinished_replays_baseline_is_never_pruned \
  'with pytest.raises(ValueError, match="^refusing to prune: the mart baseline of an unfinished replay$")'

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

control reversal-chain-missed booking-analytics/dbt/models/runner/affected.sql \
  '     or f.reversed_entry_id in (select fee_entry_id from new_fees)' \
  '' \
  tests/runner/test_equivalence.py::test_a_reversal_of_a_newly_arrived_reversal_is_recomputed \
  'assert outputs["incremental_with_retry"][table] == outputs["full_rebuild"][table], (name, table, "incremental")'

control carry-forward-not-in booking-analytics/dbt/macros/run.sql \
  '      and not exists (select 1 from keys as k where k.affected_key is not distinct from ({{ key }})::text)' \
  '      and ({{ key }})::text not in (select affected_key from keys)' \
  tests/runner/test_equivalence.py::test_a_null_key_group_of_the_base_is_carried_unchanged \
  'assert carried == planted and len(planted) == 1, (carried, planted)'

# U15: schedule, freshness, status, reconciliation
control no-own-run-skips warehouse-runner/runner/schedule.py \
  'while due <= finished and' \
  'while False and' \
  tests/runner/test_schedule.py::test_ticks_are_minute_aligned_and_each_missed_tick_is_one_skip \
  'assert [o for _, o in ticks][1:3] == ["skipped", "skipped"] and ticks[0][1] == "published"'

control no-freshness-gate warehouse-runner/runner/core.py \
  'if self.input_mode == "live" and (newest is None or (self.now() - newest).total_seconds() > FRESHNESS_S):' \
  'if False:' \
  tests/runner/test_schedule.py::test_a_stalled_live_source_is_blocked_stale_not_no_change \
  'assert (stale, state) == (None, "blocked_stale") and pointer(db) == published'

# KTD68: the idle pre-check and the manifest superset
control no-idle-precheck warehouse-runner/runner/core.py \
  'if not rebuild and base_counts is not None and tuple(now_counts) == tuple(base_counts):' \
  'if False:' \
  tests/runner/test_idle.py::test_an_idle_tick_records_no_change_without_sealing \
  'assert runner.tick() == (None, "no_change")'

control precheck-ledger-only warehouse-runner/runner/core.py \
  'if not rebuild and base_counts is not None and tuple(now_counts) == tuple(base_counts):' \
  'if not rebuild and base_counts is not None and now_counts[0] == base_counts[0]:' \
  "tests/runner/test_idle.py::test_a_new_row_in_any_input_seals_and_publishes[dimension]" \
  'assert state == "published" and run_id and pointer(db) == run_id != base'

control no-superset-check warehouse-runner/runner/core.py \
  '                if missing:' \
  '                if False:' \
  tests/runner/test_idle.py::test_a_manifest_that_lost_a_base_row_fails_the_run \
  'assert state == "failed" and states(db, run_id)[-1] == ("failed", "contract")'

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
  'schedule.Scheduler(runner, on_tick=on_tick).run_ticks(args.ticks)' \
  'schedule.Scheduler(runner, on_tick=on_tick).run_ticks(1)' \
  tests/runner/test_schedule.py::test_the_schedule_command_runs_its_bounded_ticks \
  'assert ticks == [("blocked_stale", None), ("blocked_stale", None)] and runs == 0'

# KTD64: check runs and the replay mart check
control check-publishes warehouse-runner/runner/core.py \
  '                if not publish:
                    self.record_state(conn, run_id, "checked")' \
  '                if False:
                    self.record_state(conn, run_id, "checked")' \
  tests/runner/test_check.py::test_a_check_run_builds_and_validates_but_never_publishes \
  'assert state == "checked" and pointer(db) == base'

control check-gated-by-freshness warehouse-runner/runner/core.py \
  'if publish and build_mode != "backfill":' \
  'if build_mode != "backfill":' \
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
