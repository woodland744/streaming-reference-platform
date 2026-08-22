---
title: Run-scoped dbt builds succeeded for a run that was never sealed and for a column whose type had drifted
date: 2026-10-12
last_updated: 2026-10-12
category: logic-errors
module: booking-analytics/dbt (run_scoped materialization, assert_sealed)
problem_type: logic_error
component: data_model
symptoms:
  - "A dbt build for a run_id with no ops.run row ran every model and wrote nothing, with no error"
  - "A rebuild into a table whose net_fee_minor column had become numeric succeeded and cast the values silently"
  - "A drift check that compared column names only passed the type change"
root_cause: missing_validation
resolution_type: code_fix
severity: high
framework_version: dbt-core 1.12.5, dbt-postgres 1.11.0
tags: [dbt, materialization, run-id, manifest, schema-drift, format-type, negative-controls]
---

# Run-scoped dbt builds succeeded for a run that was never sealed and for a column whose type had drifted

## Problem

Every warehouse model in this repo is built per `run_id` by the custom `run_scoped` materialization (`booking-analytics/dbt/macros/run_scoped.sql`, plan KTD52). Each model reads only its run's sealed manifest. The first M4 version had two ways to report success while producing wrong output, and the M4 review found both (`docs/evidence/m4.md`, "Must-fix items", items 2 and 3):

1. **An unsealed run built cleanly.** Staging joins sources through the run's manifest tables. A `run_id` with no seal, from a typo or a rolled-back `ops.seal_manifest`, joined to nothing. Every model then ran and inserted zero rows, and the build reported success.
2. **Schema drift was checked by name only.** `run_scoped` inserts into an existing table on later builds. Its drift check compared column names, so a column whose type had changed (for example `net_fee_minor` to `numeric`) passed. PostgreSQL's INSERT then cast the values on the way in, and the generation silently changed type and precision.

## Symptoms

- No error in either case. Both builds exited successfully, and both were visible only by inspecting the tables.
- The mutation run at review time shows the second case: with the comparison reduced to names only, `test_a_changed_column_fails_the_rebuild_and_keeps_the_rows[mart_fee_daily-ALTER COLUMN net_fee_minor TYPE numeric]` fails because `dbtRunnerResult(success=True ...)` (`docs/evidence/raw/m4/mutation-drift-names-only.txt`, raw evidence). The added-column case still passes under that mutation, which is why a names-only check looked sufficient.

### Recurrence in M5: a published run could be rebuilt

M5 added publication (`ops.publish`, plan KTD59). `assert_sealed` checked only that the run had an `ops.run` row, so `dbt build` for an already published `run_id` still passed the pre-hook. `run_scoped` then deleted and reinserted that run's rows, and readers of the published generation could see its contents change. That broke R29 (a published generation is fixed) and KTD9 ("seal a new run instead"). The M5 review caught it.

Fix: `assert_sealed` also raises `this run is published and cannot be rebuilt; seal a new run instead` when the run is in `ops.publication` (`booking-analytics/dbt/macros/run.sql`). `test_a_published_run_cannot_be_rebuilt` (`tests/analytics/test_metrics.py`) publishes a run, snapshots every published view as `dashboard_reader`, rebuilds, and requires the build to fail with that message and the published rows to be unchanged. Control: removing the check (`docs/evidence/m5.md`, "Must-fix items", item 1). The general point: a guard on a scope has to cover every state that forbids writing to it, not just whether the scope exists.

## What Didn't Work

- **Relying on dbt's own drift handling.** The standard incremental `delete+insert` strategy stages through a temporary table, and no login role here may create temporary objects (KTD44). The custom materialization exists for that reason, so it has to carry its own checks.
- **Grain and relationship tests.** An empty run passes uniqueness and relationship tests trivially, and a cast value still satisfies a `not_null` or uniqueness test.

## Solution

- **Sealed runs only.** Every model runs the `assert_sealed` pre-hook (`booking-analytics/dbt/macros/run.sql`). It raises `this run is not sealed: no ops.run row; seal it with ops.seal_manifest first` before any row is written. The singular test `manifest_counts` requires staging to hold exactly the sealed counts, so a manifest entry whose source row no longer matches cannot silently drop out. Control: building `never-sealed` after a real run fails, and none of the 15 `wh` tables gains a row for it.
- **Names, types and order.** `run_scoped` builds a view of the model inside the model's transaction. It reads `(attname, format_type(atttypid, atttypmod))` from `pg_catalog.pg_attribute` for the view and for the table, fails on any difference, then drops the view. Controls: a type change and an added column each fail the rebuild, leaving the rows and no view behind. A rebuild after a lost row or stale rows restores exactly that run's rows and leaves another run's rows alone.
- **Bad identifiers never reach SQL.** `run_id` is checked with `re.fullmatch` before it is used as a literal, and a bad one fails without being echoed (KTD52, KTD54).

## Why This Works

Both failures were cases where "nothing went wrong" and "nothing was checked" looked the same. An explicit precondition (the seal exists) and an explicit postcondition (staging equals the sealed counts) give the build something to fail on. Comparing `format_type` output, which includes type modifiers, catches every change that an implicit assignment cast would hide. Running the comparison in the same transaction as the write means the check and the insert see the same table definition.

## Prevention

- Any custom materialization in this repo must state what it checks that dbt's built-in strategies would have checked, and prove each check with a control that mutates exactly that check, as `mutation-drift-names-only.txt` does.
- A build of a run-scoped model must fail when its scope does not exist, rather than producing an empty, valid-looking generation. U13's runner (KTD10) should keep `assert_sealed` as the last line of defence behind its own state machine.
- When comparing schemas, compare `format_type(atttypid, atttypmod)` and column order, not names.

## Related Issues

- Plan KTD51 (sealed manifests), KTD52 (`run_scoped`), KTD54 (oracle harness and controls).
- `docs/solutions/workflow-issues/compose-checks-must-judge-the-running-stack-in-total.md`: the same pattern for compose checks, where a check that cannot see the condition passes.
