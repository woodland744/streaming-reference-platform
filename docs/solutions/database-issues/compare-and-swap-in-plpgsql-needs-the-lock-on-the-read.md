---
title: A compare-and-swap in PL/pgSQL is only atomic if the read takes the row lock; READ COMMITTED does not re-check a variable
date: 2026-10-12
category: database-issues
module: database/migrations (ops.publish)
problem_type: database_issue
component: database
symptoms:
  - "ops.publish was tested only sequentially: a second publish against a stale base returned false"
  - "With the pointer read lacking FOR UPDATE, two concurrent publishes against the same base both returned true"
  - "The losing publish did block on the winner's row lock at its UPDATE, then overwrote the pointer anyway"
root_cause: concurrency
resolution_type: test_fix
severity: high
tags: [postgresql, plpgsql, compare-and-swap, select-for-update, read-committed, evalplanqual, concurrency-testing, lock-holder]
---

# A compare-and-swap in PL/pgSQL is only atomic if the read takes the row lock; READ COMMITTED does not re-check a variable

## Problem

`ops.publish(run_id, base_run_id)` is the warehouse's compare-and-swap: it moves the published pointer only while the pointer still equals the caller's base (plan KTD10, KTD59). It is written as PL/pgSQL. It reads the pointer into a variable, compares the variable with the base, returns false on a mismatch, and otherwise updates the pointer (`database/migrations/0009_publication_event.sql`). The function has read the pointer `FOR UPDATE` since migration 0008, but the first M5 tests checked it only sequentially, so nothing showed that the lock was what made it correct. A publish against a stale base returned false, which says nothing about two publishes against the same base at the same time. The M5 review required a forced interleaving.

## Symptoms

With the read written without `FOR UPDATE` (the review's control):
- A and B both read the pointer as NULL and both pass the compare.
- A updates the pointer and holds its transaction open. B's `UPDATE ops.published_pointer ... WHERE p.singleton` blocks on A's row lock, so the waiting itself looks correct in `pg_locks`.
- When A commits, B's UPDATE goes ahead. Under READ COMMITTED, PostgreSQL re-evaluates the UPDATE's own `WHERE` against the newly committed row version. That `WHERE` is only `p.singleton`, which still holds, so B overwrites the pointer. Both calls return true (`docs/evidence/m5.md`, "Must-fix items", item 2).

## What Didn't Work

- **Sequential tests.** They check the compare, not its atomicity.
- **Relying on the UPDATE's blocking.** The UPDATE does wait for the concurrent writer, but the re-check after the wait (EvalPlanQual) covers only the conditions inside that UPDATE statement. A comparison made earlier into a PL/pgSQL variable is not part of the statement and is never looked at again.

## Solution

- **Lock on the read (kept, now proven).** The pointer is read `FOR UPDATE` (`SELECT p.run_id INTO v_current ... FOR UPDATE`). B's read then waits for A's commit and returns A's new value, so B's compare fails and B returns false. An equivalent design puts the compare in the UPDATE itself, for example `UPDATE ... WHERE singleton AND run_id IS NOT DISTINCT FROM base RETURNING ...`, where the post-wait re-check does apply. This repo keeps the `FOR UPDATE` read because the function also needs the previous value for `ops.publication_event`. Without the test below, a later edit dropping `FOR UPDATE`, for example during a refactor, would have passed every test.
- **Forced-interleaving test.** `test_concurrent_publishes_on_one_base_serialise_and_exactly_one_wins` (`tests/db/test_publication.py`):
  1. A publishes against base NULL and does not commit.
  2. B publishes against the same base on a thread.
  3. A third connection, outside any transaction, waits until B's ungranted lock shows in `pg_locks`.
  4. Then A commits.
  5. The test asserts exactly `{"a": True, "b": False}`, the pointer at A's run, and exactly one `publication_event`.
- **Controls.** Removing `FOR UPDATE` and removing the compare each give two wins.

## Why This Works

`SELECT ... FOR UPDATE` makes the read and the write one critical section. The second caller cannot read the value it compares until the first caller's transaction ends, and under READ COMMITTED it then reads the committed value. Without it, the only serialization point is the UPDATE, and the UPDATE does not know about the comparison. The lock-holder test, rather than a race, makes the dangerous interleaving happen on every run (workspace `CLAUDE.md`, "Concurrency tests"). Counting outcomes catches the double win that a "pointer ends up at one of the two runs" assertion would accept.

## Prevention

- Any read-compare-write in PL/pgSQL or application code: either lock the row on the read, or move the compare into the write's `WHERE` and check the affected row count. A comparison held in a variable is invisible to READ COMMITTED's re-check.
- Test every compare-and-swap with a lock holder: hold one call open, prove the second waits, release, and assert exact outcomes and side-effect counts. U13's rollback and pruning reuse this CAS (KTD10), so they need the same test.
- Keep both controls (no lock, no compare). A test that still passes without the lock is not testing atomicity.

## Related Issues

- Workspace `CLAUDE.md`, "Concurrency tests" and "Assertions must be two-sided and controls must reach them".
- `JH/workflow-management-app/docs/solutions/database-issues/retries-hide-lock-order-deadlocks-in-concurrency-tests.md` (workspace path): the lock-holder test pattern.
- Plan KTD10 and KTD59.
