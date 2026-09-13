---
title: An append-only source with build-time not_null tests turns one bad row into a failure of every later run
date: 2026-10-13
category: logic-errors
module: loader, source.dimension_revision and the dbt history models
problem_type: logic_error
component: data_model
symptoms:
  - "A property revision without region was accepted into source.dimension_revision"
  - "From then on every build failed its not_null test, including incremental runs over unrelated changes"
  - "Nothing could remove the row, because source tables reject UPDATE and DELETE"
root_cause: missing_validation
resolution_type: code_fix
severity: high
tags: [append-only, validation-at-ingest, dbt-tests, poison-record, dimensions, contracts]
---

# An append-only source with build-time not_null tests turns one bad row into a failure of every later run

## Problem

Source tables are append-only by design (triggers since migrations 0002 and 0003), so manifests reproduce their inputs. Required dimension attributes (`region` for properties, `segment` for customers) were checked only by dbt `not_null` tests at build time. rev-dc found a poison case: a property revision without `region` was accepted at load. Every run seals all source rows, so every later build carried the bad row and failed its tests, including incremental runs over unrelated changes. The row could not be deleted. The only escape was appending a corrected revision by hand, and in the meantime nothing published (plan KTD70).

## What Didn't Work

- **Build-time validation alone.** It reports the problem but cannot route around it. Under append-only storage with full manifests, a rejected row is rejected again on every run.
- **Treating it like fee conflicts.** Fee conflicts enter source and are decided in the build, in commit order, because their meaning depends on order. A missing required attribute has no order-dependent meaning, so it belongs at the door.

## Solution

KTD70 and KTD76:
- `contracts/dimension-attributes.json` lists each dimension's required attributes.
- The loader rejects a revision whose required attribute is missing, null, not a string or empty, or that has no `attributes` object at all. It writes the rejection to `source.dimension_rejection` with reason `dimension_missing_attribute`. The rejection keeps the dimension, key, revision and content hash, never the attribute values. An identical re-load is a no-op.
- Migration `0015_dimension_attributes.sql` adds the same rule as a CHECK on `source.dimension_revision`, so a direct insert is refused too.
- A fixture test requires every fixture revision to carry its attributes, so the independent oracle never meets a rejected revision.

## Why This Works

Under append-only storage with full-history manifests, the only place a row can be refused is before it is stored. Validating there, with a recorded rejection and a database CHECK behind it, keeps the bad input visible without letting it into every future run.

## Prevention

- For every append-only table, sort each invariant into one of two kinds:
  - **order-independent** (well-formedness, required fields): enforce it at insert, as a loader check plus a CHECK constraint;
  - **order-dependent** (conflicts, reversals): record the row and decide in the build.
- A build-time test on append-only input should never be the first line of defence for something the insert could have refused.
- Add a scenario for each poison shape: one bad row, then an unrelated valid change, which must still publish.

## Related Issues

- Plan KTD53 (fee conflicts decided in the build), KTD70, KTD76.
