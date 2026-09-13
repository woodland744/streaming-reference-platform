---
title: A SECURITY DEFINER function's search_path held a schema its own caller could create objects in
date: 2026-10-12
category: security-issues
module: database/migrations (ops.seal_manifest)
problem_type: security_issue
component: database
symptoms:
  - "ops.seal_manifest ran as srp_owner with search_path = pg_catalog, ops, pg_temp"
  - "warehouse_runner, the role allowed to execute it, also held CREATE on ops"
  - "The M4 review showed a planted ops.||(bigint, bigint) operator would be chosen over pg_catalog's inside the function"
root_cause: missing_permission
resolution_type: migration
severity: high
tags: [postgresql, security-definer, search-path, operator-resolution, privileges, ddl-grants]
---

# A SECURITY DEFINER function's search_path held a schema its own caller could create objects in

## Problem

`ops.seal_manifest` (migration `0006_manifest.sql`) is a `SECURITY DEFINER` function owned by the NOLOGIN `srp_owner`. It followed the M2 hardening rule (KTD44): `pg_catalog` first and `pg_temp` last, with its own schema in between. Its caller, `warehouse_runner`, also held CREATE on `ops`. The M4 review found that the caller could therefore add functions or operators to a schema on the definer's path and have them run as `srp_owner` (plan KTD51).

## Symptoms

- `pg_catalog` first did not settle it. PostgreSQL resolves function and operator calls by best match across every schema on the path, not by first schema. The function's concatenations relied on implicit coercion to reach a `pg_catalog` operator. Per the review, an exact-type `ops.||(bigint, bigint)` planted by `warehouse_runner` would be the better match and would run as `srp_owner` (plan KTD51). The review reasoned this from the resolution rules; it was not demonstrated against the original function.
- The workspace rule at the time (`CLAUDE.md`, "PostgreSQL privilege hygiene") covered `pg_temp` placement only. A schema on the path that the caller can create in had not been considered.

## What Didn't Work

- **Putting `pg_catalog` first.** That only protects names `pg_catalog` matches at least as well as the planted object does. Implicit casts on built-in operators leave room for an exact-type impostor in a later schema.

## Solution

Migration `0007_manifest_hardening.sql`:
1. Sets `seal_manifest`'s path to `pg_catalog, pg_temp` only, and qualifies every object it uses.
2. Makes every concatenation an explicit `text || text`, so no implicit-cast lookup happens.
3. Revokes CREATE on `ops` from `warehouse_runner`. `wh` keeps CREATE, because dbt creates its tables there, and no definer function has `wh` on its path.

Tests in `tests/db/test_roles.py`:
- `test_security_definer_paths_hold_no_writable_schema` requires every definer's path to be `pg_catalog`, schemas no login role can create in, and `pg_temp`. Its control grants CREATE on `ingest` to `loader`, and the check reports it.
- `test_login_roles_create_only_where_the_plan_says` requires the only CREATE any login role holds to be `warehouse_runner` on `wh`.
- `warehouse_runner` creating `ops.f(bigint, bigint)` is denied (`docs/evidence/m4.md`, "Must-fix items", item 1).

## Why This Works

A definer function runs with its owner's rights, so every name it resolves is a place a caller's code can enter. Removing every caller-writable schema from the path leaves only `pg_catalog`, which no login role can write, and the session's own `pg_temp`, which is last and covered by `REVOKE TEMPORARY` (KTD44). Explicit casts remove the coercion gap that made a better-matching impostor possible. The two role tests turn a property of the grants as a whole into something CI checks for every definer function, not just this one.

## Prevention

- The workspace `CLAUDE.md` rule now carries the general form: no schema any caller can CREATE in on a definer's path, prefer `pg_catalog, pg_temp` with qualified names and explicit casts. This doc records where DC hit it and how the repo checks it.
- When a role gains a CREATE grant (U13 runner tables, M6 publication), rerun `test_security_definer_paths_hold_no_writable_schema` and `test_login_roles_create_only_where_the_plan_says`. Update the second test's expected grants in the same commit, with the decision recorded in the plan.
- Keep dbt's writable schema (`wh`) off every definer path.

## Related Issues

- Plan KTD44 (M2 hardening) and KTD51 (manifests, corrected after the M4 review).
- Workspace `CLAUDE.md`, "PostgreSQL privilege hygiene".
