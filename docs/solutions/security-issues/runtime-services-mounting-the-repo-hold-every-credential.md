---
title: Runtime services that mount the repo read-only still hold every credential in it
date: 2026-10-12
category: security-issues
module: compose.yaml (x-python anchor) and check_compose
problem_type: security_issue
component: infrastructure
symptoms:
  - "warehouse-runner, dashboard, producer and probe mounted .:/workspace:ro through one YAML anchor"
  - "compose.yaml holds the PostgreSQL superuser password and database/migrate.py holds every role's local default"
  - "A scan of the producer container found the superuser password and every role's default"
root_cause: config_error
resolution_type: config_change
severity: high
tags: [docker-compose, bind-mounts, credentials, least-privilege, yaml-anchors, secrets-scan]
---

# Runtime services that mount the repo read-only still hold every credential in it

## Problem

To give every Python service the same code, the first compose file used one `x-python` anchor that mounted the whole repo read-only (`.:/workspace:ro`) into warehouse-runner, dashboard, producer and probe. Read-only stops writes, not reads. The repo contains `compose.yaml` with the superuser password, and `database/migrate.py` with every role's local default password (`<role>-local`). So the dashboard, which should connect only as `dashboard_reader`, could read the superuser credential from its own filesystem. The review caught it as a cross-track rule change (plan KTD58).

## Symptoms

- The live control in `tests/infra/test_runtime_secrets.sh` rebuilds the old shape, the producer with the repo mounted read-only. Its scan finds the superuser password and the role-default pattern (`docs/evidence/m4.md`, "Runtime mounts and credentials").
- Nothing failed functionally. Each service used the right role, so the excess access was invisible to every test that checked behaviour.

## What Didn't Work

- **Read-only mounts.** They protect the repo from the container, not the secrets from the container.
- **A YAML anchor for convenience.** It spread the widest mount to every service that shared the anchor, including ones (probe) with no code at all.

## Solution

KTD58:
- **Mounts.** Each runtime service mounts only the directories its code uses, read-only:
  - warehouse-runner: `booking-analytics/dbt`;
  - dashboard: `booking-analytics/dashboard`;
  - producer: `producer/`, two step scripts, `scenarios/`, the fixtures and `contracts/`;
  - probe: nothing yet.
  Only `dev` keeps the repo mount.
- **Credentials.** Each service holds only its own role's password, as `SRP_<ROLE>_PASSWORD` in its environment. `producer/credentials.py` falls back to the migrator's defaults only where `database/` exists, which is `dev`. Steps that need the superuser run in `dev`.
- **Rendered policy.** `check_compose` rules each have a rendered negative control:
  - `repo_mount`: the repo root, or a parent of it, mounted outside dev;
  - `secret_mount`: `compose.yaml`, `Makefile`, `.env` or `database/` mounted outside dev;
  - `foreign_secret`: another role's password variable, or the superuser password outside postgres and dev.
- **Live policy.** `test_runtime_secrets.sh` passes every secret and the default pattern to the scan on stdin, never in argv or a file. It then scans each runtime container's environment and every file:
  - producer finds only `observer`;
  - warehouse-runner finds only `warehouse_runner`;
  - dashboard finds only `dashboard_reader`;
  - probe finds nothing.
  Controls: the old repo-mounting producer, and `dev`, each find the superuser.

## Why This Works

A container's credentials are whatever it can read: its environment and its filesystem. Mounting only the code a service runs, and injecting only its own role's password, makes "this service connects as role X" true at the filesystem level too. Then a compromise or a bug in the dashboard is limited to `dashboard_reader`. The scan proves it per container, without the scan itself spreading the secrets through arguments or files.

## Prevention

- In every track: never give a runtime service the repo mount for convenience. A local default password in a committed file is still a credential to every container that can read the file.
- Treat YAML anchors and extension fields as policy. Anything put into a shared anchor reaches every service that uses it.
- Prove least privilege live with a secrets scan that finds exactly the expected credential per container, plus a control that shows the scan finds a planted one.
- The workspace `CLAUDE.md` now carries the general rule ("Runtime services never mount the repo root"). This doc records DC's mounts, its three `check_compose` rules and the stdin-only secrets scan.

## Related Issues

- Plan KTD58; `CLAUDE.md`, "Untrusted text never gains authority" (keep secrets out of what untrusted code can reach).
- `docs/solutions/workflow-issues/compose-checks-must-judge-the-running-stack-in-total.md`: the rendered-negative-control pattern these rules reuse.
