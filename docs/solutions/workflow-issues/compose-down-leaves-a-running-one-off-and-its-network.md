---
title: docker compose down leaves a running one-off container, and the project network it holds
date: 2026-10-13
category: workflow-issues
module: scripts/lib_teardown.sh and the clean-clone check
problem_type: workflow_issue
component: development_workflow
symptoms:
  - "Clean-clone runs passed while their compose project networks were left behind"
  - "The demo producer, started with docker compose run -d, was still running after down -v --remove-orphans"
root_cause: missing_workflow_step
resolution_type: code_fix
severity: medium
tags: [docker-compose, teardown, one-off-containers, networks, clean-clone, cleanup-proof]
---

# docker compose down leaves a running one-off container, and the project network it holds

## Problem

The clean-clone release check tore its project down with `docker compose down -v --remove-orphans`. The demo starts its producer as a one-off with `docker compose run -d`. That still-running one-off was not stopped, and it kept the project's network alive, so each clean-clone run leaked a network while reporting success. The release review caught it (plan KTD76; `docs/evidence/m7.md`).

## Solution

`scripts/lib_teardown.sh` `teardown_project`:
1. Stops every container labelled with the project (`com.docker.compose.project`), one-offs included, with `docker stop -t 10`.
2. Then runs `down -v --remove-orphans` with `--profile '*'`.
3. Then fails if any container, network or volume of the project remains.

The caller runs it under the errexit wrapper from `CLAUDE.md`. A shim-docker test covers both branches with a control. The networks leaked by earlier runs were confirmed as this track's (labels, no containers) before removal.

## Why This Works

`down` acts on the project's services. A running one-off is outside that set, and `--remove-orphans` did not remove it while it was running. Stopping by label catches everything the project started, however it was started. The final "nothing remains" check turns a silent leak into a failed teardown.

## Prevention

- Every teardown ends with a proof that nothing of the project remains (containers, networks, volumes), not just a successful `down`.
- Anything started with `compose run -d` must be stopped by label before `down`.
- This adds to the workspace rules "Unique compose project names per run" and "Delete only what you provably created" (`CLAUDE.md`): remove by your own project label, then verify.
