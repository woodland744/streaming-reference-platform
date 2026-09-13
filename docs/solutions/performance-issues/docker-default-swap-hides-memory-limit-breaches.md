---
title: Docker's default swap allowance hides a container that has outgrown its memory limit
date: 2026-10-12
last_updated: 2026-10-12
category: performance-issues
module: compose stack and check_compose
problem_type: performance_issue
component: infrastructure
symptoms:
  - "Grafana stayed healthy at idle while its cgroup sat at 253.9 of 256 MiB"
  - "docker stats reported only 228.9MiB / 256MiB (89%) for the same container"
  - "docker inspect showed MemorySwap at twice Memory on every service, although compose set only mem_limit"
root_cause: config_error
resolution_type: config_change
severity: high
retire_when: "Docker stops defaulting MemorySwap to twice Memory when only mem_limit is set; check with docker inspect --format '{{.HostConfig.MemorySwap}}' on a service that sets mem_limit alone."
tags: [docker-compose, mem-limit, memswap-limit, cgroup-v2, swap, resource-budget, grafana, evidence]
---

# Docker's default swap allowance hides a container that has outgrown its memory limit

## Problem

The track budget (about 3 CPUs and 5 GB) is enforced through each service's `mem_limit`. Docker's default for a container with only `mem_limit` set is a swap allowance equal to that limit. So a service that outgrows its limit spills into swap and keeps running. It stays healthy, and the budget the checker approved is not the memory the stack can actually use.

## Symptoms

- In the first M0 measurement (`docs/evidence/raw/facts-m0-demo-20261012T050803Z/`), Grafana's cgroup `memory.current` was 266,268,672 bytes (253.9 MiB) against `memory.max` 268,435,456 (256 MiB). Its health check still passed.
- `docker stats` for the same container in the same snapshot reported `228.9MiB / 256MiB` (89%). The CLI subtracts inactive file cache, so it showed headroom that the cgroup did not have.
- `docker inspect` in that snapshot reported `HostConfig.MemorySwap` at exactly twice `HostConfig.Memory` for every service (for Grafana, 536,870,912 against 268,435,456). The compose file set only `mem_limit`.
- Reproduced after the M0 review with Grafana's original settings (256m, default swap) and only core beside it: after 120 s its cgroup showed `memory.peak` 268,439,552 bytes against the 268,435,456 limit, `memory.swap.current` 36,614,144 and `memory.events` `max 1100`, with `oom` and `oom_kill` still 0 (`docs/evidence/m0.md`, "Live breach check"). The process kept running and healthy throughout. An earlier hand-read figure of 2,711 `max` hits and 78 MB swapped was never saved and is withdrawn (`docs/evidence/m0.md`, "Corrections").

## What Didn't Work

- **Trusting health checks and `docker stats`.** Both looked fine. The health check only proves the process answers. `docker stats` excludes reclaimable cache, so a container pinned at its limit can show 89%.
- **Shrinking Grafana instead of resizing it.** Disabling the 12 unused bundled datasource backends (`GF_PLUGINS_DISABLE_PLUGINS`) and setting `GOMEMLIMIT: 224MiB` were not enough to fit Grafana 13.2.3 in 256m at idle. The breach only ended when the limit rose to 384m, with 128 MiB taken from PostgreSQL to keep the demo total unchanged (plan KTD17).

## Solution

1. Set `memswap_limit` equal to `mem_limit` on every service (`compose.yaml`), so a container that outgrows its limit is reclaimed or OOM-killed instead of quietly swapping:

   ```yaml
   grafana:
     mem_limit: 384m
     memswap_limit: 384m
   ```

2. Enforce the rule in the checker for both the rendered config and the running containers. In `scripts/check_compose.py`, `check_config` fails `swap_not_capped` when `memswap_limit` differs from `mem_limit` in `docker compose config`, and `check_containers` fails it when a live container's `MemorySwap` differs from its `Memory`, which catches containers started from an older config. The `swap_not_capped` cases and `test_container_with_uncapped_swap_fails` in `tests/infra/test_check_compose.py` show the rule can fail, and `swap_not_capped` is one of the required rendered negative controls.

3. Size from the cgroup, not from `docker stats`. Grafana 13.2.3 needs more than 256m at idle even with the unused plugin backends disabled; 384m measured 149.2 MiB at idle with zero `max` events (`docs/evidence/m0.md`, idle stack table).

## Why This Works

With cgroup v2, `memory.max` caps RAM and `memory.swap.max` caps swap separately. Docker maps `memswap_limit` to RAM plus swap, and when it is unset Docker allows the same amount again as swap. A service at its RAM limit therefore keeps allocating into swap, and nothing fails visibly: the process slows, the health check passes, and the budget is quietly doubled. Setting `memswap_limit` equal to `mem_limit` sets the swap allowance to zero. Memory pressure then shows as reclaim, `memory.events` `max` hits or an OOM kill, all of which the evidence can observe.

## Prevention

- Every compose service in this workspace that sets `mem_limit` should also set `memswap_limit` to the same value. As of 2026-10-12, JH's `workflow-management-app` caps swap on every service and checks it, and so does KW's `llm-evaluation-platform`; KW's `agentic-code-reviewer` and CH's `cloud-developer-platform` set `mem_limit` without `memswap_limit`.
- A budget check should read the effective limits from `docker inspect` (`Memory` and `MemorySwap`) and fail when they differ, not only check that `mem_limit` is set.
- Memory evidence should come from the cgroup (`memory.current`, plus `memory.events` `max`, `oom` and `oom_kill`), not from `docker stats`. `scripts/docker_facts.sh` collects those counters per container and `check_compose` fails `memory_limit_hit` when any is above zero (`check_containers` in `scripts/check_compose.py`). A hand read that is not saved is not evidence: the first figures for this breach had to be withdrawn.
- Size services at the current version's measured idle footprint plus load headroom, and take any increase from another service so the track total stays fixed.

## Related Issues

- `KW/agentic-code-reviewer/docs/solutions/workflow-issues/evidence-must-prove-what-it-claims.md` (workspace path): the same failure family, where a check passed while the condition it claimed was not in force.
- `docs/solutions/workflow-issues/compose-checks-must-judge-the-running-stack-in-total.md`: the sibling lesson, that limits and isolation have to be checked on everything running, in total, against an allowlist.
- Plan KTD2, KTD17, KTD18 and KTD26 in `docs/plans/2026-10-12-0436-feat-streaming-reference-platform-plan.md`.
