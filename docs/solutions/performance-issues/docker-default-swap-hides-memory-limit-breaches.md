---
title: Docker's default swap allowance hides a container that has outgrown its memory limit
date: 2026-10-12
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
- The implementer read the cgroup counters by hand and recorded 2,711 `memory.events` `max` hits and about 78 MB swapped for Grafana (`docs/evidence/m0.md`, "Deviations from the plan"). The automated facts collection did not capture these counters.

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

2. Enforce the rule in the checker for both the rendered config and the running containers. `scripts/check_compose.py:112-113` fails `swap_not_capped` when `memswap_limit` differs from `mem_limit` in `docker compose config`. `scripts/check_compose.py:170` fails it when a live container's `MemorySwap` differs from its `Memory`, which catches containers started from an older config. `tests/infra/test_check_compose.py:137-138` and `test_container_with_uncapped_swap_fails` (line 170) show the rule can fail.

3. Size from the cgroup, not from `docker stats`. Grafana 13.2.3 needs more than 256m at idle even with the unused plugin backends disabled; 384m measured 149.2 MiB at idle with zero `max` events (`docs/evidence/m0.md`, idle stack table).

## Why This Works

With cgroup v2, `memory.max` caps RAM and `memory.swap.max` caps swap separately. Docker maps `memswap_limit` to RAM plus swap, and when it is unset Docker allows the same amount again as swap. A service at its RAM limit therefore keeps allocating into swap, and nothing fails visibly: the process slows, the health check passes, and the budget is quietly doubled. Setting `memswap_limit` equal to `mem_limit` sets the swap allowance to zero. Memory pressure then shows as reclaim, `memory.events` `max` hits or an OOM kill, all of which the evidence can observe.

## Prevention

- Every compose service in this workspace that sets `mem_limit` should also set `memswap_limit` to the same value. The KW, JH and CH compose files set `mem_limit` without `memswap_limit` as of this writing, so each of their services may also use swap equal to its limit.
- A budget check should read the effective limits from `docker inspect` (`Memory` and `MemorySwap`) and fail when they differ, not only check that `mem_limit` is set.
- Memory evidence should come from the cgroup (`memory.current`, plus `memory.events` `max` and `oom_kill`), not from `docker stats`. `scripts/docker_facts.sh` records `memory.max` and `memory.current` but not `memory.events`. Adding that file to the facts would let a check fail on `max` hits during a measured run instead of relying on a hand read.
- Size services at the current version's measured idle footprint plus load headroom, and take any increase from another service so the track total stays fixed.

## Related Issues

- `KW/agentic-code-reviewer/docs/solutions/workflow-issues/evidence-must-prove-what-it-claims.md` (workspace path): the same failure family, where a check passed while the condition it claimed was not in force.
- Plan KTD2, KTD17 and KTD18 in `docs/plans/2026-10-12-0436-feat-streaming-reference-platform-plan.md`.
