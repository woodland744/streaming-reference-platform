---
title: A per-service compose checker passes while the running stack breaks the budget and isolation rules
date: 2026-10-12
last_updated: 2026-10-12
category: workflow-issues
module: check_compose, docker_facts.sh and run_exclusive.sh
problem_type: workflow_issue
component: development_workflow
symptoms:
  - "check_compose passed at M0 while dev ran beside the full demo stack, 3.90 CPUs and 6336 MiB of limits against a 3 CPU / 5120 MiB track budget"
  - "Two make targets started dev without stopping the analytics and ops services, and the evidence claimed every dev run did"
  - "Keys such as pid, ipc, security_opt, devices, sysctls and a bind hidden in a named volume's driver options were not checked at all"
  - "A Grafana container hitting its memory limit passed every automated check"
root_cause: missing_validation
resolution_type: tooling_addition
severity: high
tags: [docker-compose, resource-budget, isolation, allowlist, cgroup-v2, memory-events, negative-controls, evidence]
---

# A per-service compose checker passes while the running stack breaks the budget and isolation rules

## Context

The workspace rules are about what runs: the track's containers together stay around 3 CPUs and 5 GB, nothing gets host namespaces, devices or the Docker socket, and only the repo is bind-mounted. The first M0 `check_compose` (commit `fda3e43`) checked a different thing. It checked each service in the rendered compose file, plus profile combinations it was told about, against a short list of forbidden keys. That passed, and the M0 code review then found three ways the running stack broke the rules anyway:

- **The budget is a property of the running set, not of a file.** `docker compose run --rm dev` started a container that no profile combination accounted for. During M0, `dev` (1 CPU, 1280 MiB) ran twice beside the full demo stack, for about 10 s each, holding 3.90 CPUs and 6336 MiB of limits (`docs/evidence/m0.md`, "Decisions and incidents"). `make test-host` and `make lock` started `dev` without stopping the extras, although the first evidence file said every dev run did (`docs/evidence/m0.md`, "Corrections", item 1). The budget is also shared by every DC repo, which a single repo's compose file cannot see.
- **A denylist only catches what its author thought of.** The checker looked for `privileged`, host networking, the Docker socket and added capabilities. `pid: host`, `ipc: host`, `security_opt`, `devices`, `sysctls`, `cgroup_parent` and a named volume whose driver options (`o=bind`, `device`) mount a host path all passed.
- **A limit that is set is not a limit that is respected.** Nothing read the kernel's record of limit hits, so Grafana pinned at its memory limit passed every check (see the sibling learning on swap).

## Guidance

Check the running containers, in total, against an allowlist, and prove each check can fail.

1. **Collect every running container of the track, not just this project's** (`scripts/docker_facts.sh`, filter `label=jobs.team=dc`). Sum their CPU and memory limits and fail `over_budget_running` above 3.00 CPUs or 5120 MiB (`check_containers` in `scripts/check_compose.py`).
2. **Refuse to start a test container that would break the total.** `scripts/run_exclusive.sh` holds an `flock` for the whole command, refuses while another `dev` runs, and exits 4 when the running dc limits plus `dev`'s own would exceed the budget (`BUDGET_CPUS`, `BUDGET_MIB` and the budget verdict in `scripts/run_exclusive.sh`). Every `make` target that starts a tools container goes through `stop-extras` and this wrapper. A wrapper that runs inside another holds the outer lock instead of taking its own (`RUN_EXCLUSIVE_HOLDER`, plan KTD33).
3. **Allowlist service keys.** Any key outside the set the stack uses fails `disallowed_key` (`ALLOWED_KEYS` and `check_service_isolation` in `scripts/check_compose.py`). Namespace keys and the dangerous named keys get their own failure reasons. The same rules run against the live containers' `HostConfig`, so a container started from an older config or by hand is caught too. Named volumes with `device` or `o=bind` options and `file:` secrets and configs are treated as binds (the volume, secret and config checks in `scripts/check_compose.py`).
4. **Read the kernel's verdict on limits.** Collect `memory.events` (`max`, `oom`, `oom_kill`) per container and fail `memory_limit_hit` on any non-zero counter (`scripts/docker_facts.sh`; `check_containers` in `scripts/check_compose.py`).
5. **Treat a restart as a failure of the counters.** A restarted container gets a new cgroup, so its `memory.events` start again at zero, and a JVM can die on its own metaspace or heap limit without any cgroup event at all. `check_compose` fails `container_restarted` for any project container with `RestartCount` above zero (`check_containers` in `scripts/check_compose.py`). This was added in M2, after a TaskManager restart hid a metaspace leak from a check that read only `memory.events` (`docs/solutions/runtime-errors/flink-shaded-job-jar-leaks-metaspace-per-job-cycle.md`). `RestartCount` alone is not enough either: recreating a container (`docker compose up` after a config change, `down` then `up`, or a manual `rm`) gives a new container with `RestartCount` 0 and a fresh cgroup. So `make up` records an identity baseline (container `Id` and `StartedAt`) through `scripts/stack_baseline.sh`, and `check_compose` fails `container_replaced` when a running container no longer matches it. A scenario that restarts a container on purpose must accept the new identity with a reason (`stack_baseline.sh accept SERVICE REASON`, logged in `docs/evidence/raw/stack-baseline-accepted.log`). The evidence must then say that `memory.events` cover only the time since that accepted restart (plan KTD45; `docs/evidence/m3.md`, "Baseline and memory").
6. **Require the negative controls, rendered through the real tool.** Nine overlays in `tests/infra/negative/` are rendered by `docker compose config`. Each must fail for the reason in its file name, and a missing one fails `negative_missing` (`REQUIRED_NEGATIVES` and `check_negatives` in `scripts/check_compose.py`).

## Why This Matters

A compose checker is evidence for the workspace rules, so it inherits the rule from the KW evidence learning: a check that cannot see the condition it claims to guard will pass when the condition is broken. Each gap here was invisible from the compose file alone. An ad-hoc `docker compose run`, another repo of the same track, a key nobody listed, a limit the process keeps hitting: all of these happen on a shared host, and all of them passed. Without the running-total check, two teams' stacks or a stray test container can take the host past every track's budget while each checker reports green.

## When to Apply

- Any repo in this workspace whose checker reads only `compose.yaml`, or inspects services one at a time. As of 2026-10-12, JH's `scripts/check-compose.sh` checks per-service keys in the rendered config (limits, swap, privileged, host network, socket). KW's `agentic-code-reviewer` `scripts/check-compose.sh` inspects one throwaway container per service against fixed fields. Neither sums the limits of everything running for its track, or allowlists keys.
- Any new way of starting a container (a script with `docker run`, a new tools service, a scenario driver). It needs to go through the same total-budget gate.
- Any evidence row that says "every run did X". Back it with the wrapper that enforces X, not with a description of habit.

## Examples

Before (`fda3e43`): `check_compose` passed on the demo stack while `make test-host` could start `dev` beside it. Total limits were 3.90 CPUs and 6336 MiB, and nothing failed.

After (`1da39ab`): the checker's unit tests show the "demo + dev" combination failing with 3.70 CPUs / 6080 MiB of limits. `run_exclusive.sh` refuses with exit 4 when core plus producer and probe plus `dev` would hold 3.20 CPUs. The reproduced Grafana breach fails `memory_limit_hit ... memory.events max=1100` (`docs/evidence/m0.md`, "Live breach check").

## Related

- `docs/solutions/performance-issues/docker-default-swap-hides-memory-limit-breaches.md`: the swap half of the same problem, where a limit that is set is not a limit that holds.
- `KW/agentic-code-reviewer/docs/solutions/workflow-issues/evidence-must-prove-what-it-claims.md` and `KW/agentic-code-reviewer/docs/solutions/security-issues/eslint-isolation-canary-test-was-vacuous.md` (workspace paths): checks that could not fail, and negative controls.
- Plan KTD26 and KTD27 in `docs/plans/2026-10-12-0436-feat-streaming-reference-platform-plan.md`.
