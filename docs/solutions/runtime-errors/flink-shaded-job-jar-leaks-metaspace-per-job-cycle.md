---
title: Shading JDBC, Kafka and Jackson into a Flink job jar leaks metaspace on every submit and cancel, and the restart hides it
date: 2026-10-12
category: runtime-errors
module: flink job packaging and check_compose
problem_type: runtime_error
component: infrastructure
symptoms:
  - "TaskManager metaspace grew about 14 MB and 2,000 classes per job submit/cancel cycle: 38.6 MB after one, 173 MB after ten"
  - "After about 17 cycles the TaskManager JVM failed against its 256 MB metaspace limit and restart on-failure brought it back"
  - "The cgroup memory.events stayed at max 0 and oom_kill 0 throughout, so the evidence first reported no memory problem"
  - "The restarted container had a fresh cgroup, so every counter began again at zero"
root_cause: memory_leak
resolution_type: config_change
severity: high
framework_version: flink 2.2.1
tags: [flink, classloader, metaspace, maven-shade, jdbc, drivermanager, restart-count, memory-events, evidence]
---

# Shading JDBC, Kafka and Jackson into a Flink job jar leaks metaspace on every submit and cancel, and the restart hides it

## Problem

The M2 job jar shaded the Kafka connector and client, the PostgreSQL JDBC driver and Jackson. Flink loads a job jar in a per-job class loader. That loader stayed reachable after the job was cancelled, so each submit/cancel cycle left about 2,000 classes in the TaskManager's metaspace. Scenario tests submit and cancel the job once per scenario, so a normal test session killed the TaskManager. The first M2 evidence then reported no memory events.

## Symptoms

- The reproduction probe (`docs/evidence/raw/m2-tm-leak-repro.log`, not committed) read TaskManager JVM metrics from the Flink REST API after each cycle. Classes loaded went from 7,528 to 27,834 over ten cycles. Metaspace used went from 38,570,376 to 172,951,568 bytes, and the cgroup's `memory.current` went from 400 MiB to 778 MiB.
- After about 17 cycles the JVM hit its metaspace limit and exited. That limit is 256 MB, Flink's default `taskmanager.memory.jvm-metaspace.size`, which `flink/conf/config.yaml` does not override for the TaskManager. `restart: on-failure` restarted the container during the final M2 run (`RestartCount` 1 in `docs/evidence/raw/facts-m2-final-after-load/containers.json`, raw evidence not committed; `docs/evidence/m2.md`, "Correction").
- `memory.events` showed `max 0`, `oom 0`, `oom_kill 0` in every probe line. The JVM failed on its own metaspace limit before the cgroup limit was reached, so the kernel never recorded a limit event.
- The scenario results were still correct, because the job restarted and ingestion is idempotent. Nothing in the functional output pointed at the leak.

## What Didn't Work

- **Trusting `memory.events` alone.** It is the kernel's record of cgroup limit hits. A JVM-internal limit (metaspace, heap, direct memory) fails the process without touching the cgroup limit. When a container restarts, Docker creates a new cgroup, so even a real limit hit is erased.
- **Reading a growing figure as load.** An earlier note recorded "725 MB after nine cycles" as the TaskManager's footprint under load (plan KTD41). It was this leak.

## Solution

1. **Load the job's third-party runtime dependencies once, from Flink's `lib/`.** `maven-dependency-plugin` `copy-dependencies` writes them to `flink/target/lib` (the `runtime-lib` execution in `flink/pom.xml`, whose comment records the reason). The `flink-job` image copies that directory to `/opt/flink/lib` (the `flink-job` stage of `Dockerfile`). The shaded `booking-job.jar` now holds only this project's classes and contract files. `commons-lang3` is left out because `flink-dist` already contains it (plan KTD42).
2. **Fail any restarted container.** `check_compose` fails `container_restarted` for any container of the project whose `RestartCount` is above zero, with the message that its `memory.events` were reset (`check_containers` in `scripts/check_compose.py`).
3. **Probe JVM metrics across cycles, not only once.** After the fix, 12 cycles added about 45 classes and 0.3 MB of metaspace each: 40.1 MB after one cycle, 67.3 MB after twelve. The TaskManager's cgroup memory stayed between 375 and 412 MiB, with no restart (`docs/evidence/m2.md`, "Memory under load").

## Why This Works

Classes loaded by Flink's system class loader from `lib/` are shared across jobs and loaded once. Classes inside the job jar belong to the job's child-first class loader, which can only be collected when nothing outside the job still references it. JDBC drivers register themselves with the JVM-wide `java.sql.DriverManager` when loaded. The M2 investigation attributed the reachable loader to that registration, which keeps the job's driver class, and through it the job's class loader, alive after cancel. No heap dump confirmed it. Shaded Kafka and Jackson classes then stay with that loader. Moving the dependencies to `lib/` means nothing job-scoped holds a JVM-wide reference, which the flat metaspace after the fix confirms.

`RestartCount` covers the evidence side. A restart is the only trace a JVM-internal out-of-memory leaves at the container level, and it is also what erases the cgroup counters.

## Prevention

- In any Flink job in this workspace, keep connectors, JDBC drivers and other libraries that register JVM-wide state (drivers, `ServiceLoader` providers, threads, shutdown hooks) out of the shaded job jar, and put them in the image's `lib/`.
- Any test that submits and cancels a job repeatedly should record classes loaded, metaspace used and the container's restart count after each cycle. A single snapshot cannot tell a leak from steady state.
- Evidence that claims "no memory limit events" must also show `RestartCount` 0 (or the container's start time) for the whole measured window, because a restart resets the counters it relies on.
- M3's deliberate TaskManager crash will restart the container on purpose. Recreate the container or record the expected restart before running `check_compose`, so the check stays meaningful (plan KTD42).

## Related Issues

- `docs/solutions/workflow-issues/compose-checks-must-judge-the-running-stack-in-total.md`: the checker's other rules on what runs. This learning adds the restart rule.
- `docs/solutions/performance-issues/docker-default-swap-hides-memory-limit-breaches.md`: another way a memory failure stays invisible to the obvious signals.
- `KW/agentic-code-reviewer/docs/solutions/workflow-issues/evidence-must-prove-what-it-claims.md` (workspace path): evidence that reported a condition it never checked.
- Plan KTD41 and KTD42; `docs/evidence/m2.md`, "Correction".
