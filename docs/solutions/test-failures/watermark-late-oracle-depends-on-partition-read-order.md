---
title: A fixed list of "late" events is not an oracle when one Flink source reads several partitions
date: 2026-10-12
category: test-failures
module: scenario fixtures, producer barriers and the Flink activity windows
problem_type: test_failure
component: testing_framework
symptoms:
  - "The late scenario's expected late identities held only for some interleavings of the three Kafka partitions"
  - "Advance events on one partition could move the watermark past a window, or not, depending on which partition the source read first"
  - "Eight scenarios had emissions that are late under some read orders and on time under others"
root_cause: async_timing
resolution_type: test_fix
severity: medium
tags: [flink, watermark, allowed-lateness, kafka-partitions, test-oracle, determinism, barriers]
---

# A fixed list of "late" events is not an oracle when one Flink source reads several partitions

## Problem

The M1 scenarios listed which events the Flink job would send to the late route. The job reads three Kafka partitions with one source (parallelism 1). Its watermark is the bounded-out-of-orderness watermark over whatever it has read so far, so it depends on the order it happens to read the partitions in, and on idleness. A hand-written "these events are late" list was therefore right for some interleavings and wrong for others. The M1 review found that the stream tests would pass or fail depending on read order (`docs/evidence/m1.md`, "Review fixes").

## Symptoms

- In the late scenario, the events meant to push the watermark forward were on one partition only. Whether the late events arrived before or after the watermark passed their window depended on read order.
- Across all fixtures, eight scenarios had emissions whose lateness was not fixed by the emission order alone (plan KTD36).

## What Didn't Work

- **Declaring a single expected late set.** It encodes one interleaving. The source is free to pick another, and a crash restart (M3) resets the watermark entirely.
- **Advancing only one partition.** The watermark only moves past a window once the source has read events beyond that window's end plus the delay. With idle detection, a partition that never advances can also hold it back or release it at a time the test does not control.

## Solution

Treat lateness as a range the fixture must prove, and pin the lower end with a barrier the producer waits on.

1. **Classify every emission from the window math, not by hand.** `tests/python/test_fixtures.py:221-247` (`lateness_class`) replays the emission order with the scenario config. An event is late when `window.maxTimestamp() + allowed lateness <= watermark`, Flink's own rule (`window_max` at `tests/python/test_fixtures.py:216-218`). The watermark is bounded above by the latest event time emitted so far minus the delay and 1 ms, and below by any completed barrier. Each emission is then `late` (late under every read order), `on_time` (never late), or `possible`.
2. **Declare both sets and check them structurally.** Every scenario's `expected` lists `late` and `late_possible`, and `test_late_declarations_follow_the_window_math` requires both to equal the derived sets (`tests/python/test_fixtures.py:251-256`). Stream assertions then use `late` as the lower bound and `late` plus `late_possible` as the upper bound of the late route.
3. **Use barriers to make lateness certain.** Before an emission a barrier names, the producer flushes and waits until that window's provisional row exists in PostgreSQL (`producer/produce.py:59-63`). That row exists only once the watermark has passed the window's last timestamp, so everything emitted after the barrier is judged against at least that watermark.
4. **Prove each barrier can complete.** `test_barriers_are_sufficient` (`tests/python/test_fixtures.py:260-276`) requires an accepted event inside the barrier's window before it, and every partition advanced to at least the window end plus the watermark delay. Otherwise the barrier could wait forever. In the late scenario, the advance events moved to 00:02:10 on all three partitions, and the barrier waits for the [00:01, 00:02) row.

## Why This Works

A barrier converts "the watermark has probably passed W" into "the watermark has passed W", observed through the job's own output, so the lower bound no longer depends on timing. The upper bound comes from the emissions themselves: the watermark can never pass the latest event time emitted minus the delay. Between the two bounds, the fixture admits honestly that the outcome depends on read order, and the test checks the job stays inside that range instead of matching one guess. Because the classification is derived from the same rule Flink uses, a fixture edit that changes an event's lateness fails the structural test before any stream run.

## Prevention

- Any streaming oracle in this repo (M3 crash and replay, M6 late reconciliation) must state lateness as `late` and `late_possible`, derived by `lateness_class`, never as a single hand list.
- When a scenario needs an event to be certainly late, add a barrier and advance every partition past the window end plus the delay, not just one.
- After a crash or restart, watermarks start again from scratch. Recovery scenarios therefore assert the ledger and state, not the late route (plan U8).
- Keep partition count, source parallelism, delay, lateness and idleness in the scenario config, since the derived sets depend on all of them.

## Related Issues

- Plan KTD6 and KTD36, and U7 approach step 5.
- `docs/evidence/m1.md`, "Review fixes".
