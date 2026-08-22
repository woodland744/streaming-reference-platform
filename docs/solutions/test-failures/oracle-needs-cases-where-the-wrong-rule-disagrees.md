---
title: An oracle only tests a rule where the wrong rule would give a different answer, in every dimension and every mode
date: 2026-10-12
category: test-failures
module: scenario fixtures, booking-analytics/sql/metrics and the reference replay
problem_type: test_failure
component: testing_framework
symptoms:
  - "The cancellation rate's expectations held under both a ratio of sums and a mean of ratios until a scenario separated them"
  - "The first separating case covered regions only; a multi-day selection could still average daily rates"
  - "Every analytics scenario ran in fixture mode, where an unresolved key blocks publication, so the unknown member never reached a published metric or the dashboard"
root_cause: missing_validation
resolution_type: test_fix
severity: medium
tags: [test-oracle, fixtures, metrics, ratio-of-sums, unknown-member, warehouse-mode, mutation-testing]
---

# An oracle only tests a rule where the wrong rule would give a different answer, in every dimension and every mode

## Problem

The hand-written oracle compares exact metric values. A metric rule is only tested where the plausible wrong rule would produce a different value. M5 hit this three times:

1. **Ratio of sums across regions.** The cancellation rate over a selection is cancelled bookings divided by bookings (R21, KTD60). The existing scenarios had no selection where that differs from the mean of per-group rates. M5 added `cancellation-cohorts` through the authoring helper: north 1/1 and south 0/3 give 1/4, while the mean of the ratios is 1/2 (KTD60).
2. **Ratio of sums across days.** That scenario separated the rules across regions, not across days. A multi-day selection could still average daily rates and pass. The M5 review asked for a cross-day case. In `unknown-member-live`, north over two days is 1/4, while the mean of the daily rates (0 and 1/3) is 1/6 (`docs/evidence/m5.md`, "Should-fix items", item 4).
3. **The unknown member.** Every analytics scenario ran in `fixture` mode. There, any unresolved key blocks publication (R18), so no published run ever contained an unknown region. The metric SQL's handling of `unknown`, the region filter's "Unknown" option and its label were never exercised. The plan's `live` mode publishes with unknown members visible (KTD59), but no expectation covered it (`docs/evidence/m5.md`, "Must-fix items", item 3).

## Symptoms

- The mutation control "the rate as a mean of ratios" (`scripts/m5_controls.sh`) has something to fail on only because a separating scenario exists. Without one, the mutated SQL passes every expectation.
- In fixture mode the "Unknown" region path had no published data, so a metric that dropped `unknown`, or a label showing the raw value, would have passed.

## What Didn't Work

- **More scenarios of the same shape.** Balanced cohorts, where every group has the same rate, make every averaging rule agree. Adding more of them adds no power.
- **Testing one dimension of the aggregation.** The rule aggregates over regions and over days, and each is a separate place the wrong formula can hide.

## Solution

- **Separating cases in every dimension the rule aggregates over:**
  - `cancellation-cohorts` separates across regions (1/4 vs 1/2);
  - `unknown-member-live` separates across days (1/4 vs 1/6).
  Both were added through `scripts/authoring/author_fixtures.py` and replayed independently by `oracle/replay.py`.
- **The warehouse mode is part of every expectation.** Each analytics expectation names its mode. In `fixture` mode any unresolved key blocks publication. In `live` mode the run publishes with the unknown member and unresolved keys visible. The harness and the reference replay apply the same rule (KTD59). `unknown-member-live` covers regions = all, `["unknown"]` and `["north"]`. The AppTest selects "Unknown" and sees exactly the unknown bookings, labelled "Unknown".
- **Mutation controls that target the wrong rule** (run in a scratch clone, KTD60):
  - the rate as a mean of ratios;
  - a bookings metric that drops `unknown`;
  - `label()` returning the raw value;
  - `date_to` passed inclusive.
  Each must fail at the assertion under test.

## Why This Works

A test distinguishes two implementations only on inputs where they disagree. Writing down the likely wrong rule (mean of ratios, inclusive end date, dropped unknown) and then building a fixture where it gives a different number turns "the expectations pass" into evidence about the rule. Making the mode part of the expectation forces a decision about which behaviour each scenario tests, so a whole branch (live-mode publication) cannot go untested just because every fixture defaulted to the other mode.

## Prevention

- For each new metric or aggregation, name its plausible wrong variants, then add a scenario where each one disagrees with the right answer, in each dimension the metric aggregates over (groups, time, currency).
- Every expectation states the mode or configuration it runs under. When a mode gates a code path (publication, freshness gates in M6), at least one scenario runs in each mode.
- Pair each separating scenario with a mutation control that applies the wrong variant and must fail. This is the workspace rule that controls must reach the assertion under test (`CLAUDE.md`, "Assertions must be two-sided and controls must reach them").

## Related Issues

- Plan KTD59 and KTD60; `docs/evidence/m5.md`.
- `docs/solutions/test-failures/watermark-late-oracle-depends-on-partition-read-order.md`: another case where the oracle's shape, not its values, decided what was tested.
