# Release checklist

This maps every requirement (R1 to R42), each requirement-doc step (S1 to S8), each test-matrix
row (T1 to T15) and the release items (X1 to X5) to evidence. A status is `passed`, `failed`,
`unavailable` or `pending: <reason>` (KTD14), and every row that is not pending links its
evidence. `tests/infra/test_release_docs.py` fails when a row is missing, uses another status,
or links a file that does not exist.

Release: the commit named in [m7.md](m7.md), which reruns `make verify` from a clean clone.

## Requirements

| ID | Item | Status | Evidence |
|---|---|---|---|
| R1 | One broker, one Flink job, one PostgreSQL, runner, Streamlit, Prometheus, Grafana under the budget | passed | [m0.md](m0.md), [m7.md](m7.md) |
| R2 | Booking envelope fields and rules | passed | [m1.md](m1.md) |
| R3 | Ledger keeps payload, canonical hash and accepted time | passed | [m2.md](m2.md) |
| R4 | Fixture manifest declared before execution | passed | [m1.md](m1.md) |
| R5 | Ordering, replay and deletion rules | passed | [m2.md](m2.md) |
| R6 | Ledger and state in one transaction; re-apply is a no-op | passed | [m2.md](m2.md), [m3.md](m3.md) |
| R7 | Identity checks survive state expiry and restore | passed | [m3.md](m3.md) |
| R8 | Rejections stored with payload, collision and reason | passed | [m2.md](m2.md) |
| R9 | One-minute windows, provisional | passed | [m2.md](m2.md) |
| R10 | Durable late route, reconciled once published | passed | [m2.md](m2.md), [m6.md](m6.md) |
| R11 | Replay record complete only after ledger, state and mart checks | passed | [m3.md](m3.md), [m6.md](m6.md) |
| R12 | Crash between commit and checkpoint converges | passed | [m3.md](m3.md) |
| R13 | Outage: retries and backpressure visible, nothing lost | passed | [m3.md](m3.md) |
| R14 | Loader and stream give identical ledgers | passed | [m2.md](m2.md) |
| R15 | Model grains | passed | [m4.md](m4.md) |
| R16 | Half-open dimension intervals | passed | [m4.md](m4.md) |
| R17 | Joins at booked_at and effective_at | passed | [m4.md](m4.md) |
| R18 | Unresolved keys and unknown members, blocked fixture | passed | [m4.md](m4.md), [m6.md](m6.md) |
| R19 | Retroactive corrections rebuild intervals | passed | [m4.md](m4.md) |
| R20 | Earned and reversal rules, staging, over-reversal | passed | [m4.md](m4.md), [m6.md](m6.md) |
| R21 | Metrics defined once in SQL | passed | [m5.md](m5.md) |
| R22 | Integer minor units, no cross-currency sums | passed | [m5.md](m5.md) |
| R23 | Facts aggregated separately | passed | [m4.md](m4.md), [m5.md](m5.md) |
| R24 | Dashboard filters, cards, trends, detail | passed | [m5.md](m5.md) |
| R25 | Pointer read once per request; empty states | passed | [m5.md](m5.md) |
| R26 | 60-second schedule, one-shot, one writer, skips | passed | [m6.md](m6.md) |
| R27 | Immutable manifest under a snapshot; retries reuse it | passed | [m6.md](m6.md) |
| R28 | Stage order and records | passed | [m6.md](m6.md) |
| R29 | Publish by pointer switch after checks | passed | [m6.md](m6.md) |
| R30 | Transient retries, immediate failures, abandoned runs | passed | [m6.md](m6.md) |
| R31 | Incremental recompute of affected keys and groups | passed | [m6.md](m6.md) |
| R32 | Interval backfill | passed | [m6.md](m6.md) |
| R33 | Incremental, retry, backfill and rebuild equivalence | passed | [m6.md](m6.md) |
| R34 | Freshness gates; closed input never presented as live | passed | [m6.md](m6.md), [m7-reference-run.md](m7-reference-run.md) |
| R35 | SLO evaluator definitions shared with the dashboard | passed | [m7.md](m7.md), [m7-reference-run.md](m7-reference-run.md) |
| R36 | Grafana lag, checkpoints, retries, backlog, SLO status | passed | [m7.md](m7.md) |
| R37 | 30-minute reference run published as observed | passed | [m7-reference-run.md](m7-reference-run.md) |
| R38 | Query benchmark before and after one change | passed | [m7-query-benchmark.md](m7-query-benchmark.md) |
| R39 | Clean checkout documents and runs the commands | passed | [../../README.md](../../README.md), [m7.md](m7.md) |
| R40 | No cloud account; BigQuery and Pub/Sub recorded as pending | passed | [../../README.md](../../README.md) |
| R41 | Each milestone's gate results saved | passed | [README.md](README.md), [m7.md](m7.md) |
| R42 | Closed reason-code set | passed | [m1.md](m1.md), [m2.md](m2.md) |

## Requirement-doc steps

| ID | Item | Status | Evidence |
|---|---|---|---|
| S1 | Envelope, source rules and fixture oracle | passed | [m1.md](m1.md) |
| S2 | Kafka/Flink/PostgreSQL ingestion | passed | [m2.md](m2.md) |
| S3 | Checkpoint, crash, replay, late reconciliation | passed | [m3.md](m3.md) |
| S4 | Dimension history and analytical facts | passed | [m4.md](m4.md) |
| S5 | Metrics and Streamlit | passed | [m5.md](m5.md) |
| S6 | Snapshots, scheduler, retries, backfill, publication | passed | [m6.md](m6.md) |
| S7 | SLO run and query experiments | passed | [m7.md](m7.md), [m7-reference-run.md](m7-reference-run.md), [m7-query-benchmark.md](m7-query-benchmark.md) |
| S8 | Released contracts toolkit integrated | pending: deferred until DC project 2 ships (DC/BLOCKERS.md 3) | |

## Test matrix

| ID | Scenario | Status | Evidence |
|---|---|---|---|
| T1 | Duplicate/full replay | passed | [m2.md](m2.md), [m3.md](m3.md) |
| T2 | Reordered revisions | passed | [m2.md](m2.md) |
| T3 | Identity/revision conflict | passed | [m2.md](m2.md) |
| T4 | Cancellation/tombstone then old event | passed | [m2.md](m2.md) |
| T5 | Commit before checkpoint/crash | passed | [m3.md](m3.md) |
| T6 | Event after window closure | passed | [m2.md](m2.md), [m6.md](m6.md) |
| T7 | SCD boundary/retroactive correction | passed | [m4.md](m4.md) |
| T8 | Missing dimension/fee parent | passed | [m4.md](m4.md), [m6.md](m6.md) |
| T9 | Fee reversal/over-reversal | passed | [m4.md](m4.md), [m6.md](m6.md) |
| T10 | Multiple fees/mixed currencies | passed | [m4.md](m4.md), [m5.md](m5.md) |
| T11 | Changed date/region | passed | [m4.md](m4.md), [m6.md](m6.md) |
| T12 | Failed mart/overlapping run | passed | [m6.md](m6.md) |
| T13 | Repeated backfill/full rebuild | passed | [m6.md](m6.md) |
| T14 | Dashboard filter/empty denominator | passed | [m5.md](m5.md) |
| T15 | Stale source/blocked publication | passed | [m6.md](m6.md), [m7-reference-run.md](m7-reference-run.md) |

## Release items

| ID | Item | Status | Evidence |
|---|---|---|---|
| X1 | `make demo` and `make verify` from a clean clone | passed | [m7.md](m7.md) |
| X2 | Hosted CI | pending: no git remote; commits stay local (DC/BLOCKERS.md 2); `make ci` runs the same gates | |
| X3 | BigQuery warehouse adapter | pending: needs a GCP project and cost limit (DC/BLOCKERS.md 1) | |
| X4 | Pub/Sub ingestion | pending: needs a GCP project (DC/BLOCKERS.md 1) | |
| X5 | Grafana screenshot supplement | pending: the Grafana image renderer would be another service beyond the budget; panel queries are checked through the API instead | |
