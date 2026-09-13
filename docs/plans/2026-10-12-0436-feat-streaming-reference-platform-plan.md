---
title: Streaming Reference Platform First Release - Plan
type: feat
date: 2026-10-12
topic: streaming-reference-platform
artifact_contract: ce-unified-plan/v1
product_contract_source: ce-brainstorm
execution: code
deepened: 2026-10-12
---

# Streaming Reference Platform First Release - Plan

## Goal Capsule

- **Objective:** A reviewer can start one local stack from a clean checkout, feed it a seeded booking stream with duplicates, reordering, conflicts, tombstones, late events and crashes, and see the same accepted history drive replay-safe booking state, historical analytics, a business dashboard and scheduled warehouse runs, with every claim backed by reproducible evidence.
- **Product authority:** `Docs/Requirements/DC/Projects/streaming-reference-platform.md` and section 1 of `Docs/Requirements/DC/Github.md` (both read-only). The user was unreachable during this brainstorm; every open product decision below was decided by team lead (autonomous) and is logged in `DC/BLOCKERS.md` for the user's later review.
- **Active scope:** the first release named in `Docs/Requirements/DC/Projects/README.md` (recoverable ingestion, historical booking analytics, a business dashboard and scheduled warehouse operations), which is requirement-doc milestones 1-7. Milestone 8 (consume a released contracts toolkit) is not active scope.
- **Means:** a database-enforced ingestion routine shared by the Flink sink and the fixture loader (KTD3), run-scoped warehouse generations published by compare-and-swap (KTD9, KTD10), all on a capped Compose stack (KTD2).
- **Open blockers:** none block planning. Optional BigQuery execution and a hosted CI run are pending because no cloud account or remote exists (R40, R41).
- **Execution profile:** milestones M0-M7 run in order; each milestone ends with its exit evidence saved to `docs/evidence/m<N>.md` before the next starts. Units inside a milestone follow their `Dependencies`.
- **Stop conditions:** stop a milestone and report evidence after two serious failed attempts at the same exit check; stop and log a blocker if any step would need cloud credentials, a privileged container, the Docker socket, or a cap above the track budget.
- **Who finishes:** the DC implementer runs `ce-work` per milestone, the DC reviewer runs `ce-code-review`, the team lead runs `ce-compound` and checkpoints with the user. Commits stay local on a feature branch.

---

## Product Contract

### Summary

Build one local booking data path on Kafka, a Java Flink job and PostgreSQL that converges under duplicate delivery, replay, late arrival and process failure. The same accepted ledger feeds dbt-built historical dimensions, booking and fee facts and marts, published atomically by a scheduled Python runner and read by a Streamlit business dashboard, with Prometheus and Grafana for operations. Everything runs in Docker Compose on one host inside about 3 CPUs and 5 GB.

### Problem Frame

Booking events arrive out of order, repeat after retries, or arrive after a window closes, and a process can restart after writing but before recording progress. Each of those can corrupt current booking state, historical dimension joins and business totals without any visible error. Later DC repositories (the contracts toolkit and the migration workflow) need a trusted event model, recovery rules, fixtures and reconciled metrics to build on, and nothing in the track provides them yet.

The requirement doc deliberately leaves six values open (watermark delay, allowed lateness, replay horizon, tombstone restoration, open SCD intervals, generation retention) and insists tests encode chosen values. It also forbids claiming exactly-once from checkpointing, presenting simulations as observations, or reporting an unexecuted check as passed.

### Actors

- A1. Reviewer or operator: runs the documented `make` commands, inspects evidence, dashboards and run logs.
- A2. Synthetic producer: emits seeded booking events and manifests, including deliberate faults.
- A3. Streaming job: validates events, maintains provisional windows and writes the ledger and current state.
- A4. Warehouse runner: snapshots inputs, builds models, validates and publishes run generations on a schedule or on demand.
- A5. Business dashboard viewer: filters published metrics by date, region and one currency.

### Key Decisions

All entries below were decided by team lead (autonomous); none is session-settled by the user.

- **Keep Apache Kafka as the broker, one KRaft node with a capped heap, over Redpanda.** The doc names Kafka; a single capped KRaft node fits the budget at roughly Redpanda's floor, so a stack substitution buys little and would need user sign-off. Revisit if measured broker memory breaks the budget. Governs R1.
- **PostgreSQL is both sink and warehouse; no DuckDB or BigQuery substitute.** The doc makes PostgreSQL the local warehouse, so no substitution is needed; BigQuery stays an optional, pending extension. Governs R1, R40.
- **The Python runner is the only scheduler; no orchestration platform.** The doc lists an orchestration platform as a non-goal. Governs R26.
- **Final-state guarantee comes from the database, not from Flink.** Flink delivers at-least-once into an idempotent transactional sink; a two-phase-commit/XA sink was rejected as extra machinery that the database identity rules already make unnecessary. Governs R6, R7, R12.
- **The ledger path is not windowed.** Every valid event reaches the ledger and current-state rules regardless of lateness; lateness only decides whether an event counts in a provisional one-minute window or goes to the durable late route. Governs R9, R10.
- **Watermark delay 10 s, allowed lateness 30 s, idle-source timeout 30 s,** held in a versioned scenario configuration. Small enough for visible late routing in short scenarios, large enough that normal reordering in the generator stays in-window. Governs R9.
- **Replay horizon: Kafka retention 7 days; ledger, tombstones, rejections and run manifests are never deleted in this release.** Replay claims are tested only inside that horizon. Governs R11.
- **A deleted booking cannot be restored.** A greater revision after a tombstone is rejected until a separate restoration rule exists, as the doc's first fixture requires. Governs R5.
- **Open SCD interval end is the sentinel `9999-12-31T00:00:00Z`, never NULL,** with an explicit current flag. Keeps half-open range predicates total and maps cleanly to BigQuery later; Postgres `infinity` was rejected as non-portable. Governs R16.
- **Generation retention: keep the published generation plus the two previous validated ones; keep failed-run outputs at least 7 days.** Pruning refuses any generation still referenced. Governs R29.
- **One JSON envelope contract with RFC 8785 canonicalisation and SHA-256 payload hashes,** checked by shared known-answer vectors in both Java and Python so the two languages cannot disagree on identity. Governs R3, R4.
- **The analytics fixture loader writes through the same database ingestion rules as the streaming sink.** Analytics, warehouse and later migration work can then run on fixtures without the streaming services, and a test proves both paths give the same ledger. Governs R14.
- **Supported currencies are EUR (exponent 2), USD (2) and JPY (0).** JPY exercises the zero-exponent display path. Governs R22.
- **CI means a local `make ci` run inside Docker with saved evidence.** A hosted workflow file may exist but stays pending, since commits are local and there is no remote. Governs R41.
- **Only deletion is terminal; a greater confirmed revision may un-cancel a booking.** The doc's "cancellation retains a cancelled state" is read as "older events cannot revert it", which revision ordering already guarantees. Governs R5, R42.
- **The same booking revision under a second event ID is rejected as `revision_duplicate`, even with identical content.** Accepting it would double-count `fct_booking_event`. Governs R5, R42.
- **A backfill recomputes its interval over the currently published manifest, not a fresh one.** A fresh manifest would mix cutoffs inside one generation; new rows wait for the next incremental run. Governs R32.
- **A tick whose manifest equals the published one records `no_change` and creates no generation.** Avoids a new generation every minute; R33's unchanged retry is tested by re-running the same run explicitly. Governs R26, R33.
- **A live run that fails the source-freshness gate is `blocked_stale` and leaves the pointer unchanged,** even when it holds newer rows than the published run. Governs R34.

### Requirements

**Event contract and fixture oracle**

- R1. The local stack is one Kafka broker, one Flink job (JobManager and TaskManager), one PostgreSQL database, the Python runner, Streamlit, Prometheus and Grafana, started by Docker Compose with versions pinned.
- R2. The booking envelope carries the doc's required fields and rules (`Docs/Requirements/DC/Projects/streaming-reference-platform.md`, "Input schemas and identity"); `schema_version` selects the payload contract before validation.
- R3. Each accepted ledger row keeps the original payload, its canonical hash and the accepted timestamp.
- R4. The fixture manifest declares, before execution, every accepted, rejected and intentionally late identity, the expected final booking rows, dimension corrections and fee totals; expected values are hand-specified, never generated by the pipeline under test.

**Replay-safe ingestion**

- R5. Booking state follows the doc's ordering, replay and deletion rules 1-8, with restoration after deletion rejected (reason `restore_after_delete`).
- R6. Ledger insertion and any current-state change commit in one database transaction, and re-applying a committed event changes no business state.
- R7. Database identity and revision checks stay effective after Flink state expiry or checkpoint restore.
- R8. Every rejected event is stored with its original payload, the identity it collided with when applicable, and a reason code.
- R9. One-minute event-time activity windows use the declared watermark and lateness values; their outputs are labelled provisional.
- R10. An event beyond allowed lateness is written to a durable late route, still reaches the ledger under R5, and is marked reconciled once a published run's manifest includes it.
- R11. A replay records its source range, contract version, input manifest and expected reconciliation boundary, and is marked complete only after ledger, state and mart checks pass.
- R12. Restarting after a crash between database commit and checkpoint converges to the expected tables, and the evidence shows that the replayed events were actually re-applied as no-ops.
- R13. While the database is unavailable, retries and backpressure are visible and no event is lost after recovery.
- R14. The fixture loader applies the same ingestion rules as the sink, so loader and stream produce identical ledgers for the same input.
- R42. Every ingestion outcome uses a closed reason-code set published in the contract: `invalid_contract`, `unknown_schema_version`, `status_type_mismatch`, `event_id_conflict`, `revision_conflict`, `revision_duplicate`, `restore_after_delete`; re-delivering an already rejected event adds no second rejection.

**Historical analytics**

- R15. Models follow the doc's grains (`fct_booking_event`, `fct_booking`, `dim_customer_history`, `dim_property_history`, `fct_booking_fee`, `mart_booking_daily`, `mart_fee_daily`), and every versioned output carries `run_id`.
- R16. Dimension history uses non-overlapping half-open `[valid_from, valid_to)` intervals with exactly one match per key at any as-of time; `valid_from` is domain time and `recorded_at` and processing time are kept separately.
- R17. Bookings join dimensions at `booked_at`; fees join their immutable property key at `effective_at`.
- R18. A missing dimension version or fee parent produces a recorded unresolved key and a visible unknown member, never a dropped fact, and blocks publication of a completed fixture.
- R19. A retroactive dimension correction rebuilds the affected intervals and reassigns affected facts, without becoming a new business interval because of its arrival time.
- R20. Fee entries follow the doc's earned/reversal rules: an unmatched reversal is staged until its parent arrives, and a cumulative over-reversal is rejected in source commit order, so incremental and full builds reject the same entry; fee rejections use `over_reversal`, `reversal_mismatch` or `fee_entry_conflict`.

**Metrics and dashboard**

- R21. Bookings, cancellation rate, active booking value and net fee revenue are defined once in SQL as the doc's metric table states, and the dashboard and tests call the same SQL.
- R22. Money stays in integer minor units through aggregation; display uses the fixture currency exponent, and no two currencies are ever summed.
- R23. Booking and fee facts are aggregated separately before any combination, so multiple fees never multiply booking counts or amounts.
- R24. The dashboard offers a UTC date range, a property-region filter and a single required currency; it shows the four metric cards, daily trends, a detail table, labelled booking-date and fee-effective-date series, unknown values, the published run ID, source cutoff and stale or error status.
- R25. A dashboard request captures the published pointer once and uses that run ID for every panel; an empty denominator, and a stack with no published generation yet, each show an explicit empty state.

**Scheduled warehouse operations**

- R26. One Python runner offers a 60-second schedule and a one-shot mode; a database-backed lock admits one writer, and an overlapping tick is recorded as skipped.
- R27. Each run captures committed inputs into an immutable manifest (sorted IDs, revisions and hash) under a consistent snapshot, and retries reuse that manifest.
- R28. Stages run in the doc's dependency order and record start, end, attempt, input hash, error category and publication status.
- R29. A run publishes by switching the pointer in one transaction only after grain, interval, relationship and reconciliation checks pass; a failed run leaves the prior generation published, and rollback to a retained generation is recorded.
- R30. Transient database failures retry up to three times with bounded backoff; contract, identity and semantic failures fail at once; a restarted runner resumes the recorded manifest or marks the abandoned run failed.
- R31. Incremental runs recompute changed bookings, fee entries and dimension revisions, including both old and new date and region groups, by comparing manifests rather than an event-time cursor.
- R32. An interval backfill takes a half-open UTC `[FROM, TO)`, includes the dependencies its results need, and preserves unaffected outputs of the prior complete generation.
- R33. Incremental, unchanged retry, interval backfill and full rebuild produce identical logical outputs over the same manifest, ignoring execution metadata.
- R34. Live runs apply source-freshness gates; fixture and backfill runs validate completeness against their declared manifest or closed interval and are never presented as meeting a live freshness objective.

**Quality, observability and measurement**

- R35. The SLO evaluator computes source freshness, analytical freshness, completeness, uniqueness and referential integrity with the doc's definitions and demo objectives, and the dashboard and evaluator share those definitions.
- R36. Grafana shows consumer lag, checkpoints, retries, reconciliation backlog and SLO status; it does not replace the business dashboard.
- R37. A 30-minute active-input reference run publishes its sampling timestamps, numerator, denominator, missed samples and result, failures included; a shorter smoke run is never presented as that window.
- R38. A filtered booking query and a fee trend query are benchmarked before and after one index or pre-aggregation change on the same fixture hash, with plans, buffers, sizes, checksums and timing distributions retained and no invented cloud savings.

**Release and environment**

- R39. A clean checkout documents prerequisites, commands (`make demo`, `make verify`, `make scenario`, `make analytics-demo`, `make warehouse-run`, `make warehouse-backfill`, `make benchmark-query`, `make down`), service addresses, resource needs, retained data, recovery steps and teardown.
- R40. No cloud account is needed; BigQuery and Pub/Sub execution are recorded as pending, never as passed.
- R41. Each milestone saves its gate results under `docs/evidence/`; any check that did not run is recorded as pending with its reason.

### Key Flows

- F1. Streaming ingestion
  - **Trigger:** The producer emits a seeded scenario to Kafka.
  - **Actors:** A2, A3
  - **Steps:** Flink validates the envelope, routes invalid events to rejection, applies each valid event through the transactional sink, emits provisional windows, and routes beyond-lateness events to the late route.
  - **Outcome:** The ledger, current state, rejections and late records equal the fixture manifest.
  - **Covered by:** R2-R10
- F2. Crash and replay recovery
  - **Trigger:** The TaskManager is killed after a sink commit and before the next checkpoint, or the database goes away.
  - **Actors:** A1, A3
  - **Steps:** Flink restarts from the last completed checkpoint, re-reads the retained range, and the sink treats re-applied events as no-ops.
  - **Outcome:** Final tables equal the expected state, and evidence counts the no-op re-applications.
  - **Covered by:** R11-R13
- F3. Scheduled warehouse run
  - **Trigger:** A 60-second tick, or `make warehouse-run` / `make warehouse-backfill`.
  - **Actors:** A4
  - **Steps:** Take the lock, snapshot inputs to a manifest, validate sources, build staging, history, facts and marts under a new run ID, run checks, then switch the pointer in one transaction.
  - **Outcome:** A new validated generation is published, or the prior one stays with a visible stale or error state.
  - **Covered by:** R26-R34
- F4. Dashboard request
  - **Trigger:** A viewer loads or filters the dashboard.
  - **Actors:** A5
  - **Steps:** Read the pointer once, query shared metric SQL for that run ID, render cards, trends and detail with status labels.
  - **Outcome:** Displayed values equal direct SQL and the independent expectations for the same run.
  - **Covered by:** R21-R25

### Acceptance Examples

- AE1. **Covers R5.** Given booking B at version 3 is current, when version 2 arrives later, then the ledger keeps version 2 as an accepted event and current state stays at version 3.
- AE2. **Covers R5, R8.** Given event E was accepted, when E arrives again with a different payload hash, then the original row is unchanged and a rejection with reason `event_id_conflict` stores the new payload.
- AE3. **Covers R5.** Given B is tombstoned at version 4, when version 5 arrives, then it is rejected with `restore_after_delete` and B stays deleted; when version 2 arrives, the ledger accepts it and current state stays deleted.
- AE4. **Covers R9, R10.** Given a window closed with the watermark past its end plus 30 s, when an event for that window arrives, then it is in the late route and the ledger, and the next published booking mart includes it while the provisional window does not.
- AE5. **Covers R12.** Given the TaskManager halts after committing events 41-50 and before a checkpoint, when the job restarts, then the tables equal the expectation and the no-op re-application count is at least 10.
- AE6. **Covers R18, R29.** Given a fee whose booking is missing in a completed fixture, when a run reaches validation, then publication is blocked, the unresolved key is recorded, and the dashboard still shows the prior run as stale.
- AE7. **Covers R19, R31.** Given a property moves region retroactively from 2026-01-01, when the next incremental run publishes, then both the old and new region groups for affected dates equal a full rebuild.
- AE8. **Covers R26.** Given a run holds the lock, when the next tick fires, then that tick is recorded as skipped and no second writer starts.
- AE9. **Covers R25.** Given a cohort with no bookings, when the viewer filters to it, then cancellation rate shows an explicit empty state rather than zero.
- AE10. **Covers R22.** Given EUR and JPY fees on the same day, when the viewer selects JPY, then only JPY amounts appear, displayed with no decimal places.
- AE11. **Covers R5.** Given B is cancelled at version 2, when confirmed version 3 arrives, then B is confirmed again; when the older version 1 arrives afterwards, the ledger accepts it and B stays confirmed.
- AE12. **Covers R32.** Given run N is published and new events arrived since, when `make warehouse-backfill FROM=2026-01-01 TO=2026-01-03` publishes, then the new generation has run N's manifest hash and its interval rows equal a full rebuild of that manifest.

### Success Criteria

- The release checklist in the requirement doc ("Release checklist") is satisfied item by item from saved evidence, with cloud items marked pending.
- Every row of the doc's test matrix maps to a passing scenario with a reproducible command, or to a recorded reason it is manual.
- The whole stack, including dashboards, runs within about 3 CPUs and 5 GB of container limits, verified from the running containers.
- An environment condition claimed in evidence (time zone, locale, fresh clone, caps) is asserted inside the run that claims it.

### Scope Boundaries

- Requirement-doc milestone 8 (consuming a released `data-contracts-toolkit`) waits for DC project 2; this release keeps its own contract validation.
- Optional BigQuery adapter, Pub/Sub ingestion, Terraform and any GCP deployment.
- Learned volume-anomaly baselines and seasonality; volume anomalies stay informational.
- Extracting `booking-analytics`, `data-quality-slo` or a dbt template into separate repositories.
- Ledger or tombstone retention cleanup, and booking restoration after deletion.
- Cross-currency conversion, automatic settlement, multiple warehouses, an orchestration platform and a platform UI (doc non-goals).
- Considered and not built: automatic JobManager restore from the newest retained checkpoint. A fresh start from committed offsets converges through idempotent ingestion and loses only provisional windows; a requirement to preserve window state across JobManager restarts would reopen it.
- Considered and not built: resuming an abandoned warehouse run after a runner restart. R30 allows marking it failed, and the next tick publishes from a fresh manifest; evidence of long runs being lost repeatedly would reopen it.
- Considered and not built: re-checking envelope rules inside the ingestion function. Ledger CHECK and foreign-key constraints are the database backstop; a third caller that skips validation would reopen it.

### Dependencies / Assumptions

- The host provides Docker with Compose; other tracks share the host, so this track stays within its cap and runs one heavy test suite at a time.
- Image tags available at implementation time may differ from today's; M0 pins what it actually tests.
- No GitHub remote exists, so "CI" evidence is local container runs.


### Sources / Research

- `Docs/Requirements/DC/Projects/streaming-reference-platform.md` (authority for rules, grains, metrics, protocol, test matrix and measurement protocol).
- `Docs/Requirements/DC/Github.md` section 1 (bounded release, failure scenarios, acceptance evidence).
- `KW/agentic-code-reviewer/docs/solutions/workflow-issues/evidence-must-prove-what-it-claims.md`, `KW/agentic-code-reviewer/docs/solutions/logic-errors/tool-line-numbers-drift-from-diff-lines.md`, `KW/agentic-code-reviewer/docs/solutions/build-errors/ntfs-mount-hides-missing-exec-bit.md`, `JH/workflow-management-app/docs/solutions/database-issues/retries-hide-lock-order-deadlocks-in-concurrency-tests.md`, `JH/workflow-management-app/docs/solutions/workflow-issues/one-playwright-runner-at-a-time-on-the-shared-e2e-database.md` (workspace paths relative to `Projects/`).
- `Docs/Requirements/DC/Projects/README.md` (project order, module ownership; the toolkit is not a prerequisite for the streaming path).

**Product Contract preservation:** changed: R20 and R25 clarified, R42 and AE11-AE12 added, five Key Decisions added (un-cancel, `revision_duplicate`, backfill manifest, `no_change`, `blocked_stale`). Why: planning flow analysis found these behaviors unspecified; decided by team lead (autonomous) and logged in `DC/BLOCKERS.md`.

---

## Planning Contract

### Key Technical Decisions

All KTDs were decided by team lead (autonomous).

- KTD1. **Pinned toolchain, digest-locked.** Flink `2.2.1-java17` with `flink-connector-kafka 5.0.0-2.2` (the newest officially paired release; no connector exists for Flink 2.3), Apache Kafka `4.3.1`, PostgreSQL `18.6`, Python 3.12, dbt-core `1.12.5` with dbt-postgres `1.11.0`, Streamlit `1.65.0`, Prometheus `v3.15.0`, Grafana `13.2.3`, confluent-kafka `2.16.0`, psycopg `3.3.6`, `rfc8785 0.1.4`, prometheus_client `0.26.0`, PostgreSQL JDBC `42.7.14`, Maven 3.9 on Temurin 17. U1 resolves every image tag to an `@sha256` digest and records it with the date in `docs/decisions/0001-toolchain-pins.md`; Python and Java dependencies are locked (`requirements.lock`, Maven versions without ranges). Versions found unavailable at M0 are bumped to the nearest tested patch and recorded, never swapped for another product.
- KTD2. **Compose topology under one budget.** Compose project `dc-streaming-reference-platform`; every service, volume and network carries `jobs.team: dc` and `jobs.repo: streaming-reference-platform`; each service runs as the user in the table below: the host UID for repo-built and stateless images, and the official image's own non-root user where initdb or data-directory ownership requires it; no `privileged`, `network_mode: host`, Docker socket or extra capabilities; only the repo directory is bind-mounted. Services are grouped by profile so the default stack and the test stack each stay inside about 3 CPUs and 5 GB. Budget (container limits; Flink process sizes set inside the limit):

  | Service | Profile | CPUs | Memory limit | User | Notes |
  |---|---|---|---|---|---|
  | `kafka` | core | 0.40 | 768m | image `appuser` (1000) | KRaft combined node, heap 384m, 3 partitions on `booking-events` (KTD20) |
  | `flink-jobmanager` | core | 0.30 | 896m | image `flink` | `jobmanager.memory.process.size` 768m, metaspace lowered |
  | `flink-taskmanager` | core | 0.60 | 1216m | image `flink` | process size 1088m, 1 slot, managed fraction 0.1 (HashMap backend), `restart: on-failure` |
  | `postgres` | core | 0.50 | 384m | image `postgres` | data volume mounted at `/var/lib/postgresql` (PG 18 layout); `shared_buffers` 96MB, `max_connections` 40 (KTD24) |
  | `warehouse-runner` | analytics | 0.40 | 512m | host UID | scheduled mode; also runs the SLO sampler as a second process |
  | `dashboard` | analytics | 0.20 | 384m | host UID | Streamlit |
  | `prometheus` | ops | 0.15 | 256m | image `nobody` | 7-day local retention |
  | `grafana` | ops | 0.15 | 384m | host UID | file-provisioned, no data volume (KTD20) |
  | `producer` | tools (run --rm) | 0.20 | 256m | host UID | seeded scenarios |
  | `probe` | tools (run --rm) | 0.20 | 256m | host UID | python-runtime image; runs M7 API and SLO checks while `dev` is down |
  | `dev` | tools (run --rm) | 1.00 | 1280m | host UID | tests, dbt, Maven (Maven heap capped at 512m) |
  | `flink-client` | tools (run --rm) | 0.50 | 640m | image `flink` | `flink run`/`flink cancel` against the JobManager REST port; JVM heap 256m (KTD39) |

  The `flink-job` image stage pre-creates the checkpoint mount directory owned by `flink`. Allowed combinations, which `check_compose` enforces: **demo** (core, analytics, ops, producer: 2.90 CPUs, about 4.94 GiB); **test** (core, producer, dev: 3.00 CPUs, 4800 MiB); **m7** (core, warehouse-runner, ops, producer, probe, with the dashboard stopped: 2.90 CPUs, about 4.81 GiB). `make verify` stops the analytics and ops profiles before it starts `dev`.
- KTD3. **One ingestion routine in PostgreSQL.** A single PL/pgSQL function applies identity, revision, tombstone and outcome logging inside the caller's transaction; the Flink sink and the Python loader both call it, so R7 and R14 hold by construction rather than by two implementations agreeing. Envelope schema validation and hashing run in Java and Python before the call; the database backstop is declarative CHECK and foreign-key constraints on the ledger (positive version, status set, currency in the currency table), not a third copy of the rules in function code.
- KTD4. **Two canonical hashes and one timestamp form.** `envelope_hash` is SHA-256 over the RFC 8785 canonical full envelope (event identity, R3); `business_hash` is the same over the envelope without `event_id` and `emitted_at` (revision conflicts). The contract admits only RFC 3339 UTC timestamps with `Z` and exactly six fractional digits, and caps `amount_minor` at 2^53-1, so JCS number formatting cannot diverge. Known-answer vectors in `contracts/vectors/canonical-hash.json` are checked by both the Java and Python test suites. The Java side vendors a small JCS serializer tested against the RFC 8785 vectors, because the published Java library has been unmaintained since 2018.
- KTD5. **Ledger keys decide conflicts; first committed wins.** The ledger has unique keys on `event_id` and on `(booking_id, booking_version)`; current state advances only on a greater version of a non-deleted booking. Rejections are idempotent on `(event_id, envelope_hash, reason)`; an unparseable event's identity is the SHA-256 of its raw bytes on both paths, and Kafka coordinates are stored only as non-identity metadata excluded from loader-vs-stream digests. Every application attempt is appended to an `ingest_attempt` log in the same transaction; that table, not a Prometheus counter, is the evidence authority for R12's no-op count.
- KTD6. **Flink job shape.** Kafka source (fixed parallelism 1, committed-offsets start with earliest fallback) feeds a validation step; valid events go to the ledger sink and, in parallel, to one-minute event-time windows; invalid events go to the ledger sink as rejections. The ledger sink is a Sink V2 writer that applies one database transaction per event, flushes before every checkpoint, retries transient database errors in-operator with bounded backoff (making backpressure visible), and fails the task after exhausting retries; the job restart strategy is fixed-delay with unlimited attempts. The ledger sink starts a new operator chain, so a blocked sink shows as backpressure on the source task (`backPressuredTimeMsPerSecond`) rather than hiding inside one chained task. Windows use bounded out-of-orderness 10 s, allowed lateness 30 s and idleness 30 s from `scenarios/config/*.yaml`; window results upsert by `(window_start, key)` and are labelled provisional; beyond-lateness events go to an insert-once late-route table.
- KTD7. **Checkpoints and restart without HA.** Checkpoints every 10 s (60 s in the crash scenario), retained on cancellation, three retained, filesystem storage on the `flink-checkpoints` volume. A TaskManager crash recovers from the JobManager's in-memory checkpoint store, and `restart: on-failure` brings the TaskManager container back. A JobManager restart has no HA and starts the job fresh from the consumer group's committed offsets (earliest as fallback); idempotent ingestion makes the re-read safe and only provisional window state is lost. Crash injection is a sink option (`fault.halt-after-commits`) that halts the TaskManager JVM immediately after a given commit count, only on the first job attempt (attempt number 0), and records the halt in the attempt log; it is off unless a scenario sets it. Replay runs the same job jar in a bounded replay mode under a distinct fixed job ID and its own consumer group, reading start and stop offsets from the replay record; the host scenario driver stops the live job, runs the replay to completion, then restarts the live job.
- KTD8. **Schemas and roles separate the layers.** Schemas: `ingest` (ledger, current state, rejections, late route, windows, attempts), `source` (append-only dimension revisions and fee entries), `ops` (runs, manifests, stages, pointer, publications, samples, replays), `wh` (dbt staging and run-scoped outputs) and `published` (views exposing only validated generations). Roles: `ingest_writer` (execute the ingestion function, insert late/window rows), `loader` (same plus `source` inserts), `warehouse_runner` (read `ingest`/`source`, own `wh` and `ops`), `dashboard_reader` (select on `published` only). Append-only tables reject UPDATE and DELETE with a trigger. Migrations are plain ordered SQL files applied by a small Python migrator with a checksum table.
- KTD9. **Run-scoped generations built by dbt.** Each run seals a manifest (sorted input keys and revisions with a SHA-256 hash, stored per run with its `base_run_id`) inside one REPEATABLE READ transaction. Because every source table is append-only, the manifest alone reproduces the inputs on any retry. dbt models are incremental tables using the `delete+insert` strategy with `unique_key='run_id'`, so every attempt of a run replaces that run's rows instead of appending a second copy; the runner passes `run_id`, `base_run_id` and `mode` as vars. Full mode computes every row from the manifest. Incremental mode computes an affected set and copies all other rows from the base generation. The affected set is: changed booking keys; new or changed fee entries; fee entries whose `booking_id` is a changed booking key; every reversal of an earned entry that gained a new reversal or whose parent changed; changed dimension keys; and both the old and new date/region groups of everything above. Interval backfill uses the published manifest, recomputes the interval plus its dependency closure and copies the rest. `fct_booking` is derived from the ledger's highest revision per booking within the manifest, never from mutable current state; a fixture-mode assertion compares the two. Reversal acceptance is evaluated in source commit order across the whole manifest, where commit order is a loader-assigned sequence on `source` fee rows.
- KTD10. **Runner state machine with compare-and-swap publication.** The runner holds a session-level advisory lock on a dedicated connection, so a crash releases it. Ticks are fixed-rate and minute-aligned; each missed tick while the lock is held records one `skipped` row and nothing catches up. Run states: `skipped` (reason `lock_held` or `held`), `no_change`, `running`, `blocked_stale`, `blocked_unresolved`, `failed` (with category `transient_exhausted`, `contract`, `semantic` or `abandoned`), `superseded`, `published`, `rolled_back`. Publication updates the pointer only where it still equals the run's `base_run_id`, in the same transaction as the publication record; zero rows updated means `superseded`. On start, the runner marks every non-terminal run `failed/abandoned`, keeping its manifest and partial outputs for diagnosis; the next tick seals a fresh manifest. In-process retries of a failed stage reuse the same run ID and manifest. In live mode the source-freshness gate is evaluated at capture, before the manifest comparison, so a stalled source records `blocked_stale` even when its manifest equals the published one; `no_change` requires an unchanged manifest and a fresh source. SQLSTATE classes 08, 40001, 40P01 and 57P0x are transient; everything else fails immediately. A run wall-clock limit of 10 minutes aborts a hung run. One-shot and backfill modes wait up to 120 s for the lock, then record a skip and exit non-zero. Rollback and pruning take the same lock and the same CAS. A rollback also sets a publication hold in `ops`; scheduled ticks record `skipped` with reason `held` until an operator command clears it, so the next tick cannot republish the bad output.
- KTD11. **Metric SQL is the single definition.** Each metric is one parameterised SQL file in `booking-analytics/sql/metrics/` taking `run_id`, date range, region list and currency. The dashboard, pytest and the benchmark all execute these files unchanged. Cancellation rate over a multi-day or multi-region selection is a ratio of sums. The dashboard reads the pointer once per Streamlit script run and caches by `(run_id, filters)`.
- KTD12. **Lean observability.** Flink exports through its bundled PrometheusReporter; the runner and SLO sampler export with prometheus_client. No Kafka or PostgreSQL exporter is added: consumer lag comes from the Flink Kafka source metrics, and reconciliation backlog and SLO values come from runner gauges computed from SQL. Freshness samples are stored in PostgreSQL as the authority; Prometheus mirrors them for Grafana.
- KTD13. **Tests run inside containers, without Testcontainers.** The Docker socket is off-limits, so integration tests reach compose services by service name from the `dev` container. Java: JUnit 5 unit tests plus Flink MiniCluster tests for topology and late routing inside `dev`. Python: pytest unit and integration suites. dbt: schema and singular data tests. Dashboard: Streamlit `AppTest` (headless). End-to-end scenarios are pytest modules driving the producer, Kafka, Flink and PostgreSQL. Container lifecycle steps (stopping and starting the JobManager, PostgreSQL or the live job) run from a host-side bash scenario driver, `scripts/scenario.sh`, invoked by `make scenario`, which runs each phase's assertions through `docker compose run --rm dev`. Only one scenario or integration runner touches the shared stack at a time: the host-side wrapper checks `docker ps --filter label=jobs.repo=streaming-reference-platform` for a running `dev` container before starting and redirects output to a file under `docs/evidence/raw/`.
- KTD14. **Evidence proves its own conditions.** Every evidence run records commit, dirty-tree flag, image digests, fixture hashes, seed and container limits and users. Docker facts (`docker inspect`, image digests, `docker compose config --format json`) are collected by host-side shell into a JSON file under `docs/evidence/raw/`, since `dev` has no Docker socket and the host has no guaranteed Python; Python in `dev` validates and renders them. Each run also asserts inside itself the conditions it claims: `TZ=UTC`, an installed locale set with `setlocale`, and a session time zone check in PostgreSQL. The image installs `en_US.UTF-8` and `tr_TR.UTF-8` so the locale-independence check is real. A checklist entry may only say `passed`, `failed`, `unavailable` or `pending: <reason>`.
- KTD15. **Hand-authored oracle, seeded volume.** Correctness fixtures are small YAML scenario files whose expected ledger, state, rejection, late, mart and metric values are written by hand in `booking-analytics/fixtures/expected/`; nothing in the oracle is produced by the code under test. A seeded generator produces volume for the 30-minute run (5 events/s, about 9,000 events) and for the query benchmark (500,000 booking events with matching dimensions and fees), each with a recorded seed and hash.
- KTD16. **Scripts run through their interpreter.** The workspace mount has `core.fileMode=false`, so the Makefile and entrypoints call `python scripts/x.py` and `bash scripts/x.sh`; any file that must be executable in the image gets `chmod` in the Dockerfile.
- KTD17. **Grafana 384m and PostgreSQL 384m, swapped within the budget.** Decided by implementer (autonomous), M0. At 256m Grafana breached its limit at idle (266 of 268 MiB, 2,711 `memory.max` events) even with unused datasource backends disabled and `GOMEMLIMIT` set, so 128 MiB moved from PostgreSQL (idle cgroup 25.7 MiB) to Grafana. The demo and m7 totals are unchanged; test fell to 4800 MiB. Revisit if PostgreSQL approaches 384m under M2 or M6 load (`docs/evidence/m0.md`).
- KTD18. **Swap is capped: `memswap_limit` equals `mem_limit` on every service, enforced by the `swap_not_capped` rule in `check_compose`.** Decided by implementer (autonomous), M0. Docker's default lets a container spill into swap past its memory limit, which is how the Grafana breach first hid.
- KTD19. **`warehouse-runner` and `dashboard` are M0 placeholders.** Decided by implementer (autonomous), M0. They load their real dependencies but do no work, so the budget and users are measured from M0; U12 and U13 replace them.
- KTD20. **Grafana has no data volume, and Kafka runs as the image's own `appuser` (uid 1000).** Decided by implementer (autonomous), M0; corrected after the M0 review. Grafana state is fully file-provisioned, so nothing needs to persist. Kafka's volume mounts at the appuser-owned `/var/lib/kafka` and inherits that owner, so Kafka runs as `appuser` whatever the host uid is (KTD2's rule for images whose data directory needs their own user); the checker expects process uid 1000 for it. The earlier form, Kafka as the host UID, only worked because the host uid happened to be 1000.
- KTD21. **PostgreSQL uses a fixed local bootstrap password (`postgres-local`) with no published port.** Decided by implementer (autonomous), M0. The database is reachable only on the compose network; per-role credentials arrive with the U5 roles. Publishing the port would reopen this.
- KTD22. **Published host ports bind to 127.0.0.1 and are overridable** (`DC_FLINK_UI_PORT`, `DC_DASHBOARD_PORT`, `DC_PROMETHEUS_PORT`, `DC_GRAFANA_PORT`, defaulting to 18081, 18501, 19090 and 13000). Decided by implementer (autonomous), M0. This keeps the UIs off the network and avoids clashes with other tracks on the shared host.
- KTD23. **Host-collected Docker facts are written as a directory of JSON files** (`docs/evidence/raw/facts-<stamp>/` holding `compose.json`, `containers.json`, `host.json`, `images.json`, `processes.jsonl`, `stats.jsonl` and rendered negative overlays), read by a shared `scripts/facts.py` used by both the checker and the evidence header. Decided by implementer (autonomous), M0. This refines KTD14's "a JSON file".
- KTD24. **PostgreSQL pins `shared_buffers=96MB` and `max_connections=40`.** Decided by team lead after the M0 review, recorded by implementer. With the container at 384m (KTD17), the defaults (128MB, 100 connections) leave too little headroom once dbt, the runner, the sink and the dashboard connect; 40 connections covers them. Revisit if M2 or M6 measures connection waits or limit hits.
- KTD25. **Flink jar upload through the web UI is off (`web.submit.enable: false`).** Decided by team lead after the M0 review, recorded by implementer. Jobs come from the `flink-job` image; the REST port is bound to 127.0.0.1 but nothing should be able to run an arbitrary jar on the TaskManager.
- KTD26. **The budget is enforced on what runs, not only on the compose file.** Decided by team lead after the M0 review, implemented in M0. `docker_facts.sh` collects every running `jobs.team=dc` container (all DC repos share the budget) and `check_compose` fails `over_budget_running` above 3.00 CPUs or 5120 MiB of limits, and `memory_limit_hit` when any container's cgroup `memory.events` shows `max`, `oom` or `oom_kill` above zero. `scripts/run_exclusive.sh` holds an `flock` (`docs/evidence/raw/.run_exclusive.lock`, overridable with `RUN_EXCLUSIVE_LOCK`) for the whole command and refuses to start when the running dc limits plus `dev`'s would exceed the budget; every `make` target that starts a container from the tools profile (`check-compose`, `test-py`, `test-java`, `test-host`, `evidence-header`, `lock`) stops the analytics and ops services first and runs through it.
- KTD27. **`check_compose` allowlists service keys and requires nine rendered negative controls.** Decided by team lead after the M0 review, implemented in M0. Keys outside the set this stack uses fail `disallowed_key`; host or shared namespaces (`network_mode`, `pid`, `ipc`, `uts`, `userns_mode`, `cgroup`), `security_opt`, `devices`, `device_cgroup_rules`, `sysctls` and `cgroup_parent` fail with named reasons, in compose and in the running containers' HostConfig. Named volumes with a `device` or `o=bind` option and `file:` secrets and configs count as binds. A passing run needs every control in `tests/infra/negative/` (unlabelled, privileged, Docker socket, over budget, uncapped swap, wrong user, bind outside the repo, added capability, host network) to fail for its own reason; a missing one fails `negative_missing`. The checker's tests read the live `docker compose config` rendered for the run, not a committed snapshot.
- KTD28. **Starting the stack takes the same guard as running `dev`.** Decided by team lead after the M0 delta review, implemented in M0. `make up` and `make up-core` run through `scripts/run_exclusive.sh --starts "<services>"`: they take the flock, refuse while a `dev` container runs, and refuse when the running dc limits plus the limits of each listed service not already running would exceed 3.00 CPUs or 5120 MiB. A running dc container with a `NanoCpus` or `Memory` of 0 has no limit, so every start refuses (exit 4) and `check_compose` fails `uncapped_running`. An inner `run_exclusive.sh` skips the lock only when `RUN_EXCLUSIVE_HOLDER` is set and its inherited fd 9 is the lock file itself, so the variable alone cannot bypass the lock.
- KTD29. **`check_compose` covers build options and published ports.** Decided by team lead after the M0 delta review, implemented in M0. `build` keys outside `context`, `dockerfile`, `target`, `args` and `labels` fail `disallowed_key`; `build.privileged` fails `privileged` and `build.network: host` fails `host_network`. Every published port must bind `host_ip: 127.0.0.1` (KTD22), in compose and in the running containers' `PortBindings`; anything else fails `port_not_localhost`.
- KTD30. **Money and every other number are JSON integers; floats never reach a hash.** Decided by implementer (autonomous), M1. Amounts are integer minor units (`amount_minor` 0..2^53-1; fee `fee_minor` signed, non-zero, within ±(2^53-1)) with the currency's exponent from `contracts/currencies.json` (EUR 2, USD 2, JPY 0) applied only for display. Every parser of event and fixture JSON (`producer/canonical.py` `parse`, `dc.srp.contract.SafeJson`) refuses floats at parse time, including integer-valued ones (`2.0`) and exponents (`1E2`), as well as NaN and Infinity, integers outside ±(2^53-1), duplicate keys, lone surrogates, depth over 32, a byte order mark and anything but strict UTF-8. Ratios such as the cancellation rate are stored and compared as a numerator and denominator, never as a decimal. This sidesteps the one place RFC 8785 implementations diverge (ECMAScript number formatting): for integers in the safe range every implementation prints plain digits. Revisit only if a contract needs fractional values; it would then carry them as decimal strings, not JSON numbers.
- KTD31. **Envelope v1 is a flat full snapshot, validated in a fixed order by two implementations that share vectors.** Decided by implementer (autonomous), M1. All 13 R2 fields are required on every event type, with `additionalProperties: false`; `schema_version` is the integer 1; identifiers match `[A-Za-z0-9][A-Za-z0-9._:-]{0,127}` behind a lookahead that rejects C0 controls and DEL (the KW pattern learning), and timestamps match the KTD4 form and must also be real calendar instants (no 29 February in common years, no leap second, no year 0000). Order: safe parse, raw size at most 16384 bytes, then `schema_version` (missing or not an integer: `invalid_contract`; an unknown integer: `unknown_schema_version`), the JSON Schema, the calendar check, then status against event type through the schema's `x-status-by-event-type` (`booking_created` and `booking_updated` → confirmed, `booking_cancelled` → cancelled, `booking_deleted` → deleted). Python evaluates the schema with jsonschema 4.26.0. Java uses `ContractValidator`, a small evaluator for exactly the keywords the schema uses, which fails on any other keyword, and parses with jackson-core 2.20.0 (streaming only). `contracts/vectors/canonical-hash.json` (hand-written canonical strings) and `schema-cases.json` (68 cases) run unchanged in both suites; the contract files are packaged into the job jar from `contracts/`.
- KTD32. **Fixtures are JSON, read by the safe parser in both languages; the oracle is hand-written and checked only structurally.** Decided by implementer (autonomous), M1; changes the `.yaml` names in U4. Scenario, dimension, fee and expected files are JSON (`scenarios/*.json`, `scenarios/config/default.json`, `booking-analytics/fixtures/{dimensions,fees,expected}/*.json`), because a Java YAML 1.2 parser and PyYAML (YAML 1.1) disagree on unquoted timestamps and booleans; JSON goes through the same safe parser as events. A structured emission is sent as its RFC 8785 canonical bytes, a `raw` emission exactly as written; each emission names its Kafka partition (one per booking) and phase. Every emission is declared accepted, a byte-identical retry (no-op) or rejected with its reason and the emission it collides with; late identities are listed separately. Analytics scenarios run in phases (inputs tagged with a phase; expectations per phase, including the publication state and which phase stays published). Fee entries are in source commit order and fee rejections name their entry index. Conventions in the oracle: unknown members are `unknown`; the open interval end is `9999-12-31T00:00:00.000000Z`; metric date filters are inclusive UTC dates and `regions: null` means all; ratios are numerator and denominator, and an empty cohort has no rate. `tests/python/test_fixtures.py` checks structure and references, never the rules; the contract outcome of every emission is checked in Python and Java (`FixtureContractTest`). `docs/fixtures.md` is rendered from the files (`make fixtures-doc`) and the test fails when it is stale. `scripts/fixture_hash.py` hashes the canonical form of every contract and fixture file into one manifest hash, which the evidence header records.
- KTD35. **Validation patterns reject every line terminator and never end in `$`.** Decided by team lead after the M1 review, implemented in M1. Java's `$` (without `UNIX_LINES`) matches before a final `\r`, U+0085, U+2028 or U+2029, and Python's before a final `\n`, so `B1` followed by U+2028 was accepted by Java and rejected by Python. Every pattern in `contracts/` starts with a lookahead rejecting C0, DEL, C1, U+2028 and U+2029 anywhere and ends with `(?![\s\S])`. `schema-cases.json` now has each of CR, NEL, LS and PS at the end of all four identifier and three timestamp fields (escaped), plus raw NEL, LS and PS in `event_id`; both suites run them. The Java evaluator also checks every keyword when the schema is loaded, not only the ones a value reaches, so a keyword Python would enforce can never be skipped silently. Background: the workspace rule on regex anchors (`CLAUDE.md`) and `KW/agentic-code-reviewer/docs/solutions/security-issues/json-schema-pattern-newline-bypass.md`; this decision adds Java's NEL, LS and PS case to them.
- KTD36. **Late classification is tied to the window math; read order is handled explicitly.** Decided by team lead after the M1 review, implemented in M1. Flink routes an element to the late output when window.maxTimestamp() + allowed lateness <= watermark. With one source reading three partitions, the watermark depends on read order and idleness, so each scenario declares `late` (late under every read order) and `late_possible` (late or not depending on order), and `tests/python/test_fixtures.py` derives both from the config. The watermark can never exceed the latest event time emitted anywhere minus the delay and 1 ms, which bounds it from above. A barrier (`wait_for_window_start`: the emission waits until that window's provisional row exists) bounds it from below, at that window's last timestamp. The test also proves each barrier can complete: an event in its window comes first, and every partition reaches the window end plus the delay. Stream assertions use the two sets as the lower and upper bound of the late route.
- KTD37. **The vector and fixture generators are committed and checked; fixture text is rendered inert.** Decided by team lead after the M1 review, implemented in M1. `scripts/fixtures-gen/` (now `scripts/authoring/`, KTD43) holds the ASCII-only scripts that write `contracts/vectors/*.json`, `scenarios/` and `booking-analytics/fixtures/`, with the expected values typed in by hand; a test regenerates them and requires byte-identical output. `docs/fixtures.md` passes every fixture string through one escaper that writes C*/Z* characters other than space as `\uXXXX` and backslash-escapes Markdown metacharacters, tested with hostile raw emissions. Python tests read contract and vector files through the safe parser, like Java, and Java recomputes the fixture manifest hash and requires it to equal the one Python wrote into `docs/fixtures.md`. This follows the workspace rule that generators live in the repo with a drift test (`CLAUDE.md`).
- KTD38. **Database layout for ingestion (U5).** Decided by implementer (autonomous), M2.
  - **Ownership:** every ingest and source object is owned by `srp_owner`, a NOLOGIN role. The ingestion functions are `SECURITY DEFINER` with a pinned `search_path`, so they run as `srp_owner`, never as a superuser. Migrations run as the database superuser and `SET LOCAL ROLE srp_owner` for everything after the role and schema setup.
  - **Ingestion routine:** `ingest.apply_event(payload, envelope_hash, business_hash, event jsonb, source, kafka_partition, kafka_offset)` takes advisory transaction locks on the event_id, then the booking_id (always in that order, so no lock cycle), then applies the plan's ingestion decision. Its outcomes are `applied`, `ledger_only`, `noop_retry`, `rejected` and `noop_rejected`, and it logs one `ingest_attempt` row per call.
  - **Contract rejections:** `ingest.reject_contract` stores events the contract refused under the SHA-256 of their raw bytes.
  - **Rejection identity:** rejections are unique on `(identity, envelope_hash, reason)`, so a re-delivered rejected event adds no second row.
  - **Digests:** `ingest.digests()` hashes the ledger, rejections and state without source, Kafka coordinates or wall-clock timestamps; it is the loader-versus-stream comparison.
  - **Source tables:** they accept an identical re-load as a no-op, keyed by `(id, content_hash)`, and append anything else for the warehouse to decide in `load_seq` order.
  - **Observer role:** a sixth login role, `observer`, reads `ingest` and `source` for scenario drivers and probes.
  - **Deferred:** the `ops` tables arrive with U13 (the `ops` schema exists now), so `0004_ops.sql` is not written in M2.
  - **Migrator:** `database/migrate.py` records each file's SHA-256 and stops if an applied file changed.
- KTD39. **Jobs are submitted from a separate `flink-client` container.** Decided by implementer (autonomous), M2. `web.submit.enable` is off (KTD25), so jobs go through the Flink CLI, which builds the job graph in its own JVM. Running that JVM inside the JobManager container would add 150-300 MB to a process sized at 768m within an 896m limit. `flink-client` (tools profile, 0.50 CPU, 640m, `JVM_ARGS=-Xmx256m`) runs the CLI against `flink-jobmanager:8081`. It mounts only `flink/target` read-only, for `booking-job.jar` (the shaded job jar built by `make job-jar`), so a code change needs no image rebuild. The checker's new `submit` combination is core plus `flink-client` (2.30 CPUs, 3904 MiB). The client never runs beside `dev`.
- KTD40. **A stream scenario run owns a database, a topic and a consumer group.** Decided by implementer (autonomous), M2. `make scenario SCENARIO=<name>` runs `scripts/scenario.sh` under `run_exclusive.sh --starts dev`; its steps start one tools container at a time, the largest being `dev`. The steps:
  1. Create and migrate `srp_stream_<scenario>_<run>`.
  2. Create the topic `booking-<scenario>-<run>` (3 partitions).
  3. Submit the job for that topic, database and group.
  4. Produce the emissions, honouring barriers.
  5. Wait until every emission has an attempt row and every declared late event is in the late route.
  6. Cancel the job, so `dev` runs beside core only.
  7. Run `scripts/stream_scenario.py check`:
     - the stream database equals the oracle;
     - the late route holds every `late` event and nothing outside `late` ∪ `late_possible`;
     - every attempt came from the stream;
     - a loader run of the same scenario into a fresh `srp_loader_<id>` gives identical ledger, rejection and state digests.
  8. Drop the run's databases and topic. Helpers refuse names outside the `srp_stream_` and `srp_loader_` prefixes.

  Each step's container reports its cgroup `memory.peak` and `memory.events`. The run directory `docs/evidence/raw/scenario-<name>-<run>/` keeps the emission manifest, step logs and `report.json`.
- KTD41. **`memory.events` `max` stays a hard failure.** Decided by implementer (autonomous), M2, under real load (the open question from the M1 review). Measured after the class-loader leak was fixed (KTD42): over 12 job submit/cancel cycles, and over the final run of all seven M2 stream scenarios, every core container reported `max`, `oom` and `oom_kill` of 0 and a restart count of 0. The TaskManager's cgroup memory stayed between 375 and 412 MiB of 1216. Every tools step peaked far below its limit (flink-client 130 MB of 640, dev and producer about 32 MB). Hitting `max` means the kernel had to reclaim to stay under the limit, which is how the Grafana breach first showed (KTD17), so it remains a failure rather than a warning. Revisit if a page-cache-heavy run (the M7 benchmark) hits `max` with no `oom`: the fix would then be a measured limit change, not a weaker check.
- KTD42. **The job's runtime dependencies live in Flink's `lib/`, and a restarted container fails the compose check.** Decided by implementer (autonomous), M2 verification.
  - **What happened:** the first M2 evidence missed a TaskManager restart. The job jar had shaded the Kafka connector and client, the PostgreSQL JDBC driver and Jackson. Each job's class loader stayed reachable after cancel (`DriverManager` keeps the driver it registered), so every submit/cancel cycle leaked about 2,000 classes and 14 MB of metaspace: 38.6 MB after one run, 173 MB after ten (the reproduction stopped there). That the TaskManager JVM then hit its 256 MB metaspace limit after about 17 cycles and `restart: on-failure` brought it back is inferred from that rate and the unexplained restart after about 18 cycles; the failure itself was not captured.
  - **Why the check missed it:** the restart replaced the cgroup, so `memory.events` started again from zero and the check could not see it.
  - **Fix, dependencies:** `make job-jar` now writes the runtime dependencies to `flink/target/lib`, and the `flink-job` image copies them into `/opt/flink/lib`. That covers flink-connector-kafka 5.0.0-2.2, kafka-clients 4.2.0, postgresql 42.7.14, jackson-core 2.20.0 and their dependencies. `commons-lang3` is left out because `flink-dist` already contains it. `booking-job.jar` holds only this project's classes and the contract files. Afterwards, 12 cycles added about 45 classes and 0.3 MB of metaspace each, and the TaskManager's cgroup stayed flat.
  - **Fix, the check:** `check_compose` fails `container_restarted` for any container of this project with a restart count above 0 (refined by KTD45: with a baseline, any change of identity fails). M3's deliberate TaskManager crash will have to recreate the container, or record the restart, before the check runs.
- KTD43. **The vector and fixture authoring helpers are committed in `scripts/authoring/`** (supersedes the `scripts/fixtures-gen/` path in KTD37). Decided by team lead after the M1 review, implemented in M2. `author_vectors.py`, `author_cases.py` and `author_fixtures.py` write `contracts/vectors/`, `scenarios/` and `booking-analytics/fixtures/`. They compute no rule of the system under test: every expected value (canonical strings, contract outcomes, final booking rows, late identities, marts, metrics) is typed literally in them, and they only expand inputs and serialise. They import only the Python standard library, never `producer/`, `flink/`, `rfc8785` or `jsonschema`, so the oracle stays independent of both implementations. `tests/python/test_fixture_generators.py` enforces the imports (an AST import guard against `sys.stdlib_module_names`) and byte equality of a fresh run with the committed files. Later milestones (M3, M4) add scenarios through these helpers, not by editing the JSON.
- KTD44. **Ingestion database hardening after the M2 review.** Decided by team lead after the M2 review, implemented in M2 (`0004_hardening.sql`, `database/migrate.py`).
  - **`search_path`:** the three `SECURITY DEFINER` functions use `search_path = pg_catalog, ingest, pg_temp`. Without an explicit `pg_temp`, PostgreSQL searches the caller's temporary schema first, so a writer could shadow an object and run code as `srp_owner`. The migrator also revokes `TEMPORARY` on the database from PUBLIC.
  - **Hash check:** `apply_event` recomputes both hashes from `p_event` with `ingest.canonical_v1`, an RFC 8785 form that is exact for v1 envelopes, whose keys and strings are escape-free ASCII and whose numbers are integers. It refuses the call (SQLSTATE 22000) if either hash differs, so the stored columns cannot diverge from the identity hashes.
  - **Digests:** the ledger digest now covers every stored business column, and the rejection digest covers `event_id`, `booking_id` and `booking_version`.
  - **Timeouts:** `ingest_writer` and `loader` have `lock_timeout` 10 s and `statement_timeout` 30 s, and the sink's pgjdbc connections set `socketTimeout` 60 s and `connectTimeout` 10 s.
  - **Migrator:** it takes a session advisory lock, so only one migrator works on a database at a time. It sets a login role's password only while that role has none.
- KTD45. **A container identity baseline guards every core container's memory history.** Decided by team lead after the M2 review, implemented in M2.
  - **Recording:** `make up` and `make up-core` run `scripts/stack_baseline.sh up`, which snapshots each container's Id, StartedAt and RestartCount before and after `docker compose up`. Only containers this start created or started enter the baseline; one that changed before it keeps its old entry.
  - **Checking:** `docker_facts.sh` copies the baseline into the facts, and `check_compose` fails `container_replaced` when a running container's identity differs from it. That catches restart-policy restarts, manual restarts and recreations, all of which reset `memory.events`.
  - **Deliberate restarts:** a scenario that restarts a container on purpose (M3) calls `stack_baseline.sh accept SERVICE REASON`, which takes the new identity and logs the reason in `docs/evidence/raw/stack-baseline-accepted.log`.
- KTD46. **Stream scenario runs: ownership, at-least-once accounting and windows.** Decided by team lead after the M2 review, implemented in M2.
  - **Ownership:** `create-db` marks its database with the run id, and `drop-db` drops only a database carrying that marker. `ensure-topic` refuses an existing topic, and only a topic this run created, whose name carries the run id, is deleted.
  - **Cancelling:** the job is cancelled by JobID or, failing that, by its unique name in `flink list`. If cancelling fails, nothing is dropped and the run fails.
  - **Accounting:** `wait` and `check` count distinct Kafka coordinates (partition, offset) attempted, since a restart re-applies records. `check` compares them with the emission manifest, and the oracle comparison no longer requires one attempt per emission on the stream.
  - **Report:** every check is recorded, so `report.json` is written even when the oracle or the loader comparison fails.
  - **Windows:** `late_not_in_windows` (AE4) bounds every provisional window row by its on-time records and, at most, its possibly-late ones; a `late` record never counts.
  - **Lateness boundary tests:** the MiniCluster test covers a watermark exactly at window.maxTimestamp() + lateness (late) and 1 ms below (re-fires), each with and without earlier content in the window.
- KTD47. **The job's lib/ is rebuilt from scratch and checked against the image.** Decided by team lead after the M2 review, implemented in M2. `make job-jar` deletes `flink/target/lib` before `copy-dependencies`, so a dependency removed from the pom cannot linger. `make check-job-lib`, part of `make ci`, requires the image's `/opt/flink/lib` to equal the base Flink image's jars plus `flink/target/lib`, byte for byte (SHA-256). Negative control: a stray jar in `target/lib` fails it.
- KTD48. **Recovery runs and their evidence (U8).** Decided by implementer (autonomous), M3.
  - **Attribution:** the ledger sink sets `srp.job_id` and `srp.job_attempt` on each new connection, and a trigger (`0005_recovery.sql`) copies them into every `ingest.ingest_attempt` row, so each no-op is tied to the job and task attempt that re-applied it.
  - **Fault injection:** `--fault-halt-after-commits N` makes task attempt 0 record a row in `ingest.fault_log`, then halt the TaskManager JVM after its Nth commit.
  - **Replay mode:** `--replay-id` with `--start-offsets`/`--stop-offsets` reads a bounded range under its own consumer group with the ledger sink only; windows and the late route are not replayed. `ops.replay` holds the record.
  - **Crash run:** `crash` produces 40 events, waits for a checkpoint triggered after them, then produces the rest, so the halt after commit 50 lands between that checkpoint and the next (60 s interval).
  - **JobManager run:** `jobmanager-restart` checkpoints after 10 events, applies 10 more, restarts the JobManager and resubmits the job with the same group.
  - **Minimum no-ops:** in both, the expected minimum is measured, not assumed: the events applied after the checkpoint's acknowledgement time. The re-applied no-ops must be at least that many, and at least the fixture's minimum.
  - **Negative control:** `FAULT=off` runs the crash scenario without the fault. It must show no fault, no no-ops and a single task attempt, and the fault-on assertions must fail on it.
  - **Outage run:** `db-outage` uses 3000 seeded generated events (enough for backpressure to reach the source). It stops PostgreSQL while 2500 are produced; the driver sleeps 30 s after producing, so the measured outage is about 40 s (40.0 s in the first M3 run). Recovery came through task restarts, not in-operator retries alone: the sink's retries ran out, the task failed and the job went to RESTARTING until PostgreSQL returned. Its evidence is every event in the ledger, digests equal to a loader run of the same events, and the sink retry counter and source backpressure in the outage window compared with the samples before the stop (corrected after the M3 review, KTD50).
  - **Replay run:** `replay` records the full topic range and the digests, runs the replay job to completion, requires every replayed record to be a no-op and no digest to move, then marks the record complete and resubmits the live job.
  - **What recovery runs assert:** ledger, rejections, state and attempts only. A restart resets the watermark, so late classification and provisional windows are not asserted.
  - **Deliberate restarts:** each one (TaskManager, JobManager, PostgreSQL) is accepted into the container baseline with its reason (KTD45).
- KTD49. **The authoring helpers also run under an audit hook.** Decided by team lead after the M2 fix round, implemented in M3. The AST import check (KTD43) cannot see `__import__`, `importlib`, `exec`, `runpy`, subprocesses or `sys.path` changes. `tests/python/authoring_audit.py` therefore runs each helper under `python -I` with a `sys.addaudithook` hook that stops the process (exit 3) on:
  - an import outside the standard library and the built-in modules;
  - `subprocess.Popen`, `os.system`, `os.exec*`, `os.spawn*`, `os.posix_spawn` and `os.fork`;
  - any `exec` or `compile` except the helper's own single compile and exec, and standard-library code running standard-library, frozen or anonymous `<string>` code (the import system, `namedtuple`).

  The drift test regenerates every committed file through this wrapper. Seven negative controls must be stopped: `__import__('rfc8785')`, `importlib.import_module('jsonschema')`, a `sys.path` insert then `import producer`, `exec('x = 1')`, `runpy.run_path`, `subprocess.run` and `os.system`. The AST check stays as the fast first pass.
- KTD50. **Recovery assertions are two-sided and deliberate restarts are verified, not just recorded.** Decided by team lead after the M3 review, implemented in M3.
  - **Baseline protocol:** `stack_baseline.sh up` refuses to start the stack over a baseline container that died abnormally (OOM-killed, or exit code other than 0 and 143), instead of re-baselining it. Before a deliberate restart, `pre-action` requires the target's identity to equal its baseline and its `memory.events` to be all zero, and saves both. `accept` then requires the same container (Id unchanged), a new StartedAt and an exact restart-policy delta: 1 for the injected TaskManager halt, 0 for `compose restart`/`stop`/`start`. The crash run accepts only with the fault on, and asserts `taskmanager_restarts` is exactly 1 with the fault on and 0 with it off. The JobManager run no longer accepts a TaskManager restart.
  - **Resume points:** after the TaskManager halt, no Kafka coordinate attempted before the checkpoint was triggered may be attempted again, and every event applied after its acknowledgement must be re-applied. Before the JobManager restart the consumer group's committed offsets are read, and the resubmitted job must start exactly at them in every partition it reads.
  - **Negative control:** the FAULT=off run calls the same resume helper with attempt 0 as "before" and the (empty) later attempts, and requires it to fail there, at the re-application assertion, not at the fault-log precondition.
  - **Outage:** samples before the stop request are the baseline. Within [stop request, PostgreSQL back] the source's backpressure must exceed the baseline's maximum and `ledgerRetries` must rise from its last pre-stop value; the report counts the RESTARTING samples.
  - **Cleanup:** an interrupted outage run restarts PostgreSQL (without accepting it) and reaps the sampler.
  - **Windows:** `late_not_in_windows` also requires a row for every window that must have fired, meaning a positive lower bound and every partition past the window end plus the watermark delay.
  - **Restarts and reconnects:** job restarts are bounded (failure-rate: 30 failures in 10 minutes, 10 s apart), so a record that fails every time, such as a statement timeout (57014), fails the job visibly instead of restarting it forever; a PostgreSQL outage of a few minutes still recovers. The JDBC writer also reconnects after 57P0x.
  - **Parsing:** manifests, facts, samples and Flink REST responses go through the safe parser (`allow_floats` for REST and samples, which are never hashed).
  - **Audit hook:** site-packages no longer counts as standard library, and `marshal.load(s)`, `code.__new__` and `ctypes` events are stopped unless the frozen import system or the standard library calls them; controls cover `runpy` of a site-packages file and `marshal.loads`.
  - **Tests:** `tests/db/test_recovery_checks.py` reaches every failure branch of `recovery_checks` and `replay_verify` on seeded databases.
- KTD51. **Run manifests are sealed by a database function (U9 until U13).** Decided by implementer (autonomous), M4. Migration 0006 adds `ops.run` and the append-only `ops.manifest_ledger` (event_id, envelope hash), `ops.manifest_dimension` and `ops.manifest_fee` (load_seq, content hash). `ops.seal_manifest(run_id, mode)` is SECURITY DEFINER. It checks `run_id` against `^[A-Za-z0-9_-]{1,64}$` without echoing it, and stores the SHA-256 of the sorted lists. `warehouse_runner` can execute it and read the tables, nothing else. Staging joins each source on its key and hash, so a run sees exactly its manifest. `base_run_id` and the run state machine come with U13; the M4 harness seals with mode `fixture`.
  - **Corrected after the M4 review (migration 0007):**
    - The first version's `search_path = pg_catalog, ops, pg_temp` let `warehouse_runner`, which then had CREATE on `ops`, plant an `ops.||(bigint, bigint)` operator that would run as `srp_owner`. The path is now `pg_catalog, pg_temp`, every concatenation is an explicit `text || text`, and `warehouse_runner` lost CREATE on `ops`.
    - `wh` keeps CREATE because dbt creates its tables there. `tests/db/test_roles.py` requires every definer's path to be pg_catalog, schemas no login role can create in, and pg_temp, with a control that fails it. It also requires that `warehouse_runner`'s only CREATE is on `wh`.
    - SERIALIZABLE is accepted as well as REPEATABLE READ.
    - An empty list is hashed as an empty element, so the hash always has three parts. The independent recomputation is tested on empty inputs.
  - **Sealed runs only:** every model's pre-hook (`assert_sealed`) fails a build whose `run_id` has no `ops.run` row, so a typo or a rolled-back seal builds nothing. The singular test `manifest_counts` requires staging to hold exactly the sealed counts, so a manifest entry whose source row no longer matches cannot drop out silently.
- KTD52. **A `run_scoped` materialization instead of dbt's incremental `delete+insert`.** Decided by implementer (autonomous), M4; this carries out KTD9's intent without one of its mechanics. dbt-postgres stages incremental `delete+insert` through a temporary table, but no login role may create temporary objects (KTD44, `test_no_login_role_can_create_temporary_objects`). Granting TEMPORARY to `warehouse_runner` was rejected because it would weaken KTD44. Instead, `macros/run_scoped.sql` does the following:
  - On the first build it creates the table.
  - On later builds it deletes the run's rows and inserts them again in the model's one transaction.
  - It fails when the model's columns differ from the table's in name, type or order. It compares through a view of the model that it creates and drops in the same transaction (format_type from pg_attribute), because an INSERT would otherwise cast a changed type silently. Approved by the team lead with this check.
  - Tests cover a rebuild after a lost row and after stale rows (only that run's rows come back, exactly), and a changed type and an added column (the build fails, and the rows and the view are left as they were).
  - Every model selects only its run's rows from its parents (`this_run`). `run_id` is checked with `re.fullmatch` before it is used as a literal, so no SQL runs for a bad one.
- KTD53. **Model rules that the requirements leave open.** Decided by implementer (autonomous), M4. Each one is recorded in the model that implements it.
  - **Dimension history:** per (key, `valid_from`) the highest revision wins.
  - **Dimension conflicts (team lead decision after the M4 review):** two payloads for the same (dimension, key, revision) are a conflicting identity, and are never resolved by picking one. Every payload of that identity becomes a `dimension_conflict` row (`wh.dimension_conflict`, reason code `dimension_conflict`) and is left out of the history. An identical re-delivery is not a conflict; the loader stores it once. Like `fee_entry_conflict`, it is recorded and does not block publication. Scenario `dimension-conflict`.
  - **Fee entry conflicts:** for each `fee_entry_id`, the first committed content wins and every later one is `fee_entry_conflict`.
  - **Staging and mismatches:**
    - A reversal is staged only when the id it references is absent from the manifest.
    - A referenced entry that is not earned, or that differs from the reversal in currency, booking or property, makes the reversal `reversal_mismatch`. This is a team lead decision after the M4 review: the first version compared only currency, which would let a reversal move net fee revenue to another booking or region. Scenario `reversal-attribution`. No earlier expectation changed, because every earlier reversal names its parent's booking and property.
  - **Over-reversal:** reversals of one parent are taken in their own commit order. Staged reversals are neither in `fct_booking_fee` nor in the marts.
  - **Unresolved booking:** a fee whose booking is missing is kept, with `booking_resolved = false` and an unresolved `fee_booking` key.
  - **Unresolved property:** a fee whose property has no version at `effective_at` gets the unknown region and an unresolved `property` key with `as_of = effective_at`, referenced by the fee entry.
  - **Deleted bookings:** they keep their tombstone row in `fct_booking` and their fees. They count in no `mart_booking_daily` group, and a group with only deleted bookings has no row.
  - **Dates:** they are `(ts AT TIME ZONE 'UTC')::date`.
- KTD54. **The M4 oracle harness and a seventeenth scenario.** Decided by implementer (autonomous), M4. `tests/analytics/test_models_vs_oracle.py` handles each analytics scenario phase by phase:
  - It loads the phase with the fixture loader, seals run `<scenario>-p<phase>`, runs `dbt build` (dbtRunner, as `warehouse_runner`, with target and log paths in a temporary directory) and compares every expected key except `metrics`, `publication` and `published_phase`, which belong to M5 and M6.
  - Rows are compared as multisets.
  - Fee and dimension `entry_index` are recovered by walking the fixture entries beside the source rows in load_seq order. An entry that stored no row is a loader retry, which gives `fee_retries`.
  - Compared columns (after the M4 review): `fct_booking_fee.reversed_entry_id` is in the oracle, typed by hand. `fct_booking.event_id` is compared with `ingest.booking_current` after each scenario's last phase. Every other column the oracle has no field for is listed with its reason in `compare.COLUMNS_NOT_COMPARED` and in each comparison report.
  - Negative controls:
    - a changed expectation must show up as exactly that row;
    - each branch of each singular test, one control per branch, must pass on the built run, fail once that branch's rule is broken, and return exactly that branch's problem;
    - a run that was never sealed must fail before writing a row;
    - a bad `run_id` must fail before any SQL, without echoing it.
  - `tombstone-fees` was added through `author_fixtures.py`, because no analytics fixture covered three of U9's and U10's scenarios: a deleted booking in the facts and marts, a reversal staged in one run and applied in the next, and a fee before its property's first version. After the review, `dimension-conflict` and `reversal-attribution` (two parents) were added the same way, giving 19 scenarios, 9 of them analytics.
  - **Commit order for U13:** `load_seq` is a `bigserial`, so it equals source commit order only while one writer appends at a time. The fixture loader is that single writer. U13 must keep source loading single-writer, under the run lock or an advisory lock, or assign the sequence at commit. Otherwise two concurrent loads could commit in the opposite order to their sequence numbers, and KTD9's reversal order would no longer be commit order.
- KTD55. **The bash errexit trap is closed in every script and recipe.** Decided by team lead (cross-track audit, after JH's CI passed while red), implemented after M4. bash ignores `set -e` in any function called from `if`, `&&`, `||` or `!`, including subshells inside that function. It never checks a command substitution used as an argument. Without `inherit_errexit` it also does not apply `set -e` inside command substitutions.
  - **Strict scripts:** `run_exclusive.sh`, `scenario.sh`, `stack_baseline.sh`, `docker_facts.sh`, `check_job_lib.sh` and `tests/infra/test_run_exclusive.sh` add `shopt -s inherit_errexit`.
  - **Substitutions:** every substitution whose failure matters is assigned to a variable before use. This covers the job arguments, references and checkpoint, offset and replay facts in `scenario.sh`; git status and commit, versions and cgroup values in `docker_facts.sh`; baseline entries; and the base-image hash.
  - **Settings:** `setting` fails when a setting is absent.
  - **Function in a condition:** the only one called as a condition, `cancel_job` in the cleanup trap, now runs as `set +e; ( set -e; cancel_job ); rc=$?; set -e`. Errexit cannot be restored inside a subshell that itself sits in a condition, which is why it is not written as `( ... ) || ...`.
  - **Makefile:** recipes run in `bash -euo pipefail`. The service lists in `up`, `up-core` and `stop-extras` are assigned before use. Before this change, a failing listing gave `run_exclusive.sh` an empty start list, and gave `stop-extras` an argument-less `stop` that stops every service in those profiles.
  - **Left as is:** `stack_probes.sh` deliberately runs without `-e` and records each probe's exit status.
  - **Mutation check:** `tests/infra/test_errexit.sh` (run by `make test-host`) runs copies of the scripts and the Makefile with a docker/git shim that fails one chosen call. Each of six cases must fail at that call, and three controls must succeed. Run against the unfixed copies from `43bdbbf` (`ERREXIT_SOURCE`), all six cases fail and the controls pass.
- KTD56. **Each CI, oracle and scenario run uses a compose project of its own.** Decided by team lead (cross-track rule), implemented after the M4 review.
  - **Naming:** `scripts/run_project.sh KIND MAKE_ARGS...` runs `make` with `COMPOSE_PROJECT_NAME=dc-streaming-reference-platform-run-<kind>-<UTC stamp>-<6 hex>`. The run brings up its own stack, and the script then tears down only that project with `down -v --remove-orphans`, whether the run passed or failed.
  - **Teardown is refused for any other name.** `run_project.sh down` refuses, before any docker call, every name that is not a run project: the interactive project `dc-streaming-reference-platform` (`make up`/`make down`), foreign names, and names with trailing text.
  - **Ownership is a marker, not a name (CLAUDE.md refinement):**
    - Each run draws a random 128-bit owner token, exported as `SRP_RUN_OWNER`.
    - Every container, network and volume carries it as the label `jobs.run`. Image build labels do not, so images are not rebuilt per run.
    - `down PROJECT TOKEN` removes a project only if every resource in it carries that token; otherwise it refuses with exit 3 and touches nothing.
    - The teardown runs from an EXIT, INT and TERM trap set as soon as the name and token exist, and re-raises INT and TERM after tearing down.
    - **Marker file (rev-dc review):** the run writes its token and PID to `docs/evidence/raw/.run-owner/<project>`. `down` needs that file and its token, so a run-pattern project without a marker is refused before any docker call. From outside the run, `down` also refuses while the owning PID is alive. The marker is removed with the project.
    - **Liveness by flock (M4 acceptance):** the run holds a flock on `<project>.lock` through fd 8, which every child inherits. An external `down` needs `flock -n` on it, so it refuses while any process of the run lives, including a make left running after the run's own shell was SIGKILLed.
    - **Prompt signals:** make runs in its own process group in the background (stdin from /dev/null) while the shell `wait`s, so INT and TERM reach the trap at once. The trap forwards the signal to make's group, sends TERM after 10 s and KILL after 20 s, then tears down. During the teardown INT and TERM are ignored, so a second signal cannot cut it short; afterwards the signal is re-raised.
  - **Targets:** `make ci`, `analytics-oracle`, `scenario`, `scenarios-m2`, `scenarios-m3` and `scenarios-evidence` go through it. The real recipes are the `*-steps` targets.
  - **Project-aware scripts:**
    - `run_exclusive.sh` stays the preflight, and sees services as running only in the run's own project. A run beside the interactive stack is therefore refused on budget.
    - `stack_baseline.sh` keeps one baseline per project (`.stack-baseline-<project>`), and the accepted log names the project.
    - `docker_facts.sh` and the evidence header record `compose_project`.
    - `check_compose.py` accepts the interactive or a run project name, judges only the facts' own project, and counts every other project only toward the budget.
  - **Maven cache:** it is the one external volume (`dc-streaming-reference-platform_m2-cache`, created once with the track labels). A teardown never removes it, and `check_compose` rejects any other external resource.
  - **Negative controls:** they are `compose config` renders only and create no containers, networks or volumes. They render under the run's project name, so they cannot clash with anything.
  - **Fresh clone:** DC has no fresh-clone run yet. When one is added, it goes through `run_project.sh`.
  - **Proof:** `tests/infra/test_run_project.sh` (in `make test-host`):
    - With the run's core stack up (project A), it starts postgres in a second run project B and tears B down. B's container, network and volume are gone, and every A container (same Id, StartedAt and state) and every A volume is unchanged.
    - With a docker shim, the refusals make no docker call, and a run whose `make` fails still tears down exactly its own project, once.
    - A second token cannot tear B down, and B is unchanged afterwards.
    - With the shim, bad tokens are refused, and a run interrupted by SIGINT to its process group still tears down its project from the trap.
    - B is refused while its owner's PID is alive.
    - A foreign run-pattern project with no marker is refused with no docker call.
    - Live: a run is killed with SIGTERM to its group after its make has started postgres. It exits 143, and nothing of its project is left: no container, volume, network or marker.
    - With the run's shell SIGKILLed mid-make, `down` is refused ("still holds its lock") while the orphaned make lives, and allowed once its group exits.
    - TERM during a 300 s target tears down within seconds and stops make.
    - A second TERM during a 4 s teardown is ignored: it prints "torn down", calls down once and leaves no marker.
- KTD57. **The oracle runs where the implementation is not present.** Decided by team lead (cross-track rule), implemented after the M4 review.
  - **Image:** the `oracle` compose service uses image target `oracle`: the same digest-pinned `python:3.12-slim` base with no third-party package (`pip` only).
  - **Mounts:** read-only, and only these: `oracle/`, `scripts/authoring/`, the audit hook, `scenarios/`, `booking-analytics/fixtures/`, `contracts/vectors/` and `contracts/currencies.json`. There is no repo mount, and nothing of `producer/`, `loader/`, `database/`, `flink/` or the dbt models.
  - **`oracle/check.py` (run by `make oracle-check`, part of `make ci`):**
    1. walks the whole filesystem (except /proc, /sys, /dev) **by content** (CLAUDE.md refinement: a mount can be renamed):
       - Every file outside /oracle must match the image's own manifest (path and SHA-256), which the image build writes to `/opt/oracle-image.sha256`. The exceptions are Docker's runtime files (hosts, hostname, resolv.conf, docker-init, .dockerenv). The 14 root-only image files cannot be hashed and are checked by path.
       - Under /oracle every file must be an expected one, by place and content (rev-dc review). Anything else is rejected, including any `.java`, `.sql` or other `.py`. The expected files are:
         - `bin/check.py`, `bin/replay.py` and `audit/authoring_audit.py`, standard library only;
         - `authoring/author_*.py`, standard library only. The helpers are mounted file by file and their README is not mounted (M4 acceptance), so no free text sits under /oracle. Control: `producer/canonical.py` mounted as `/oracle/authoring/README.md` fails the walk;
         - JSON files in the committed generated trees, plus `committed/contracts/currencies.json`.
       - Second layer: no directory may be named producer, loader, database, flink, dbt, warehouse-runner or workspace, no third-party package may be installed, and /oracle must hold exactly its four mounts.
    2. runs every authoring helper under the audit hook (kept as the second layer) into a scratch directory, and requires the output to equal the committed fixtures byte for byte (49 files);
    3. replays every analytics expectation with `oracle/replay.py`, an independent standard-library derivation of the rules from the scenario inputs, which shares no code with the dbt models, the loader or the helpers.
       - **Ingestion too (team lead decision after the rev-dc review, no exemption):** every one of the 19 scenarios' ingestion expectations is replayed: accepted, rejected with reason and collision, retries, and final bookings. That covers the contract (strict JSON, schema_version, fields, patterns, calendar, status by type), byte-identical retries, event_id conflicts, revision duplicates and conflicts, and restore after delete.
       - For each analytics scenario the check also asserts the analytics replay's assumption: nothing rejected, nothing retried, every emission accepted once.
    4. plants errors in copies of the expectations, and requires the replay to report exactly each one's key: six analytics errors and five ingestion errors (a rejection reason, a final booking, a retry's origin, a missing accepted emission, a collision).
  - **Replay scope:** every expected key of every phase of the 9 analytics scenarios, including publication and metric values; the metric filters are read from the expectation as queries. Also the ingestion expectations of all 19 scenarios. Late classification is stream timing and is not replayed.
  - **Residual risk (rev-dc review):** the same author wrote the rules on both sides: the hand-typed expectations, and `replay.py`'s derivation of them from the plan and the requirement. This holds for the analytics replay and for the ingestion replay alike: the contract checks, retries, identity and revision conflicts, tombstones and final bookings were all derived by the author of the expectations. The replay catches slips and inconsistencies between the two. It cannot catch a rule that author misread the same way in both. Only review against the requirement text covers that.
  - **Controls:** `tests/infra/test_oracle_isolation.sh` (in `make test-host`) shows that:
    - mounting `producer/` into the container fails the walk and only the walk;
    - `producer/` mounted under an innocent name in /oracle fails the content rule;
    - `producer/` mounted at `/oracle/committed/scenarios/lib`, inside a generated tree, fails the walk ("committed file that is not JSON");
    - `database/` mounted under an innocent name outside /oracle fails the image manifest;
    - a one-byte change to a committed fixture fails the regeneration at exactly that file.
  - **Pinned mounts:** a `check_compose` rule (`oracle_mounts`) pins the oracle's mounts exactly, read-only included, with a rendered negative control (`tests/infra/negative/oracle_mounts.yaml`: `producer/` under an innocent name). `tests/python/test_reference_replay.py` runs the replay and the planted errors in `dev` as well, and checks that `oracle/` imports only the standard library. `tests/infra/test_check_compose.py` pins the oracle's mounts and its image stage.
- KTD58. **Runtime services never mount the repo root.** Decided by team lead (cross-track rule), implemented after the M4 review. compose.yaml holds the superuser password, and `database/migrate.py` holds every role's local default (`<role>-local`). Before this change the `x-python` anchor mounted `.:/workspace:ro` into warehouse-runner, dashboard, producer and probe.
  - **Mounts, all read-only:**
    - warehouse-runner: `booking-analytics/dbt`, whose profile holds only its own role's default;
    - dashboard: `booking-analytics/dashboard`, plus `booking-analytics/metrics.py` and `booking-analytics/sql/metrics` since M5;
    - producer: `producer/`, `scripts/stream_scenario.py`, `scripts/recovery_steps.py`, `scenarios/`, `booking-analytics/fixtures/` and `contracts/`, which is all the producer and its scenario steps use;
    - probe: nothing, because it has no code yet; M7 gives it its package;
    - dev alone keeps the repo mount.
  - **Credentials:** each runtime service holds only its own role's password, as `SRP_<ROLE>_PASSWORD` in its environment (producer: observer, warehouse-runner: warehouse_runner, dashboard: dashboard_reader).
    - `producer/credentials.py` reads it. It falls back to the migrator's value only where `database/` exists, which is dev.
    - Steps that need the superuser or another role (create and drop databases, the loader digests) run in dev, and import the migrator only there.
  - **Flink services:** they mount no repo code except `flink-client`, which mounts `flink/target`. The job jar's default credential is `ingest_writer`'s own, and that is the role the job runs as.
    - The live test also scans the JobManager, the TaskManager and a flink-client container (M4 acceptance). Their images have no Python, so `tests/infra/secret_scan_tar.py`, run in the oracle service, reads `docker export` of each container plus its bind mounts and volumes, and opens every jar and every jar inside a jar.
    - JobManager and TaskManager hold no secret (4786 files and 276042 jar entries scanned).
    - flink-client holds only ingest_writer's own default, found among other places at `booking-job.jar!dc/srp/job/JobConfig.class`, which shows the scan reaches jar entries.
    - **M5 review fixes:** the archive scan recurses to 4 nested archives. An unreadable archive or entry, or deeper nesting, is an error that fails the scan, never a skip, and each Flink container must scan with zero errors. Committed controls, on archives built in the oracle image around a secret passed on stdin:
      - a secret two archives deep is found at `outer.jar!lib/inner.jar!secret.txt`;
      - a corrupt archive fails the scan;
      - six levels of nesting fail the scan.
  - **Policy, rendered:** `check_compose` rules fail any other case, each with a rendered negative control and further checker tests:
    - `repo_mount`: the repo root, or a parent of it, mounted outside dev;
    - `secret_mount`: `compose.yaml`, `Makefile`, `.env` or `database/` mounted outside dev;
    - `foreign_secret`: a password variable other than the service's own role's, or the superuser password anywhere but postgres (`POSTGRES_PASSWORD`) and dev (`PGPASSWORD`).
  - **Policy, live:** `tests/infra/test_runtime_secrets.sh` (in `make test-host`) passes the superuser password, every role's password and the migrator's default pattern to a scan on stdin, never in argv or a file. The scan searches the environment and every file inside producer, warehouse-runner, dashboard and probe. Each finds exactly its own role, and probe finds nothing.
    - Control: the producer with the repo mounted, as before this change, holds the superuser password and the role defaults.
    - Control: dev finds them too.
- KTD59. **The published layer of M5, ahead of U13.** Decided by implementer (autonomous), M5.
  - **Why now:** U11's metrics read only published views and U12 reads the publication pointer, but the plan places both in U13 (M6). M5 therefore adds the minimum, and U13 keeps the run state machine, validation and rollback.
  - **Migration 0008:**
    - `ops.publication`: the published generations, append-only.
    - `ops.published_pointer`: one row, NULL until the first publication.
    - `ops.publish(run_id, base_run_id)`: SECURITY DEFINER with `search_path = pg_catalog, pg_temp`. It is KTD10's compare-and-swap: it publishes only while the pointer still equals the base, returns false otherwise, and accepts only sealed runs.
    - `published.pointer` (run, publication time, source cutoff = the run's seal time) and `published.currency`, for dashboard_reader.
  - **Published views:** they are dbt models (`models/published/`), materialized as views in schema `published`, with `select` granted to dashboard_reader.
    - Each one holds the rows of the run-scoped mart or fact for published runs only: `mart_booking_daily`, `mart_fee_daily` and `fct_booking`. A run that was never published therefore returns nothing.
    - They are dbt models rather than a migration because the wh tables they read exist only after the first build.
    - warehouse_runner gets CREATE on `published`; no definer function has it on its path.
    - `generate_schema_name` keeps a model's custom schema name as written.
  - **Who publishes until U13:** the M5 harness (`compare.publish_clean`), which publishes a fixture run over the current pointer when its build passed and it has no unresolved key. Every analytics scenario's `publication` and `published_phase` expectations come out exactly.
  - **M5 review fixes:**
    - **No rebuilds:** a published generation is never rebuilt. The `assert_sealed` pre-hook also refuses a run that is in `ops.publication`, so the build fails and no published row changes. Control: removing that check.
    - **Pointer history:** every pointer move, republications included, is an event in the append-only `ops.publication_event` (run, previous run, time, actor = the calling login role), added by migration 0009 with a re-created `ops.publish`. The history can be rebuilt from the events alone, while `ops.publication` stays the set of runs ever published. A lost compare-and-swap records nothing.
    - **Concurrency:** the compare-and-swap is tested under concurrency. A holds its publish uncommitted; B, publishing against the same base, waits on A's row lock (seen in `pg_locks` from a third connection outside any transaction). B returns false after A commits; outcomes are one win and one loss. Controls: the pointer read without `FOR UPDATE`, and the compare removed. Both give two wins.
    - **Warehouse mode:** each analytics expectation names its mode. In `fixture` mode (all earlier scenarios), any unresolved key blocks publication (R18). In `live` mode the run publishes with the unknown member and the unresolved keys visible, as the plan's live mode states. The harness and the reference replay apply the same rule. The scenario `unknown-member-live` is published with unknown regions in its cohort. Its expectations cover regions = all, `["unknown"]` and `["north"]`, and a two-day north rate of 1/4 where the mean of the daily rates is 1/6.
- KTD60. **Metric SQL and dashboard details.** Decided by implementer (autonomous), M5.
  - **SQL parameters:** each of the seven files in `booking-analytics/sql/metrics/` takes `run_id`, a half-open date range, `currency` and `regions` (NULL = all, `unknown` included).
  - **metrics.py:** `metrics.Filter` holds the inclusive UTC range the dashboard and the oracle state, and passes `date_to` + 1 day to the SQL.
  - **Cancellation rate:** a ratio of sums in SQL. An empty cohort has no rate; the dashboard shows "—" and an explanation, never 0 %.
  - **Trend series:** booking counts by UTC booking date, and fee amounts in integer minor units by UTC fee effective date. No floats.
  - **Detail table:** it leaves deleted bookings out, as the metrics do.
  - **Dashboard reads:**
    - It connects as dashboard_reader, from `SRP_DASHBOARD_READER_PASSWORD`.
    - It reads the pointer once at the top of each script run and passes that run ID to every query.
    - It caches by (host and database, run, filter, currencies), so another run or another database never reuses an entry.
  - **Pointer-move test:** `views.QUERY_LOG` records every query's run and file. `views.AFTER_FIRST_QUERY` is a test-only hook called once after the first metric query of a script run; the test moves the pointer through it.
  - **Controls:** the M5 mutation controls run in a scratch clone of HEAD (`scripts/m5_controls.sh`, `make m5-evidence`). Each control must fail at the assertion under test, and every restore is verified with `git diff --quiet`. The controls are:
    - the pointer read per query;
    - the rate as a mean of ratios;
    - the published filter removed;
    - `date_to` passed inclusive to the SQL;
    - an empty cohort shown as 0 %.
  - **Scenario:** `cancellation-cohorts` (20th scenario, 10th analytics) was added through the authoring helper, so the ratio-of-sums rule has an oracle where it differs from the mean of ratios: north 1/1 and south 0/3 give 1/4. The reference replay agrees with it.
  - **Not done:** the plan's screenshot (a supplement only) is not taken. The stack has no browser, and AppTest checks every rendered value.
  - **M5 review fixes:**
    - **Detail cap:** the detail table shows at most `metrics.DETAIL_LIMIT` (5000) rows, each carrying the full matching count, with the caption "Showing N of M bookings". With entries bounded in number (`max_entries`) and rows per entry capped, the cache is bounded in size.
    - **Reconnect:** the dashboard checks its cached connection before use (closed, broken, or a failed `SELECT 1`) and replaces it.
      - The test drops every dashboard_reader backend with `pg_terminate_backend`, which is what a PostgreSQL restart does to clients; the test runs in dev, which cannot restart the postgres container. The next script run must render.
      - Control: removing the liveness check fails it.
    - **Unknown label:** the unknown member is offered as "Unknown" in the region filter and in the table. Controls: a metric that drops `unknown`, and `label()` returning the raw value.
    - **Scratch directories:** `scripts/scratch.sh` creates scratch directories that are marked and flock-ed for the run's lifetime, and reclaims only marked, unlocked leftovers. `tests/infra/test_scratch.sh` covers kept, reclaimed and unmarked directories.
- KTD61. **The warehouse runner as built (U13, U14).** Decided by implementer (autonomous), M6.
  - **Layout:** the runner is one module, `warehouse-runner/runner/core.py` (lock, seal, stages, validation, publication, rollback, pruning), plus `cli.py` and `schedule.py`, instead of the plan's lock/manifest/stages/publish/affected/backfill/rollback/retry/prune files; the affected-set computation is the dbt models `models/runner/affected.sql` and `affected_group.sql`, and the plan's `carry_forward.sql` is the `carry_forward` macro in `macros/run.sql`. The plan's migrations 0005-0007 became 0010 (`ops.run_meta`, `ops.run_event`, `ops.stage`, `ops.tick`, the publication hold, `ops.prune_event`, `ops.seal_manifest_copy`, `published.status`) and 0011 (`published.reconciliation`), since 0005-0009 were taken by M3-M5.
  - **Records:** every runner table is append-only except the one-row `ops.publication_hold` (its history is `ops.hold_event`). A run's state is its latest `ops.run_event`; a tick that started no run is an `ops.tick` row (`skipped`, reason `lock_held` or `held`), and a tick that started one is a `ran` row naming it. Each finished stage attempt is an `ops.stage` row with start, end, attempt, the manifest hash as input hash, and the error category; a stage cut off by a crash leaves no row and the run shows `failed/abandoned`.
  - **Stages:** seal, facts (staging, history, facts, `affected`), marts (`affected_group`, marts, published views), validate, publish. Each dbt stage is one `dbt build` subprocess, so the dbt tests of R29 run inside it; the run's 10-minute wall clock is the subprocess timeout.
  - **Errors:** a psycopg error is transient by SQLSTATE (KTD10). A dbt failure only reaches the runner as text, so it is transient when the text carries a connection-loss or serialization message and semantic otherwise.
  - **Incremental and backfill builds:** a carried model computes its rows as in full mode, keeps those whose key is in `affected` for the run, and copies every other row of the base run under the new run ID. The keys are booking IDs, event IDs, natural keys, fee `load_seq`s, and `date|region|currency` for the marts; `affected_group` takes the groups of affected facts in both the base and the new run, so both old and new date and region groups are recomputed (R31, AE7). The dimension histories, rejections and unresolved keys are carried the same way or recomputed in full, which is cheap.
  - **Backfill manifest:** `ops.seal_manifest_copy` (SECURITY DEFINER, `search_path = pg_catalog, pg_temp`) gives the backfill run the published run's manifest rows and hash (AE12). A backfill skips the live freshness gate and the `no_change` comparison: it is a closed-input run over a manifest that is already published.
  - **Validation:** grains, intervals and relationships are the dbt tests of the build. In fixture mode the runner also requires `fct_booking` to equal current state for the manifest's bookings, and blocks on any unresolved key (`blocked_unresolved`, R18). Live mode publishes with the unknown member visible (KTD59).
  - **Logical output (R33):** the rows of every run-scoped `wh` table except `affected` and `affected_group`, without `run_id`, compared as sorted JSON; the equivalence evidence keeps a checksum per mode.
- KTD62. **Schedule, freshness, reconciliation and dashboard status as built (U15).** Decided by implementer (autonomous), M6.
  - **Schedule:** `runner/schedule.py` is a fixed-rate scheduler on the runner's clock and sleep. Ticks fall on period boundaries counted from UTC midnight, so 60 s ticks are minute-aligned. A tick that finds another writer on the lock records `skipped/lock_held` (`Runner.tick`). Every tick that fell due while this process's own run was still going gets its own `skipped/lock_held` row, and nothing catches up. The plan's `freshness.py` is `Runner.fresh` in `core.py`.
  - **Freshness:** a live, non-backfill run is `blocked_stale` when the newest `ingest.ledger.accepted_at` is more than `FRESHNESS_S` = 120 s older than the runner's clock. The gate is checked before the `no_change` comparison, so a stale source with no new rows records `blocked_stale`, not `no_change`. Fixture and backfill runs skip the gate and are labelled "closed input, not live".
  - **Reconciliation:** migration 0011 adds `published.reconciliation` over `ingest.late_route`. It matches events by event ID and envelope hash. The status is `reconciled` when the event is in the published run's manifest, `pending` when it is in the ledger but not yet published, and `rejected` when ingestion refused it, so a rejected event never shows as pending. Readers are `dashboard_reader`, `warehouse_runner` and `observer`.
  - **Dashboard status:** `dashboard/status.py` reads `published.status` once per script run, in place of the pointer read. Its status line shows the run ID, the input label, the source cutoff and the input age in seconds. When newer runs did not publish, it adds the latest one's state and category. It also adds an active publication hold and its reason.
- KTD63. **The impl-dc2 working-tree drafts were reverted, and the run lock keeps its single-writer design.** Decided by implementer (autonomous), M6. After the slot handover, nine uncommitted draft diffs from impl-dc2 were reviewed, and their diffs were kept locally (raw evidence is untracked) under `docs/evidence/raw/m6/dc2-drafts/`. All nine were reverted: they referenced a migration that was never written (`0012`, with `ops.lock_pointer` and `ops.require_writer_lock`), changed the committed migration 0010 in place, and had no passing run behind them. The drafts also contained a `checked` state, publication on the lock connection, rollback and prune taking the pointer row lock, freshness read inside the seal snapshot, validation tolerating newer revisions, prune protection for young unpublished runs, and a weak live-mode equivalence assertion. The ideas still needed come back as tested work: the build-only `checked` mode (KTD64) and the live-mode equivalence case. The live-mode case is `test_live_mode_equivalence_with_an_unresolved_fee_and_a_staged_reversal`. Its base is checked exactly: lv-F1 is accepted and its booking is unresolved, and lv-R1 is staged. Its decisions after the next batch are checked exactly: lv-R2 is rejected `over_reversal`. Its control dropped reversal grouping from `affected.sql`. That control was retired in KTD69, once the reversal-of-a-new-entry clause made grouping redundant for decisions. rev-dc's note that "the run lock serializes build and publish" holds as built. `Runner.run` holds the session advisory lock from seal through publish, and `rollback` and `prune` take the same lock. A publication by anything outside the lock still goes through the `ops.publish` compare-and-swap, which ends it `superseded`. The lock is therefore not also enforced inside the database.
- KTD64. **Check runs and the replay record's mart check (U15, R11).** Decided by implementer (autonomous), M6.
  - **Check runs:** `Runner.check` takes the writer lock and makes a full build with `publish=False`. The run seals, builds facts and marts, validates, and ends in the new state `checked` (migration 0012 widens the `ops.run_event` state check; 0010 is not edited). It has no publish stage. It skips the freshness gate and the `no_change` comparison, because both gate only publication. A held publication does not stop it. `published.status` does not list a `checked` run as blocked.
  - **Logical output:** `core.logical_output` and `core.checksum` define R33's logical output once (KTD61). The runner tests and the replay check both use them.
  - **Mart baseline:** `recovery_steps.py replay-record` first publishes a live full run over the ledger as it stands (the stream is live input, so unknown members are allowed). It records that run's ID, manifest hash and per-table logical checksums as `expected_boundary.marts`.
  - **Mart check:** `replay-verify` runs a check run after the ledger and state checks. It fails when the check run's manifest is not the baseline's, or when any table's logical rows differ from the recorded checksum or from the rows still published under the baseline run. The record is `completed` only when the ledger, state and mart checks all pass. A record with no mart baseline is never complete.
  - **Tests:** `tests/runner/test_check.py` plants three errors: an altered published row, an altered recorded checksum, and a moved manifest. The ledger-branch tests in `tests/db/test_recovery_checks.py` stub the mart check.
- KTD65. **The runner's service, make targets and the live scheduled run (U15).** Decided by implementer (autonomous), M6.
  - **Compose service:** the `warehouse-runner` service runs `python -m runner.cli schedule --input live` against `SRP_DBNAME` (default `booking`). It mounts only `warehouse-runner/` and `booking-analytics/dbt/`, both read-only (KTD58), and holds only its own password. `HOME=/tmp` and the per-run temporary target and log paths let dbt run on read-only mounts. `schedule --ticks N` bounds a run, and without it the schedule runs forever. The committed CLI called `Scheduler.forever()`, which did not exist; `tests/runner/test_schedule.py` now drives the CLI's schedule path.
  - **Make targets:** `make warehouse-run [INPUT=fixture|live]` and `make warehouse-backfill FROM=… TO=…` run one-off `warehouse-runner` containers under `run_exclusive` against the running stack. They wait up to 120 s for the writer lock, then record a skip (exit 3).
  - **Live scheduled run:** `make scenario SCENARIO=scheduled` streams 200 generated events (seed 7) through Flink and starts the service's schedule for six ticks on the scenario database. The remaining 200 events are produced once the first tick has sealed. Five rules decide the run:
    1. Six minute-aligned ticks, 60 s apart.
    2. Skips only for `lock_held`.
    3. The first tick publishes a full run, and a later tick publishes an incremental run.
    4. The last tick is `blocked_stale`, and nothing other than `blocked_stale` or a skip follows the first `blocked_stale`.
    5. The pointer is the last published run and its manifest holds all 400 events. The status view shows the run as live and blocked, with an input age past 120 s.

    `recovery_steps.judge_schedule` is a pure function, and `tests/db/test_schedule_check.py` breaks each rule on its own. The runner container runs beside the producer and stays inside the dev allowance that `run_exclusive` counts.
- KTD66. **M6 simplify decisions and a known growth limit.** Decided by implementer (autonomous), M6 ce-simplify-code.
  - **Applied:**
    - `core.pointer`, `core.running_runs`, `core.run_tables` and `Runner.record_stage` each replace repeated SQL. `logical_output` uses `run_tables`.
    - The run-ID kind is written as plain branches.
    - The dashboard's status import is moved to module level.
    - Migration 0013 indexes `ops.run_event (run_id, event_id DESC)`, which the latest-state reads use.
    - The CLI's start-up abandon step takes the lock only if it is free at once (`acquire()`), instead of waiting up to 120 s and then waiting again for the command. While another writer holds the lock, its runs cannot be called abandoned, so nothing is lost by skipping the step.
  - **Not applied:**
    - A shared lock context manager for tick, one-shot, check, rollback and prune: their skip and error behaviour differs, and the lock logic is a safety check.
    - A dbt `group_key` macro: the six key expressions are covered by the equivalence evidence and stay as written.
    - Streaming `logical_output`: replay and evidence sizes are small.
    - Moving `metrics.published_run`: the M5 metric tests use it.
    - `recovery_steps.FRESHNESS_S` stays a copy, because the producer container cannot import the runner. A test pins it equal to `core.FRESHNESS_S`.
    - `scripts/m5_controls.sh` keeps its own copy of the control machinery that `scripts/controls.sh` now holds, since the M5 evidence was produced with it.
  - **Manifest growth (decided by the team lead after the M6 review; implemented as KTD68):** idle ticks no longer seal a manifest. The idle pre-check records a stale or unchanged tick on `ops.tick`, unsealed. The residual growth is one manifest per real run (a run whose inputs changed, or a rebuild, backfill or check), that is real runs × (ledger + dimension + fee rows). Nothing is deleted, so BLOCKERS 4 holds.
- KTD67. **M6 review follow-ups: the dbt work directory, run_id indexes, and the manifest growth decision.** Decided by implementer (autonomous), M6, after the forwarded reuse, quality and efficiency findings.
  - **Work directory:** `dbt()` used to make a new temporary directory per call and never removed it, about 2,900 a day on a 60-second schedule. `Runner.work_space` now gives each run one directory, removed when the run ends, failed runs included. A caller's `work_dir` is used and kept.
  - **run_id indexes:** the run-scoped materialization creates an index on `run_id` once per table. A table holds every retained generation, and the delete, `this_run()` and the base-run copy of `carry_forward` all select by run. Migration 0013 already indexes the latest-state reads of `ops.run_event`. The `DISTINCT ON` queries are kept, since the index serves them.
  - **Behaviour-preserving follow-ups:**
    - `core.dsn` is the one place the runner's connection string is built, for the CLI, `recovery_steps` and the tests.
    - `core.manifest_hash` replaces three copies of its query.
    - The `checksum` test wrapper is gone, and the module-level import moved.
    - The `metrics.py` docstring names `dashboard/status.py` as the dashboard's pointer read.
  - **Deferred, with reasons:**
    - Hashing `logical_output` incrementally: it runs only for the replay check and the tests, over small runs.
    - Passing the connection and base into `run()` to save a connection and a pointer read per tick: the separate read is cheap and keeps `run()` self-contained.
    - A lock context manager: the lock logic is a safety check, and the call sites' skip and raise behaviour differs (KTD66).
    - A `group_key` dbt macro: equivalence evidence covers the expressions as written.
    - `new_run_id` using the runner's clock: run IDs are labels, and the time in them is informational.
  - **"connection already closed" is transient:** a timing rerun at `f14252d` failed once in 20, and once in 14 when reproduced. dbt reused a connection the server had terminated between statements and reported psycopg2's `connection already closed`. The runner classified that text as semantic, so the run failed instead of retrying. `core.classify_text` now treats it as transient, with a test built from the observed message and a control. The retry test now prints its stage rows when it fails. Its killer thread stops when teardown drops the database, instead of raising.
  - **Manifest growth: superseded.** This bullet first decided to keep sealing every tick and to leave the bound to the user. The team lead decided instead on the idle pre-check (KTD68), which drops no record and deletes nothing.
- KTD68. **The idle pre-check and the manifest superset check.** Decided by the team lead after the M6 review (KTD66's open item); design constraints from rev-dc; built by implementer, M6.
  - **Pre-check:** a run that would publish and is not a backfill is pre-checked before it seals. That covers scheduled ticks and `make warehouse-run`, but not rebuilds for the no-change part. The check runs under the writer lock, after the tick's hold check. In one REPEATABLE READ snapshot it reads the newest accepted event and the ledger, dimension and fee counts, plus the published base run's recorded counts. In live mode a stale source (no event accepted in 120 s) is `blocked_stale` first, even when new dimension or fee rows arrived. Otherwise, counts equal to the base's (not for a rebuild) are `no_change`.
  - **Unsealed record:** either outcome is the tick's one record, on `ops.tick` with outcome `no_change` or `blocked_stale`, the base it compared with and a detail. It leaves no `ops.run`, manifest, `run_event` or dbt call. The call returns `(None, state)`. A one-shot run records its outcome the same way, at its start time.
  - **Bypass:** rebuilds still face the freshness gate but skip the count comparison. Backfill and check runs skip both, as before (KTD61, KTD64).
  - **Why equal counts mean an equal manifest:** `ingest.ledger`, `source.dimension_revision` and `source.fee_entry` are append-only (triggers since 0002/0003), and a manifest is all of their rows. P3 adds a check: after sealing, `Runner.missing_base_rows` requires each run's manifest to contain its base's, table by table (EXCEPT). A run whose manifest lost a base row fails `failed/contract` before building. The old post-seal hash comparison could no longer be reached and is removed.
  - **Records:**
    - Migration 0014 widens `ops.tick`. The outcome is `ran`, `skipped`, `no_change` or `blocked_stale`; `run_id` is set exactly for `ran`; `no_change` names its base. The new columns are `base_run_id` and `detail`, with a partial index for the status view.
    - `published.status` now takes the newest blocked outcome from either sealed runs or unsealed ticks, with `last_run_id` NULL for a tick. The dashboard line reads "last tick: …".
    - The schedule judge requires every tick that ran to have published, and the sealed-run count to equal the ran ticks: an idle tick that sealed fails it.
  - **Growth:** one manifest per real run (KTD66).
- KTD69. **M6 review fixes (rev-dc P2s).** Decided by implementer (autonomous), M6 review round.
  - **Reversal chain:** the incremental affected set also takes every fee entry whose `reversed_entry_id` is a new entry. In the Z→Y→X chain, Z's fee group is Y, so when Y arrives Z was copied as staged, although its parent is now a reversal (`reversal_mismatch`). Covered by `test_a_reversal_of_a_newly_arrived_reversal_is_recomputed`, with a control. One level is enough: a reversal's decision depends only on its direct parent and on the other reversals of that parent, which share its group. With this clause, grouping by parent (`fee_group`) no longer changes any decision. The new clause recomputes a staged reversal whose parent arrives. An entry already in the base keeps its decision when new entries join its group, because new entries come later in commit order and decisions are taken in commit order. The grouping clause stays as a margin. Its control (`reversal-not-grouped`, KTD63) was retired, because no test can fail on it now; the chain control covers the new clause.
  - **Prune rules:** `Runner.protection` names the first rule that keeps a run, and the refusal is "refusing to prune: <rule>". The rules are:
    - the published generation;
    - a running run;
    - the mart baseline of an unfinished replay (`ops.replay.outcome` IS NULL);
    - the base of any run (narrowed in KTD71 to the published generation's base and a running run's base);
    - one of the `keep` most recently published;
    - one published in the last 15 minutes, by the runner's clock.

    Each rule has a refusal test and a control.
  - **NULL-safe carry-forward:** `carry_forward` matches keys with `EXISTS … IS NOT DISTINCT FROM` instead of `IN` and `NOT IN`. A mart group with a NULL region has a NULL key, which `IN` dropped from both sides. A NULL key cannot pass a build's own `not_null` tests on `property_region`, so `test_a_null_key_group_of_the_base_is_carried_unchanged` plants one. Its base is published from a variant whose 2026-09-02 group (booking NB2) has a NULL region. The next batch touches only NB1's 2026-09-01 group, so the NULL group is unaffected. The incremental run must copy that row unchanged (`NOT IN` dropped it), and its other groups must equal a full rebuild's. It has a control. The keys column is `affected_key`, so it cannot capture a model column named `key`.
- KTD70. **Required dimension attributes are validated at load.** Decided by the team lead (M7 carried item, rev-dc P2 on a poison dimension payload). Before this, a property revision without `region` entered source. The build's `not_null` tests then failed every later run, including incremental runs over unrelated changes, until someone appended a corrected revision.
  - **Contract:** `contracts/dimension-attributes.json` lists each dimension's required attributes (customer `segment`, property `region`).
  - **Loader:** it rejects a revision whose required attribute is missing, null, not a string or empty. The rejection goes into the new `source.dimension_rejection` with reason `dimension_missing_attribute` (a new `source` reason set in `contracts/reason-codes.json`). It keeps the dimension, key, revision and content hash, never the attributes, so no payload value is copied. An identical re-load is a no-op, and `append_source` returns the call's rejections.
  - **Database:** migration 0015 adds the same rule as a CHECK on `source.dimension_revision`, so a direct insert is refused too. A fixture test requires every fixture revision to carry its attributes, so the independent oracle never meets a rejected revision.
  - **Fee conflicts are different:** they still enter source and are decided in the build, in commit order. A missing attribute has no order-dependent meaning.
- KTD71. **Pruning protects only live bases.** Decided by the team lead (M7 carried item, rev-dc P3). KTD69's rule "never prune any run's base" kept every generation of an incremental chain forever. A run's base is now protected only when it is the published generation's base, or the base of a running run. The other rules stay: the published generation, a running run, an unfinished replay's mart baseline, the `keep` most recent, and anything published in the last 15 minutes. This is a narrowing of the plan's text ("is any run's base"). It is recorded here because a finished run never reads its base again. A rollback target is a published generation that the `keep` and 15-minute rules cover, and the replay's baseline has its own rule. `test_an_old_generation_of_a_finished_incremental_chain_can_be_pruned` prunes A and B of A ← B ← C ← D and refuses C. It also refuses B while C is running. Two controls cover the two base rules.
- KTD72. **Operations view, SLO sampler and live runs as built (U16, U17).** Decided by implementer (autonomous), M7.
  - **Shared freshness definition:** migration 0016 adds `published.freshness`, which the sampler and the dashboard status both read:
    - source newest is the max `emitted_at` of the accepted ledger;
    - analytical newest is the max `emitted_at` of the published run's manifest.

    `published.status` gains `input_cutoff` (the analytical newest), and the dashboard's input age uses it in place of the seal time. A rebuild of old input therefore never looks fresh, as the doc's measurement protocol requires; before, a rebuild moved the seal time.
  - **Samples and windows:** each sample is a row of `ops.slo_sample` with the scheduled and actual times and the raw inputs, so every result can be recomputed. A window is frozen in `ops.slo_window` (definition plus SHA-256) before its first sample. Windows are JSON under `quality/windows/`, not `scenarios/reference-30min.yaml`, because the warehouse-runner container mounts only `quality/` (KTD58) and the repo's scenarios are JSON (KTD32).
  - **Evaluator:** a sample is bad when it is missing or more than 30 s late (missed), when there is no input (empty), or when it is older than its threshold (stale). The objective is good × 30 ≥ counted × 29. Declared exclusions are not counted. A declared injected pause is counted. A rolling alert is raised when 2 of the last 5 counted samples are bad. Completeness checks the producer manifest's event IDs against the ledger at batch closure plus 60 s. Uniqueness counts duplicate (booking, version) ledger keys and duplicate booking facts. Referential integrity counts unresolved keys and fee facts without a booking fact. The checks are named SQL in `quality/indicators.sql`.
  - **Exit codes:** the evaluator exits 3 when an objective fails (reported as observed) and 1 only on an error.
  - **Service:** the warehouse-runner container runs `runner.service`, which supervises two processes: the schedule (metrics on 9101) and the sampler (9102). When either exits, the container exits with that process's status. It mounts `quality/` read-only.
  - **Runner gauges:** `srp_runner_ticks_total{outcome}`, `srp_runner_last_outcome`, `srp_reconciliation_pending` and `srp_published_input_age_seconds`, refreshed from SQL after every tick. The sampler gauges are `srp_freshness_seconds`, `srp_slo_good_ratio`, `srp_slo_alerting` and `srp_slo_missed_samples`.
  - **Dashboard:** the Grafana dashboard is rendered by `scripts/render_dashboard.py` (drift test), with the datasource UID pinned.
  - **Live runs:** `scripts/live_run.sh` drives both live runs in the m7 combination, peaking at 2.90 CPUs and 4928 MiB. It streams generated events in real time (`producer.produce --live`, 5 events/s, with an optional declared pause) into the booking database and loads the generator's dimensions first. The probe runs `scripts/check_monitoring.py`, which checks that every target is up and that every panel query returns a series through Grafana's query API. The probe mounts only that script and holds no password.
- KTD73. **Query experiment, release commands and the failed-run retention rule (U18, U19).** Decided by implementer (autonomous), M7.
  - **Benchmark dataset:** `database/experiments/benchmark.json` (JSON, KTD32, next to the change it measures and outside `scenarios/`, which holds only stream scenarios) fixes seed 41, 500,000 events, the generator's dimensions and its fee entries. Half the created bookings get an earned fee, and a fifth of those a partial reversal; every entry matches its booking. The dataset SHA-256 is hashed item by item over the canonical bytes. `scripts/benchmark_query.py` refuses to report when the hash differs. The generator's update step used to pick a booking from `sorted(versions)`, which is quadratic and took 43 minutes for 500,000 events. It now picks from a list kept in creation order, which is the same order for its zero-padded IDs. `tests/python/test_producer.py` shows the output is byte-identical to the original algorithm.
  - **Benchmark procedure:** it loads the dataset through the loader's own apply path, 1,000 events per transaction with a savepoint each, into a database of its own (prefix `srp_bench_`, dropped only by its marker). It builds and publishes the dataset with the runner in fixture mode, with the run wall clock raised to 1 hour for this one build. The scheduled runner's 10 minutes abandoned the 500,000-event full build. The experiment records the build's stage timings, and a run that does not publish stops it with its stages and state. It then runs `detail.sql` (the filtered booking query) and `daily_trend_fee.sql` (the fee trend) unchanged, with fixed parameters. Each query gets 5 first runs on fresh connections ("cold") and 20 runs on one connection ("warm"), before and after `database/experiments/benchmark_index.sql`. That one index, `wh.fct_booking (run_id, currency, booked_at)`, is applied only by the experiment and never by migrate.
  - **Recorded per phase:** EXPLAIN ANALYZE with buffers, table and index sizes, result checksums (which must be identical) and the host load average. Shared buffers and the OS cache are not cleared, since that needs a restart or host privileges; this is stated as a limitation. The report states observations only.
  - **Release commands:**
    - `make demo` builds, then runs `scripts/demo.sh` on the interactive stack and returns at a published generation.
    - `make verify` stops the interactive stack without removing volumes, then runs `ci`, `analytics-oracle`, `scenarios-evidence` and the scheduled scenario in their own run projects.
    - `make analytics-demo` publishes one fixture scenario into the interactive stack and starts the dashboard.
    - `make dbt-build` and `make test-dashboard` (named in the verification table) are `analytics-oracle` and the dashboard AppTests.
  - **The fee fact's booking check:** the experiment's first build found the cause of its slowness. `fct_booking_fee` computed `booking_resolved` with an `EXISTS` in the select list. PostgreSQL runs that as a subplan that scans every booking fact of the run for each fee, about 180,000 × 300,000 row visits. It is now a left join to the run's booking IDs; `fct_booking` has one row per booking, so the result is identical.
  - **Clean clone:** `make clean-clone-check` (`scripts/clean_clone.sh`) clones HEAD into a marked scratch directory and runs `make demo` there under a compose project of its own. It asserts every service is healthy and a generation is published, removes that project, then runs `make verify` in the clone and keeps the clone's raw evidence.
  - **Generated documents:** `docs/decisions/0002-autonomous-decisions.md` is generated from this plan's KTD lines. `docs/evidence/release-checklist.md` maps every requirement, requirement-doc step and test-matrix row to evidence; a test enforces the four statuses and that every linked file exists.
  - **Failed runs are kept:** pruning now also refuses a failed run younger than 7 days (`FAILED_KEEP_DAYS`), the plan's retention decision ("keep failed runs for at least 7 days"), which no rule enforced until now.
- KTD74. **M7 simplify decisions.** Decided by implementer (autonomous), M7 ce-simplify-code (three reviewers, findings in files).
  - **Applied:**
    - `scripts/lib_flink.sh` holds the one copy of the job submission for `live_run.sh` and `demo.sh`. Its setting reader fails on a missing key, where the copies passed an empty value to Flink. `scenario.sh` keeps its own copy, since the M2 and M3 evidence was produced with it.
    - The reference pause is declared once, in `quality/windows/reference-30min.json`, and `live_run.sh` reads it.
    - The evaluator returns each indicator's rolling-alert state and takes a `first_slot`, so the sampler no longer re-derives either. A window without `rolling_alert` no longer raises in the sampler.
    - After a stall, the sampler jumps straight to the next slot still due.
    - Unchecked `$(id -g)` inside `export` is fixed; the live-run constants are named; live and demo raw evidence goes under `raw/m7/`.
    - Migration 0017 indexes `ingest.ledger (emitted_at DESC)` and rewrites `published.freshness` to walk that index from the newest event. The source newest is the first entry, and the analytical newest is the first entry in the published manifest. `published.status` reads only that expression, without the ledger count. The view had scanned the whole ledger every minute and on every dashboard load.
    - After the benchmark, which held the slot: a shared latest-state helper in core, a single reason constant in the loader, `metrics.tick_hook`, named service processes, and a test that `metrics.OUTCOMES` covers every outcome a tick can return.
  - **Not applied:**
    - One connection per process instead of one per minute: about 2,900 connects a day is negligible here.
    - Batching the Grafana queries: the check runs once per run.
    - A shared render-check helper: two call sites.
    - Reading the generator's attribute names from the contract: the fixture test already pins every revision against it.
    - Merging the evaluator's top-level `missed` into `bad`: the renderer and gauges read it.
    - Prefetching per prune pass: prune is an operator command.
- KTD75. **The manifest hash is computed in bounded memory (v2).** Decided by implementer (autonomous), M7, after the first query-experiment run.
  - **The failure:** sealing the 500,000-event dataset killed the PostgreSQL backend, and the server went into recovery. `ops.seal_manifest` (0007) built one string of every manifest line and its copies, tens of MB, inside the 384 MiB container. A stack that runs for days would reach the same size.
  - **The fix:** migration 0018 replaces the hash with v2.
    - Each part (ledger, dimensions, fees) is the newline-joined SHA-256 digests of consecutive chunks of up to 10,000 of its sorted lines.
    - Each part is streamed by a PL/pgSQL loop that holds one chunk.
    - The manifest hash is SHA-256 of the three parts joined by "--" lines, as before.
  - **What stays the same:** manifest content, sort order and the empty-input hash. Run hashes are only ever compared with runs sealed by the same definition: retries, the backfill copy, the check run, the replay baseline and the equivalence runs.
  - **The helpers:** `ops.manifest_part`, `ops.manifest_stream_part` and `ops.manifest_digest(chunk)` are not executable by any login role. `seal_manifest` keeps its checks, its path (`pg_catalog, pg_temp`) and its inserts.
  - **Test:** `tests/db/test_manifest.py` recomputes v2 in Python, and compares at chunk size 2 across a partial chunk, an exact multiple and several chunks. Where the stream flushes a chunk bounds memory but cannot change the output, because `manifest_part` chunks whatever it is given. So the M7 control mutates the chunk's line separator, which the independent recomputation catches. A mutation of the flush point would survive, and was rejected as a control for that reason.
- KTD76. **Release-review fixes (rev-dc P2s and P3s).** Decided by implementer (autonomous), release review.
  - **Clean-clone teardown:** `scripts/lib_teardown.sh` stops every container labelled with the clone's compose project before `down -v --remove-orphans`, including the demo producer's one-off `run -d`, whose running container had kept the project network alive. It then fails if any container, network or volume of the project remains. A shim-docker test covers both branches, with a control. The networks leaked by earlier runs were confirmed as this track's (labels, no containers) and removed.
  - **Declared pause:** the evaluator honours the declared injected pause. Its interval comes from an explicit `from`, or from the producer manifest's start plus the pause's event index at 5 events/s. Every slot scheduled inside it counts bad (`paused`), whatever its age. A pause without a manifest to place it is refused. `quality.evaluator --recompute` recomputes the freshness results from a saved report's own samples, keeping its data checks. The reference-run evidence was corrected that way from its raw files: analytical freshness is 29/30.
  - **Open-ended windows:** they are evaluated up to their highest recorded slot, so a gap or a missed slot before it is charged.
  - **Benchmark p90:** it uses the inclusive quantile method, one `summarize()` shared by the experiment and the renderer, which now recomputes every statistic from the raw `timings_ms`. With five cold runs the exclusive default had put p90 past the maximum. A test keeps min ≤ median ≤ p90 ≤ max. The limitation now says the plans and buffer counts were measured warm.
  - **Release checklist test:** it is two-sided over R1-R42, S1-S8, T1-T15 and X1-X5, rejecting missing and extra IDs. It requires S8 and X2-X5 to stay pending and X1 to have passed.
  - **Decisions index:** the test requires exactly KTD1 to KTD76.
  - **Loader:** a revision without an `attributes` object is rejected with `dimension_missing_attribute` instead of raising.
- KTD77. **v0.1.1: the booking contract under the data contracts toolkit.** Decided by the DC implementer (autonomous), on branch `feat/v0.1.1-contracts` from `master` (team lead: never committed to `master`, no tag).
  - **The toolkit is the vendored wheel**, `vendor/data_contracts_toolkit-0.1.0-py3-none-any.whl`, built reproducibly by data-contracts-toolkit (its KTD11, KTD41; SHA-256 `9abb3144b0a1e5036a147f633fbfebc5e21d432353ef32811c5da03e2bc102e8`). `requirements-contracts.in` names it by path, and `make lock` compiles `requirements-contracts.lock` constrained by `requirements.lock`, so the shared packages keep their pins and the wheel is pinned by its hash. Only the dev image installs it, with `--require-hashes`; the runtime services' images are unchanged. No toolkit source is copied into this repository.
  - **The contract.** `contracts/booking-event.contract.yaml` wraps `contracts/booking-envelope/v1.schema.json` value for value (a test checks this). Its quality indicators are this repository's checks (`contracts/quality-indicators.yaml`), and its samples are two valid envelopes (`contracts/contract-samples/`), stored as `.yaml` (JSON text) because `scripts/fixture_hash.py` hashes every JSON file under `contracts/` into the stream fixture manifest, which must stay unchanged. `contracts/booking-event.baseline.contract.yaml` is the released contract that every change is compared against, old producer to new consumer; it changes only on a release.
  - **The CI step.** `make contract-check` (in `make ci`) runs `scripts/contract_gate.sh`, the toolkit's consumer script (examples/ci-consumer/contract-gate.sh), in dev: validate, check-samples and compatibility from the baseline. Each result is gated with the command's exit code, its operation and its input hashes. Any decision but valid or compatible fails the target, and so `make ci`. `CONTRACT=` and `CONTRACT_BASELINE=` choose other files.
  - **Examples.** `contracts/examples/compatible/` adds an optional `channel` to the closed object, and passes. `contracts/examples/breaking/` adds `channel` as required (`required_added`), and blocks: `make contract-check CONTRACT=contracts/examples/breaking/booking-event.contract.yaml` exits nonzero.
  - **Tests and controls.** `tests/python/test_data_contract.py` runs in test-py (the plan named a shell test; pytest runs in dev, where the wheel is installed). It checks the lock pins the vendored wheel's hash, that the installed modules are the wheel's byte for byte, that a changed wheel is refused by the hash, the contract against the schema, and the CI step on the contract and both examples. `make v011-controls` runs four mutation controls in a scratch clone.
- KTD33 (renumbered from a duplicate KTD28). **Nested `run_exclusive.sh` calls run under the outer lock.** Decided by implementer (autonomous), M0 review fixes; hardened after the M1 review. The outer call exports `RUN_EXCLUSIVE_HOLDER`. An inner call whose inherited fd 9 is the lock file runs `flock -n 9` on it, which succeeds only because that open file description already holds the lock; with any other fd 9, or none, it opens the lock file and takes the lock normally, so neither the variable nor an fd on the lock file alone can bypass it. That is what lets `make ci` run `check-compose` and `test-py` as exclusive steps of one exclusive run. The dev-running and budget checks still apply to inner calls.
- KTD34 (renumbered from a duplicate KTD29). **One facts directory per `make` run.** Decided by implementer (autonomous), M0 review fixes. The `facts` target collects only when `$(FACTS)` does not exist yet, so targets in the same run (`make ci`) share one snapshot. `docker_facts.sh` still refuses to overwrite an existing directory.

### High-Level Technical Design

Component and data flow:

```mermaid
flowchart TB
  P[producer: seeded scenarios] -->|booking-events, 3 partitions| K[(Kafka KRaft)]
  K --> V[Flink: validate + hash]
  V -->|valid + invalid| S[ledger sink: 1 txn per event]
  V -->|valid| W[1-min windows, wm 10 s, lateness 30 s]
  W -->|on time| WP[(ingest.window_provisional)]
  W -->|late side output| LR[(ingest.late_route)]
  S -->|ingest function| PG[(ingest: ledger, current, rejections, attempts)]
  L[fixture loader] -->|same ingest function| PG
  L --> SRC[(source: dimension revisions, fee entries)]
  PG --> R[warehouse runner]
  SRC --> R
  R -->|seal manifest, dbt build run_id| WH[(wh: run-scoped outputs)]
  WH -->|checks pass, CAS pointer| PUB[(published views)]
  PUB --> D[Streamlit dashboard]
  V -.metrics.-> PR[Prometheus]
  R -.metrics.-> PR
  PR --> G[Grafana]
```

Ingestion decision (owned by KTD3 and KTD5; outcome codes per R42):

```mermaid
flowchart TB
  A[validated envelope] --> E{event_id in ledger?}
  E -->|same envelope_hash| N1[no-op retry, attempt logged]
  E -->|different hash| X1[reject event_id_conflict]
  E -->|no| R{booking_id, version in ledger?}
  R -->|yes, same business_hash| X2[reject revision_duplicate]
  R -->|yes, different| X3[reject revision_conflict]
  R -->|no| D{current state deleted?}
  D -->|yes, greater version| X4[reject restore_after_delete]
  D -->|yes, lower version| L1[ledger insert, state unchanged]
  D -->|no| G{greater than current or no row?}
  G -->|yes| L2[ledger insert + state upsert, one txn]
  G -->|no| L1
```

Warehouse run lifecycle (owned by KTD10):

```mermaid
stateDiagram-v2
  [*] --> skipped: lock held or publication hold
  [*] --> capturing: lock acquired
  capturing --> blocked_stale: live freshness gate
  capturing --> no_change: manifest equals base, source fresh
  capturing --> building: manifest sealed
  building --> building: transient error, attempt <= 3
  building --> failed: contract / semantic / attempts exhausted
  building --> validating
  validating --> blocked_unresolved: unresolved keys in closed input
  validating --> publishing
  publishing --> published: pointer == base, swap
  publishing --> superseded: pointer moved
  building --> abandoned: process crash
  abandoned --> failed: marked on runner start
  published --> rolled_back: operator rollback, sets hold
```

Booking current state by revision (KTD5, AE1, AE3, AE11): the first accepted revision creates the row in the state its type implies; a greater revision moves `confirmed` and `cancelled` freely between each other or to `deleted`; `deleted` is terminal, a greater revision is rejected and a lower one is ledger-only.

### Output Structure

```text
streaming-reference-platform/
  Dockerfile                      dev, python-runtime and flink-job targets
  compose.yaml
  Makefile
  README.md
  contracts/                      envelope schema v1, reason codes, vectors
  producer/                       seeded producer, scenario runner, generator
  flink/                          Maven project: job, sink, windows, tests
  database/migrations/            ordered SQL files
  database/migrate.py
  loader/                         fixture loader (same ingest function)
  scenarios/                      scenario YAML and config/ (watermark, lateness, partitions)
  booking-analytics/
    dbt/                          sources, staging, history, facts, marts, tests
    sql/metrics/                  parameterised metric queries
    dashboard/                    Streamlit app
    fixtures/                     dimension/fee inputs, currencies, expected/
  warehouse-runner/               runner, manifest, publication, backfill
  quality/                        SLO sampler and evaluator
  monitoring/                     prometheus.yml, grafana provisioning and dashboards
  scripts/                        docker_facts.sh, check_compose.py, run_exclusive.sh, scenario.sh, evidence helpers
  tests/                          python unit, integration and scenario suites
  docs/decisions/ docs/evidence/ docs/runbooks/ docs/plans/
```

### Assumptions

These were inferred without user confirmation (the user was unreachable) and stay labelled until reviewed:

- A fixed partition count of 3 and source parallelism 1 are enough to exercise partitioning and reordering while keeping late classification deterministic; crash scenarios assert ledger and state only, because watermarks are not checkpointed.
- Dimension revisions and fee entries enter through the loader (append-only), including during the 30-minute run, where the scenario config declares when they are appended.
- Live-mode runs publish with a visible unresolved count and unknown members; only fixture and backfill runs block on unresolved keys.
- A generation is never pruned while it was published in the last 15 minutes, is any run's base, or is referenced by a non-terminal run or replay.
- Freshness sampling runs in its own process; a sample more than 30 s late or missing counts as bad, and an empty or rejection-only ledger counts as bad. The observation window and exclusions are written to a config file whose hash is saved before the first sample.
- Completeness is evaluated once at producer-manifest closure plus 60 s; identities the fixture declares invalid, conflicting or restore attempts are not eligible; late identities stay eligible.
- Late reconciliation status is a derived view: `reconciled` when the published manifest contains the event, `rejected` when a matching rejection exists, otherwise `pending`.
- A replay record is created only by the operator scenario command; an automatic checkpoint restart is recorded as a recovery event, not a replay.
- Resident memory of each service under the demo load fits its limit; U1 measures and records actual usage, and a breach is a blocker, not a silent cap increase.

### Alternative Approaches Considered

- **Per-run PostgreSQL schemas instead of `run_id`-keyed tables (KTD9).** Rejected: published views could not span schemas without dynamic SQL, and the doc requires `run_id` on every versioned output.
- **Flink two-phase-commit (XA) sink instead of idempotent per-event transactions (KTD3, KTD5).** Rejected: it needs `max_prepared_transactions` and a committer, and still would not cover the loader path or state expiry.
- **Flink MiniCluster in one container instead of JobManager plus TaskManager (KTD2).** Rejected: it saves about 0.5 GB but cannot show a TaskManager crash recovering under a live JobManager, which is the core recovery scenario.
- **Redpanda instead of Kafka.** Rejected in the Product Contract Key Decisions; the measured broker footprint in U1 is the evidence that would reopen it.
- **An orchestrator (Airflow, Dagster) for warehouse runs.** Rejected by the doc's non-goals and by the budget.
- **Testcontainers for integration tests (KTD13).** Rejected: it needs the Docker socket, which the workspace forbids.

### Risks

| Risk | Mitigation |
|---|---|
| Flink memory floors exceed the per-service limits | U1 starts the job at the planned sizes and records RSS; adjust within the 5 GB total or log a blocker |
| JobManager restart without HA starts fresh | Accepted (KTD7): the job re-reads from committed offsets and idempotent ingestion converges; U8 tests a JobManager restart |
| Provisional windows regress after a TaskManager restore (purged windows reopen with partial counts) | Accepted: windows are labelled provisional; evidence and Grafana never present window counts as reconciled after a recovery |
| Java and Python disagree on canonical hashes | KTD4 shared vectors, including number, Unicode and timestamp edge cases, run in both suites |
| Retries hide deadlocks or lock-order bugs in the runner | Deterministic lock-holder tests and attempt counts per round, as in the JH lock-order learning |
| Two runners on the shared stack corrupt evidence | KTD13 host-side exclusive wrapper and file-redirected output |
| Other tracks load the host and distort timings | Benchmarks record host load and repeat runs; timings are reported as distributions, not as single values |

---

## Implementation Units

| U-ID | Title | Key files | Depends on |
|---|---|---|---|
| U1 | Container toolchain and compose stack | `Dockerfile`, `compose.yaml`, `scripts/check_compose.py` | none |
| U2 | Repo skeleton, Makefile and evidence tooling | `Makefile`, `scripts/run_exclusive.sh`, `scripts/scenario.sh`, `scripts/evidence.py` | U1 |
| U3 | Envelope contract, reason codes and hash vectors | `contracts/`, `flink/.../Canonical*`, `producer/canonical.py` | U2 |
| U4 | Scenario fixtures and independent oracle | `scenarios/`, `booking-analytics/fixtures/` | U3 |
| U5 | Database schemas, roles and ingestion function | `database/migrations/`, `database/migrate.py` | U2, U3 |
| U6 | Producer and fixture loader | `producer/`, `loader/` | U4, U5 |
| U7 | Flink job: validation, ledger sink, windows, late route | `flink/` | U5, U6 |
| U8 | Checkpoint recovery, crash, outage and replay | `flink/`, `scenarios/`, `tests/scenarios/` | U7 |
| U9 | dbt staging, dimension history and facts | `booking-analytics/dbt/` | U5, U6 |
| U10 | Marts and model verification against the oracle | `booking-analytics/dbt/`, `tests/analytics/` | U9 |
| U11 | Metric SQL | `booking-analytics/sql/metrics/` | U10 |
| U12 | Streamlit business dashboard | `booking-analytics/dashboard/` | U11 |
| U13 | Run metadata, lock, manifest and full-mode runs | `warehouse-runner/` | U10 |
| U14 | Incremental, backfill, publication, rollback and recovery | `warehouse-runner/` | U13 |
| U15 | Scheduled service, freshness gates and dashboard status | `warehouse-runner/`, `booking-analytics/dashboard/` | U12, U14 |
| U16 | Prometheus and Grafana operations view | `monitoring/` | U8, U15 |
| U17 | SLO sampler, evaluator and 30-minute reference run | `quality/` | U15, U16 |
| U18 | Query benchmark experiment | `scripts/benchmark_query.py`, `docs/evidence/` | U15 |
| U19 | Release documentation and clean-checkout verification | `README.md`, `docs/runbooks/` | U16, U17, U18 |

### Milestone M0 - Toolchain and stack

Exit criterion: the capped, labelled stack starts healthy from the repo, `check_compose` passes with a recorded negative control, and pins and in-run environment checks are saved in `docs/evidence/m0.md`.

### U1. Container toolchain and compose stack

**Goal:** a reproducible container toolchain and a compose stack that satisfies the workspace rules and the KTD2 budget.

**Requirements:** R1, R39; KTD1, KTD2, KTD14, KTD16.

**Dependencies:** none.

**Files:** `Dockerfile`, `compose.yaml`, `.dockerignore`, `flink/conf/config.yaml`, `scripts/docker_facts.sh`, `scripts/check_compose.py`, `tests/infra/test_check_compose.py`, `tests/infra/fixtures/compose-*.json`, `docs/decisions/0001-toolchain-pins.md`.

**Approach:**
1. Multi-stage `Dockerfile`: a `dev` target (Python 3.12, dbt, psql client, Temurin 17, Maven, locales `en_US.UTF-8` and `tr_TR.UTF-8`, `TZ=UTC`), a `python-runtime` target for producer, loader, runner and dashboard, and a `flink-job` target on the pinned Flink image carrying the job jar and a checkpoint directory owned by `flink`. Caches (pip, Maven) live in named volumes.
2. `compose.yaml` with the KTD2 services, profiles, limits, per-service users, health checks, labels on services, volumes and networks, and named volumes for Kafka data, PostgreSQL data (mounted at `/var/lib/postgresql`), Flink checkpoints and Prometheus data.
3. `scripts/docker_facts.sh` (host) writes `docker compose config --format json`, `docker inspect` limits and users, and image digests to a JSON file; `scripts/check_compose.py` (in `dev`) reads that file and fails on a missing label, missing cap, budget overrun for any KTD2 combination, a user differing from the KTD2 table, privileged mode, host network, added capabilities, the Docker socket, or a bind mount outside the repo.
4. Resolve every image to a digest and record it in the decision file with the date.

**Execution note:** mostly configuration; prove it with smoke checks and a negative control for the compose checker rather than unit coverage alone.

**Test scenarios:**
- `check_compose` passes on the real `compose.yaml`.
- Negative controls: a copy with one service unlabelled, one with `privileged: true`, one mounting `/var/run/docker.sock`, and one whose limits exceed the budget each fail with the specific reason.
- `docker compose --profile core up` reaches healthy Kafka, PostgreSQL, JobManager and TaskManager; the host-collected `docker inspect` facts show the configured CPU and memory limits and each service's KTD2 user, and the JobManager and TaskManager can write to the checkpoint volume.
- Inside `dev`, `setlocale` succeeds for both installed locales, Python reports UTC, and `SHOW TimeZone` on PostgreSQL returns UTC.

**Verification:** the M0 evidence file records digests, limits read from running containers, measured idle RSS per service, and the passing checker plus its negative controls.

### U2. Repo skeleton, Makefile and evidence tooling

**Goal:** the command surface and evidence helpers every later milestone uses.

**Requirements:** R39, R41; KTD13, KTD14, KTD16.

**Dependencies:** U1.

**Files:** `Makefile`, `README.md`, `.gitattributes`, `pyproject.toml`, `requirements.lock`, `flink/pom.xml`, `scripts/run_exclusive.sh`, `scripts/scenario.sh`, `scripts/evidence.py`, `tests/infra/test_evidence.py`, `docs/evidence/README.md`.

**Approach:**
1. Makefile targets that wrap `docker compose run --rm dev ...` through interpreters: `ci`, `check-compose`, `test-py`, `test-java`, `up`, `down` (with `-v`), and stubs for `dbt-build`, `test-dashboard`, `slo-run`, for `demo`, `verify`, `scenario`, `analytics-demo`, `warehouse-run`, `warehouse-backfill`, `benchmark-query` that print "not yet implemented" and exit non-zero until their milestone lands.
2. `run_exclusive.sh` (host) refuses to start while another labelled `dev` container is running and redirects output to `docs/evidence/raw/<name>-<timestamp>.log`; `scenario.sh` (host) is the skeleton of the KTD13 scenario driver.
3. `evidence.py` (in `dev`) combines the host-collected Docker facts with commit, dirty flag, fixture hashes and in-run environment assertions into a JSON header that evidence markdown embeds; it accepts only `passed`, `failed`, `unavailable` or `pending: <reason>` as statuses.

**Test scenarios:**
- `evidence.py` rejects a status outside the four allowed forms.
- `evidence.py` fails when `LC_ALL` names a locale that `setlocale` cannot activate.
- `run_exclusive.sh` exits non-zero when a second labelled `dev` container is running.
- `make test-py` and `make test-java` run empty suites successfully inside `dev`.

**Verification:** `make ci` runs end to end on the empty skeleton and writes an evidence header.

### Milestone M1 - Contract and fixture oracle

Exit criterion (doc step 1): valid, rejected and late identities and exact expected booking states are reviewable in `docs/fixtures.md`, the contract validates every fixture event to its declared outcome in both languages, and hash vectors pass in Java and Python.

### U3. Envelope contract, reason codes and hash vectors

**Goal:** one versioned envelope contract both languages enforce identically.

**Requirements:** R2, R3, R42; KTD4.

**Dependencies:** U2.

**Files:** `contracts/booking-envelope/v1.schema.json`, `contracts/reason-codes.json`, `contracts/currencies.json`, `contracts/vectors/canonical-hash.json`, `contracts/vectors/schema-cases.json`, `producer/canonical.py`, `producer/contract.py`, `flink/src/main/java/.../contract/` (canonicaliser and validator), `tests/python/test_contract.py`, `flink/src/test/java/.../contract/ContractVectorsTest.java`.

**Approach:**
1. JSON Schema 2020-12 for envelope v1 with the R2 fields, the KTD4 timestamp pattern (lookaheads written with `[\s\S]` and a control-character rejection, per the KW pattern learning) and the amount cap.
2. Reason-code and currency files are data the database function, both validators and the fixtures read.
3. Vectors cover: key ordering, nested objects, Unicode escapes and a lone surrogate (rejected), integers at 2^53-1, a reformatted timestamp (rejected, not re-hashed), and the `business_hash` exclusion of `event_id` and `emitted_at`.

**Execution note:** test-first; write the vectors before either implementation.

**Test scenarios:**
- Each vector produces the recorded `envelope_hash` and `business_hash` in Python and in Java.
- An envelope with `+00:00` instead of `Z`, or five fractional digits, is rejected as `invalid_contract` by both validators.
- `amount_minor` of 2^53 is rejected; 2^53-1 is accepted.
- An unknown `schema_version` is rejected as `unknown_schema_version` before payload validation.
- `booking_cancelled` with `status: confirmed` is rejected as `status_type_mismatch`.

**Verification:** both suites pass on the same vector file, and its hash is recorded.

### U4. Scenario fixtures and independent oracle

**Goal:** hand-authored scenarios and expected outcomes that every later test compares against.

**Requirements:** R4, R5, R18-R20, R22; KTD15; AE1-AE4, AE6, AE7, AE10, AE11.

**Dependencies:** U3.

**Files:** `scenarios/*.yaml` (duplicate, reorder, conflict, tombstone, uncancel, late, crash, replay, mixed-currency, fee-reversal, scd-boundary, retro-correction, date-region-move, missing-parent), `scenarios/config/default.yaml`, `booking-analytics/fixtures/dimensions/*.yaml`, `booking-analytics/fixtures/fees/*.yaml`, `booking-analytics/fixtures/expected/*.json`, `scripts/fixture_hash.py`, `tests/python/test_fixtures.py`, `docs/fixtures.md`.

**Approach:**
1. Each scenario lists ordered emissions (with partition key, event time and any deliberate duplicates) and an expected section: accepted event IDs, rejections with reason, late identities, final booking rows, and for analytics scenarios the expected fact keys, dimension assignments, mart rows and metric values.
2. Boundary fixtures include: `booked_at` equal to `valid_from`, `booked_at` before the first version, a same-`valid_from` correction with a higher revision, a reversal before its parent, two reversals crossing 100 %, a booking whose date and region move, a late event that is also `restore_after_delete`, and a cancel followed by an un-cancel.
3. `docs/fixtures.md` renders the expected tables for human review.

**Test scenarios:**
- Every scenario event validates to its declared accept or reject outcome (U3 validators), and the declared sets are disjoint and complete.
- Expected booking rows are consistent with the declared accepted events (a structural check, not a recomputation of the rules).
- Every declared `event_id_conflict` or `revision_conflict` pair shares its partition key (`booking_id`), so first-committed-wins is deterministic on the stream; a cross-booking `event_id` reuse is covered only by a U5 function test.
- Fixture hashes are stable across two runs under different locales and time zones.

**Verification:** `docs/fixtures.md` and fixture hashes are committed and referenced in the M1 evidence.

### Milestone M2 - Replay-safe ingestion

Exit criterion (doc step 2): duplicate, reordering, conflict, tombstone and un-cancel scenarios pass through both the loader and the stream, with identical ledger, rejection and state digests, and role permissions are enforced.

### U5. Database schemas, roles and ingestion function

**Goal:** the KTD8 schemas and the single KTD3 ingestion routine.

**Requirements:** R3, R5-R8, R14, R42; KTD3, KTD5, KTD8.

**Dependencies:** U2, U3.

**Files:** `database/migrations/0001_roles_schemas.sql`, `database/migrations/0002_ingest.sql`, `database/migrations/0003_source.sql`, `database/migrations/0004_ops.sql`, `database/migrate.py`, `tests/db/test_ingest_function.py`, `tests/db/test_roles.py`, `tests/db/test_append_only.py`.

**Approach:**
1. Ledger, current state, rejections, attempts, late route and provisional windows in `ingest`; append-only `source` tables; run metadata tables in `ops` (filled in U13).
2. The ingestion function locks the booking's current-state row (or the booking key through an advisory transaction lock when no row exists) before deciding, so concurrent applications of the same booking serialise in one order.
3. Grants per KTD8; append-only triggers on ledger, rejections, attempts and `source`.

**Execution note:** test-first against the real PostgreSQL service.

**Test scenarios:**
- Covers AE1. Version 3 then version 2: both in the ledger, state at 3.
- Covers AE2. Same `event_id`, different `envelope_hash`: original untouched, one `event_id_conflict` rejection.
- Covers AE3. Tombstone at 4, then 5 rejected `restore_after_delete`, then 2 accepted to the ledger with state still deleted.
- Covers AE11. Cancelled 2, confirmed 3, older 1: state confirmed.
- Same revision, same business content, new `event_id`: `revision_duplicate`, both identities recorded.
- Re-applying any of the above inputs a second time changes no ledger, state or rejection row and appends one attempt row per call.
- Two concurrent transactions applying different revisions of one booking (driven by a lock-holder connection, not a race) end with the greater revision current.
- `dashboard_reader` cannot select from `ingest`; `ingest_writer` cannot update the ledger; UPDATE on an append-only table raises.

**Verification:** the function suite passes and its outcome table is saved as M2 evidence.

### U6. Producer and fixture loader

**Goal:** a seeded producer that replays scenarios to Kafka and a loader that applies the same inputs directly.

**Requirements:** R4, R14; KTD3, KTD15.

**Dependencies:** U4, U5.

**Files:** `producer/produce.py`, `producer/generator.py`, `loader/load.py`, `tests/python/test_producer.py`, `tests/integration/test_loader_vs_stream.py` (completed in U7).

**Approach:**
1. The producer keys by `booking_id`, preserves `event_id` and `emitted_at` on deliberate re-sends, writes its emission manifest with final emission time, and uses idempotent delivery with `acks=all`.
2. The loader validates and hashes in Python, then calls the ingestion function per event in emission order, and appends dimension and fee fixtures to `source`.
3. The generator produces seeded volume with a recorded seed and hash.

**Test scenarios:**
- The same seed produces byte-identical emission files.
- Loading each M1 scenario yields exactly the expected ledger, rejections and state.
- Loading a scenario twice changes nothing on the second pass.

**Verification:** loader results for all ingestion scenarios match the oracle.

### U7. Flink job: validation, ledger sink, windows, late route

**Goal:** the streaming path of F1.

**Requirements:** R1, R5-R10; KTD6; F1; AE4 (late route part).

**Dependencies:** U5, U6.

**Files:** `flink/src/main/java/.../BookingJob.java`, `.../sink/LedgerSink.java`, `.../windows/ActivityWindows.java`, `.../late/LateRouteSink.java`, `flink/src/test/java/...` (MiniCluster tests), `tests/integration/test_stream_scenarios.py`, `tests/integration/test_loader_vs_stream.py`.

**Approach:**
1. Validation and hashing reuse the U3 Java contract code; invalid events go to the sink as rejections, never dropped.
2. The ledger sink calls the U5 function, one transaction per event, flushing before each checkpoint; transient errors retry with bounded backoff inside the writer.
3. Window and late-route sinks write provisional results with upsert and insert-once semantics.
4. Watermark, lateness, idleness, partition count and parallelism come from the scenario config and are logged at job start.
5. Late classification follows KTD36. In the late scenario the producer emits the advance events (event time 00:02:10 on every partition), then honours the scenario's barrier: it waits until the provisional window row for [00:01, 00:02) is in PostgreSQL, which exists only once the job's watermark has passed 00:01:59.999, and only then emits the late events. The watermark already exceeds their window's last timestamp plus 30 s, whatever order the source read the partitions in. Stream tests assert that every `late` emission is in the late route, and that nothing outside `late` and `late_possible` is.

**Test scenarios:**
- MiniCluster: an in-memory source with an event behind the watermark by more than 30 s goes to the late output, and an event 20 s late updates its window.
- Each ingestion scenario through Kafka and Flink matches the oracle.
- Covers AE4 (partial). The late scenario's late identity appears in the late route and in the ledger, and not in its provisional window.
- `test_loader_vs_stream`: the same scenario through the loader and through the stream gives identical ledger, rejection and state digests.

**Verification:** M2 evidence lists each scenario with digests from both paths.

### Milestone M3 - Recovery

Exit criterion (doc step 3): after a TaskManager crash between commit and checkpoint, a JobManager restart, a database outage and a full replay, the final ledger and state equal the oracle, and the attempt log shows the replayed events were re-applied as no-ops.

### U8. Checkpoint recovery, crash, outage and replay

**Goal:** demonstrate F2 with evidence that the failure actually happened.

**Requirements:** R11-R13; KTD5, KTD7; F2; AE5.

**Dependencies:** U7.

**Files:** `flink/src/main/java/.../sink/FaultInjection.java`, `flink/src/main/java/.../ReplayMode.java`, `scripts/scenario.sh`, `scenarios/crash-before-checkpoint.yaml`, `scenarios/jobmanager-restart.yaml`, `scenarios/db-outage.yaml`, `scenarios/replay.yaml`, `producer/scenario.py`, `tests/scenarios/test_recovery.py`, `docs/runbooks/ingestion-recovery.md`.

**Approach:** every container stop and start below is a phase of the host-side `scripts/scenario.sh`; assertions run through `docker compose run --rm dev`.
1. Crash scenario: a 60 s checkpoint interval and `fault.halt-after-commits` set so the halt lands after a completed checkpoint and before the next one; the test reads the last completed checkpoint ID from the JobManager REST API before and after.
2. JobManager scenario: stop and start the JobManager container; the job starts fresh from committed offsets (KTD7) and converges through idempotent ingestion.
3. Outage scenario: stop PostgreSQL mid-stream, observe sink retries and backpressure through Flink metrics and logs, then restart it.
4. Replay: `make scenario SCENARIO=replay` creates a replay record (start and stop offsets per partition, contract version, input manifest, expected boundary), stops the live job, runs the bounded replay mode of KTD7 to completion, restarts the live job, and marks the record complete only when ledger and state checks pass; the mart check is added in U15.

**Test scenarios:**
- Covers AE5. After the halt and automatic TaskManager restart, tables equal the oracle, the attempt log records exactly one injected halt, and it has at least as many `noop_retry` outcomes as events committed after the last completed checkpoint, under a new job attempt ID.
- Negative control: with the fault disabled the no-op count is zero, which proves the assertion can fail.
- After a JobManager restart, ledger, state and rejections equal the oracle and the attempt log shows `noop_retry` outcomes for events re-read from the committed offsets.
- Database outage: no event is missing from ledger or rejections after recovery, the sink retry counter rose during the outage, and the source task's `backPressuredTimeMsPerSecond` rose with it.
- Full replay of the whole topic leaves ledger, current state and rejections unchanged; only the attempt log grows. Late-route and provisional-window tables are excluded from this assertion because late classification is not deterministic across restarts.

**Verification:** M3 evidence records checkpoint IDs, offsets, attempt counts and digests per scenario.

### Milestone M4 - Historical analytics models

Exit criterion (doc step 4): SCD boundary, retroactive correction, missing-parent, fee reference, reversal and over-reversal, and multi-fee fan-out tests pass against the oracle in a full build.

### U9. dbt staging, dimension history and facts

**Goal:** staging, SCD2 dimensions and the three facts for one run in full mode.

**Requirements:** R15-R20, R23; KTD9.

**Dependencies:** U5, U6.

**Files:** `booking-analytics/dbt/dbt_project.yml`, `booking-analytics/dbt/profiles/profiles.yml`, `booking-analytics/dbt/models/staging/*.sql`, `booking-analytics/dbt/models/history/dim_customer_history.sql`, `.../dim_property_history.sql`, `booking-analytics/dbt/models/facts/fct_booking_event.sql`, `.../fct_booking.sql`, `.../fct_booking_fee.sql`, `.../unresolved_keys.sql`, `.../fee_rejection.sql`, `booking-analytics/dbt/models/schema.yml`, `booking-analytics/dbt/tests/*.sql`.

**Approach:**
1. Staging reads inputs through the run's manifest tables only; until U13 exists, a test helper seals a manifest the same way.
2. Dimension intervals come from the latest revision per `(key, valid_from)`, ending at the next `valid_from` or the sentinel; matching is `valid_from <= t < valid_to`.
3. `fct_booking` takes the highest ledger revision per booking within the manifest; facts resolve dimensions at `booked_at` and fees at `effective_at` through the fee's own property key; misses go to `unresolved_keys` with an unknown member.
4. Reversal staging and over-reversal follow commit order (KTD9) and write `fee_rejection`.
5. Date bucketing uses UTC explicitly.

**Test scenarios:**
- `booked_at` exactly at a boundary resolves to the newer version; before the first version resolves to unknown with an unresolved key.
- A same-`valid_from` correction with a higher revision replaces the interval and reassigns the affected bookings.
- Interval tests: no overlaps per key, exactly one match at sampled as-of times, sentinel end on the current row.
- A reversal before its parent is staged, then applied once the parent is in the manifest.
- With reversals of 30 then 80 against 100, the 80 is rejected `over_reversal` and the net fee is 70.
- A reversal in a different currency is rejected `reversal_mismatch`.
- A booking with three fees keeps its booking amount once in `fct_booking`.
- A deleted booking keeps its tombstone row with status `deleted`.

**Verification:** `dbt build` in full mode passes all schema and singular tests on every analytics scenario.

### U10. Marts and model verification against the oracle

**Goal:** both daily marts and a comparison harness against the hand-written expectations.

**Requirements:** R15, R22, R23; KTD9, KTD15; AE7, AE10.

**Dependencies:** U9.

**Files:** `booking-analytics/dbt/models/marts/mart_booking_daily.sql`, `.../mart_fee_daily.sql`, `tests/analytics/test_models_vs_oracle.py`, `tests/analytics/compare.py`.

**Approach:**
1. Booking and fee aggregates are computed separately at their grains, keyed by UTC date, historical region and currency.
2. The harness loads a scenario, seals a manifest, runs a full build and compares exact keys, assignments, counts and integer sums with the expected JSON.

**Test scenarios:**
- Covers AE7. A retroactive region move changes both the old and new region groups exactly as expected.
- Covers AE10. EUR and JPY rows stay separate on the same day, and JPY minor units are whole yen.
- A booking whose `booked_at` date changes moves between date groups.
- Cancelled bookings count in bookings and not in active value; deleted bookings count in neither.

**Verification:** every analytics scenario matches its oracle; the comparison output is saved as M4 evidence.

### Milestone M5 - Metrics and business dashboard

Exit criterion (doc step 5): for every analytics scenario and filter combination in the test matrix, dashboard values equal direct metric SQL and the oracle, including empty denominators, cancellation, reversal and multiple currencies.

### U11. Metric SQL

**Goal:** the four metric definitions as single SQL files.

**Requirements:** R21-R23; KTD11.

**Dependencies:** U10.

**Files:** `booking-analytics/sql/metrics/bookings.sql`, `cancellation_rate.sql`, `active_booking_value.sql`, `net_fee_revenue.sql`, `daily_trend_booking.sql`, `daily_trend_fee.sql`, `detail.sql`, `booking-analytics/metrics.py`, `tests/analytics/test_metrics.py`.

**Approach:** metrics read only `published` views and take `run_id`, a half-open date range, regions and a currency; `metrics.py` is the one loader both the dashboard and tests use.

**Test scenarios:**
- Each metric equals the oracle for each analytics scenario at single-day and multi-day ranges.
- Covers AE9. A cohort with no bookings returns NULL cancellation rate and zero bookings.
- Multi-region cancellation rate equals the ratio of sums, not the mean of ratios.
- A run ID that is not a validated generation returns no rows.

**Verification:** metric results per scenario are saved as M5 evidence.

### U12. Streamlit business dashboard

**Goal:** the R24 dashboard on the published run.

**Requirements:** R24, R25; KTD11; F4; AE9, AE10.

**Dependencies:** U11.

**Files:** `booking-analytics/dashboard/app.py`, `booking-analytics/dashboard/views.py`, `tests/dashboard/test_app.py`.

**Approach:**
1. Read the pointer once at the top of each script run and pass that run ID everywhere.
2. Filters: UTC date range, region multi-select including `Unknown`, required single currency from the currency table.
3. Labels for booking-date and fee-effective-date series, unknown values, run ID, source cutoff and status; explicit empty states for an empty denominator and for no published generation.
4. Connects as `dashboard_reader`.

**Test scenarios:**
- AppTest: for each analytics scenario and a fixed filter set, the rendered card values equal `metrics.py` results for the same run.
- Covers AE10. Selecting JPY shows only JPY with no decimals.
- Covers AE9. An empty cohort shows the empty-state label instead of 0 %.
- With no published generation, the app shows the no-generation state and no cards.
- Moving the pointer from inside one AppTest script run, through an instrumented hook after the first metric query, still leaves every query in that run on the run ID read at the top (query log).

**Verification:** AppTest suite passes; a screenshot is attached to the evidence as a supplement only.

### Milestone M6 - Scheduled warehouse operations

Exit criterion (doc step 6): failure between facts and marts publishes nothing, overlapping runs record skips with one writer, and incremental, unchanged retry, interval backfill and full rebuild produce identical logical outputs over one manifest, including old-date corrections.

### U13. Run metadata, lock, manifest and full-mode runs

**Goal:** the run lifecycle up to a published full-mode generation.

**Requirements:** R26-R29; KTD9, KTD10; F3; AE8.

**Dependencies:** U10.

**Files:** `warehouse-runner/runner/lock.py`, `.../manifest.py`, `.../stages.py`, `.../publish.py`, `.../cli.py`, `database/migrations/0005_runs.sql`, `database/migrations/0006_published_views.sql`, `tests/runner/test_lock.py`, `tests/runner/test_manifest.py`, `tests/runner/test_publish.py`.

**Approach:**
1. Advisory lock on a dedicated connection; manifest sealed in REPEATABLE READ with sorted keys and hash; stages recorded with start, end, attempt, input hash, error category and publication status.
2. Validation runs dbt tests plus reconciliation checks (fixture mode: `fct_booking` equals current state for the manifest's bookings). Source loading stays single-writer, so `load_seq` order is commit order (KTD54).
3. Publication is the KTD10 compare-and-swap; `published` views expose validated generations only.

**Test scenarios:**
- Covers AE8. With a lock-holder connection holding the lock, a tick records `skipped` and starts no dbt process.
- Retrying a run reuses its sealed manifest even after new ledger rows arrive.
- An injected failure in the mart stage leaves the prior pointer and no `published` rows for the failed run.
- Publication with a moved pointer ends `superseded`.
- A manifest equal to the base records `no_change` and no generation.

**Verification:** runner suites pass; stage logs for each scenario are saved.

### U14. Incremental, backfill, publication, rollback and recovery

**Goal:** the incremental and backfill modes and the recovery paths of KTD10.

**Requirements:** R29-R33; KTD9, KTD10; AE6, AE7, AE12.

**Dependencies:** U13.

**Files:** `warehouse-runner/runner/affected.py`, `.../backfill.py`, `.../rollback.py`, `.../retry.py`, `.../prune.py`, `booking-analytics/dbt/macros/carry_forward.sql`, `tests/runner/test_equivalence.py`, `tests/runner/test_retry_abandon.py`, `tests/runner/test_rollback_prune.py`.

**Approach:**
1. Affected-set computation per KTD9, including both old and new date/region groups and reversals whose parent changed.
2. Backfill over the published manifest with half-open UTC date bounds; non-midnight bounds are rejected.
3. Transient retry up to three attempts with bounded backoff under the same run ID; abandoned runs marked failed on start per KTD10.
4. Rollback with a publication hold, and pruning, under the lock; pruning refuses any referenced generation.

**Test scenarios:**
- `test_equivalence`: for each analytics scenario split into two ingestion batches, incremental, unchanged retry, backfill and full rebuild outputs are identical on logical keys, ignoring execution metadata.
- Covers AE12. Backfill keeps the published manifest hash and matches a full rebuild of it.
- Backfill over a deliberately perturbed base (published from a test-only model variant): rows inside `[FROM, TO)` and their dependency closure equal a full rebuild, and rows outside the interval are byte-identical to the perturbed base. This proves the backfill recomputes the interval and preserves the rest.
- Live-mode equivalence: a base published with an unresolved fee and a staged reversal, followed by a batch delivering the parent booking and a second reversal, gives the same incremental and full-rebuild outputs.
- Covers AE6. A missing fee parent in a fixture run ends `blocked_unresolved` and the prior generation stays published.
- An injected transient error (terminated connection) after the facts stage committed succeeds on attempt 2; the attempt count is recorded and row counts per model equal a single-attempt run.
- An injected contract error fails at once with no retry.
- A runner killed mid-build marks that run `failed/abandoned` on restart, keeps its manifest, and the next tick publishes a fresh run.
- Rollback to a retained generation records the rollback, and the next scheduled tick records `skipped` with reason `held` and leaves the pointer; clearing the hold lets the following tick publish.
- Pruning refuses the published, base and recently published generations.

**Verification:** the equivalence matrix is saved as M6 evidence with checksums per mode.

### U15. Scheduled service, freshness gates and dashboard status

**Goal:** the 60-second scheduled service, live freshness gating and the dashboard's status inputs.

**Requirements:** R10, R11, R26, R34; KTD10; AE4.

**Dependencies:** U12, U14.

**Files:** `warehouse-runner/runner/schedule.py`, `.../freshness.py`, `database/migrations/0007_reconciliation_view.sql`, `booking-analytics/dashboard/status.py`, `tests/runner/test_schedule.py`, `tests/scenarios/test_late_reconciliation.py`.

**Approach:**
1. Fixed-rate minute-aligned scheduler with one `skipped` row per missed tick.
2. Live mode applies the source-freshness gate at capture (`blocked_stale`, KTD10); fixture and backfill modes check manifest completeness instead and are labelled closed-input.
3. The late reconciliation view and the replay record's mart check close here.
4. The dashboard status shows run ID, cutoff, mode, age and block reason.

**Test scenarios:**
- With a controlled clock and no new events, the next live tick records `blocked_stale` rather than `no_change`, the pointer stays, and the dashboard age keeps rising.
- Covers AE4. After a published run includes the late event, its reconciliation status is `reconciled` and the booking mart includes it.
- A late event that was rejected shows `rejected`, not `pending`.
- A fixture-mode published run shows "closed input, not live" rather than stale.

**Verification:** a live scheduled run over a short producer stream and the replay mart check are recorded in M6 evidence.

### Milestone M7 - Operations, SLOs, measurement and release

Exit criterion (doc step 7): Grafana shows lag, checkpoints, retries, reconciliation backlog and SLOs; a full 30-minute reference run and the query experiment publish raw observations, calculations and limitations; a clean clone passes `make demo` and `make verify`.

### U16. Prometheus and Grafana operations view

**Goal:** the R36 operations dashboard.

**Requirements:** R36; KTD12.

**Dependencies:** U8, U15.

**Files:** `monitoring/prometheus.yml`, `monitoring/grafana/provisioning/datasources/prometheus.yaml`, `monitoring/grafana/provisioning/dashboards/provider.yaml`, `monitoring/grafana/dashboards/operations.json`, `warehouse-runner/runner/metrics.py`, `tests/infra/test_monitoring.py`.

**Approach:** checks run from the `probe` service in the KTD2 **m7** combination; scrape the JobManager, TaskManager, runner and sampler; provision a pinned datasource UID; panels for consumer lag, checkpoint duration and failures, sink retries, runner outcomes, reconciliation backlog and SLO status.

**Test scenarios:**
- Every Prometheus target is `up` with the ops profile running.
- Each panel's query returns a non-empty series during a short producer run (queried through the Grafana API).
- Driven by the late scenario, the reconciliation backlog gauge equals a nonzero SQL count of `pending` late events before the next publication and zero after the run that reconciles them.

**Verification:** target status and panel query results saved; a screenshot attached as a supplement.

### U17. SLO sampler, evaluator and 30-minute reference run

**Goal:** the R35 indicators and the R37 reference run.

**Requirements:** R35, R37; KTD12, KTD14.

**Dependencies:** U15, U16.

**Files:** `quality/sampler.py`, `quality/evaluator.py`, `quality/indicators.sql`, `scenarios/reference-30min.yaml`, `tests/quality/test_evaluator.py`, `docs/evidence/m7-reference-run.md`.

**Approach:**
1. The sampler runs as a second process in the `warehouse-runner` container (KTD2) and records scheduled and actual times, source freshness and analytical freshness each minute; the evaluator computes 29/30 results, missed samples, rolling alerts, completeness, uniqueness and referential integrity, sharing SQL with the dashboard status.
2. The observation window and exclusions are frozen and hashed before the first sample.
3. The reference run is 30 minutes of 5 events/s with one declared injected pause; results are reported as observed, pass or fail.

**Test scenarios:**
- Controlled-clock simulations (labelled as simulations): 30 good samples pass; one missing sample still passes; two bad samples fail; an empty ledger is bad; a pause inside the window counts against the objective.
- A rebuild of old input does not raise analytical freshness.
- Completeness flags a deliberately withheld eligible event and ignores declared invalid ones.

**Verification:** the reference-run evidence holds raw samples, the calculation, the result and its limitations; a shorter smoke run, if any, is labelled as such.

### U18. Query benchmark experiment

**Goal:** the R38 before/after experiment.

**Requirements:** R38; KTD11, KTD15.

**Dependencies:** U15.

**Files:** `scripts/benchmark_query.py`, `scenarios/benchmark.yaml`, `database/migrations/0008_benchmark_index.sql` (applied only by the experiment), `docs/evidence/m7-query-benchmark.md`.

**Approach:** load the seeded 500,000-event dataset, run the filtered booking query and the fee trend query from the metric SQL with fixed parameters for repeated cold and warm runs, then apply one index or pre-aggregation change and repeat; record plans with buffers, sizes, checksums, host load and timing distributions.

**Test scenarios:**
- Result checksums before and after the change are identical.
- The script refuses to report when the dataset hash differs from the recorded one.

**Verification:** the evidence file reports observed changes without a preselected improvement claim and without cost translation.

### U19. Release documentation and clean-checkout verification

**Goal:** a clean clone runs the documented path and the release checklist maps to evidence.

**Requirements:** R39-R41; Success Criteria.

**Dependencies:** U16, U17, U18.

**Files:** `README.md`, `docs/runbooks/ingestion-recovery.md`, `docs/runbooks/warehouse-operations.md`, `docs/runbooks/teardown-and-retention.md`, `docs/decisions/0002-autonomous-decisions.md`, `docs/evidence/release-checklist.md`, `Makefile`.

**Approach:**
1. README states status, problem, scope, prerequisites, tested versions, commands, service addresses, resources, retained data and teardown.
2. `make demo` and `make verify` are completed; `make verify` runs the deterministic suites and scenario matrix through `run_exclusive.sh`, after stopping the analytics and ops profiles.
3. The release checklist maps each doc item and test-matrix row to evidence or to `pending: <reason>` (BigQuery, hosted CI).

**Test scenarios:**
- From a fresh clone in a scratch directory, `make demo` reaches healthy services and a published generation, and `make verify` passes.
- A checklist test fails when any row lacks an evidence link or uses a status outside the allowed four.

**Verification:** release checklist committed with links; clean-clone run log saved.

---

## Verification Contract

| Gate | Command (from the repo root) | Applies to | Evidence |
|---|---|---|---|
| Compose rules | `make check-compose` (runs `scripts/check_compose.py` plus negative controls) | every milestone | `docs/evidence/m<N>.md` |
| Python unit and DB | `make test-py` | M1 onward | same |
| Java unit and MiniCluster | `make test-java` | M1 onward | same |
| dbt build and tests | `make dbt-build MODE=full` | M4 onward | same |
| Scenario matrix | `make scenario SCENARIO=<name>` and `make verify` | M2 onward | raw logs under `docs/evidence/raw/` |
| Dashboard | `make test-dashboard` (Streamlit AppTest) | M5 onward | same |
| Local CI | `make ci` (all of the above for completed milestones) | every milestone | evidence header with digests and conditions |
| Reference run | `make slo-run` (30 minutes) | M7 | `docs/evidence/m7-reference-run.md` |
| Query experiment | `make benchmark-query QUERY=booking_by_region` and `QUERY=fee_trend` | M7 | `docs/evidence/m7-query-benchmark.md` |

All commands run through `docker compose run --rm dev` or the compose services, one runner at a time (KTD13). A gate that did not run is recorded `pending: <reason>`. BigQuery and hosted CI are `pending` for this release.

## Definition of Done

- Global: every R in the Product Contract is covered by a unit and by passing evidence, or recorded as pending with a reason; the doc's test-matrix rows each map to a passing scenario or a documented manual command; `make ci` passes from a clean clone; container limits stay inside the KTD2 budget as read from running containers; the docs mirror is synced and `DC/STATUS.md` is updated; no abandoned-attempt code, disabled tests or dead scripts remain in the diff.
- M0: U1 and U2 verifications hold; `docs/evidence/m0.md` exists.
- M1: U3 and U4 verifications hold; fixture hashes are recorded.
- M2: U5-U7 verifications hold; loader and stream digests match for every ingestion scenario.
- M3: U8 verification holds, including the negative control.
- M4: U9 and U10 verifications hold.
- M5: U11 and U12 verifications hold.
- M6: U13-U15 verifications hold; the equivalence matrix is saved.
- M7: U16-U19 verifications hold; the 30-minute run and the query experiment are reported with their results, whether met or not.
