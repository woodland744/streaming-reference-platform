# streaming-reference-platform

A local booking data path built on Kafka, a Java Flink job and PostgreSQL. It converges under
duplicate delivery, replay, late arrival and process failure. The accepted ledger feeds dbt-built
historical dimensions, booking and fee facts, and marts. A scheduled Python runner publishes them
atomically, a Streamlit business dashboard reads them, and Prometheus and Grafana watch the stack.
Everything runs in Docker Compose on one host, within about 3 CPUs and 5 GB.

**Status:** first release, locally verified (M0 to M7). The release checklist,
`docs/evidence/release-checklist.md`, maps every requirement and test-matrix row to its evidence.

The plan, with its requirements and decisions, is
`docs/plans/2026-10-12-0436-feat-streaming-reference-platform-plan.md`.

**Out of scope for this release:**
- BigQuery and Pub/Sub execution are recorded as pending. No cloud account is needed.
- Hosted CI is pending. `make ci` runs the same gates locally.
- The released contracts toolkit (requirement-doc step 8) is deferred until that project ships.

## Prerequisites and tested versions

You need Docker Engine with Compose v2, GNU make and git. Everything else runs in containers
built from `Dockerfile`: Python 3.12, Temurin 17, Maven, dbt and psql.

Tested versions are pinned by digest in `docs/decisions/0001-toolchain-pins.md`:

| Component | Version |
|---|---|
| Kafka (KRaft) | 4.3.1 |
| Flink | 2.2.1 |
| PostgreSQL | 18.6 |
| Python | 3.12 |
| dbt | dbt-core 1.12.5, dbt-postgres 1.11.0 |
| Streamlit | 1.65 |
| Prometheus | 3.15.0 |
| Grafana | 13.2.3 |

The host needs about 3 CPUs, 5 GB of memory and roughly 10 GB of disk for images and volumes.

## Quick start

```sh
make demo      # build, start the demo combination, stream live bookings, wait for a published generation
make verify    # stop the interactive stack (volumes stay), then the deterministic suites and the scenario matrix
make down      # remove every container, network and volume of this project
```

`make demo` prints the service addresses once a generation is published. The stream runs for
about 20 minutes, and the scheduled runner publishes a new generation every minute while input
arrives.

## Commands

| Command | What it does |
|---|---|
| `make demo` | Build the images, then start core, the warehouse-runner service (schedule and SLO sampler), the dashboard, Prometheus and Grafana. It streams generated bookings in real time and waits for a published generation. |
| `make verify` | Stop the interactive stack, then run `make ci`, `make analytics-oracle`, `make scenarios-evidence` and the scheduled scenario, each in a run project of its own. |
| `make scenario SCENARIO=<name>` | Run one scenario through Kafka and Flink into its own database, checked against the oracle and the loader. The scenarios are duplicate, reorder, conflict, tombstone, uncancel, contract-rejections, late, crash, jobmanager-restart, db-outage, replay and scheduled. |
| `make analytics-demo [ANALYTICS_SCENARIO=mixed-currency]` | Load one analytics fixture into the interactive booking database, publish it and start the dashboard. |
| `make warehouse-run [INPUT=live\|fixture]` | Run one warehouse run against the interactive stack. It waits up to 120 s for the writer lock, then records a skip (exit 3). |
| `make warehouse-backfill FROM=YYYY-MM-DD TO=YYYY-MM-DD` | Backfill the half-open UTC date interval over the published manifest. |
| `make benchmark-query [QUERY=booking_by_region\|fee_trend]` | Run the R38 query experiment on the seeded 500,000-event dataset, in a database of its own. |
| `make slo-run` | Run the R37 30-minute reference run (30 one-minute samples of a 5 events/s stream with one declared pause), then its evaluation. |
| `make monitoring-check` | Stream for 6 minutes, then check every Prometheus target and every Grafana panel query from the probe. |
| `make ci` | Check the compose file; run the Python, Java and host suites, the job-lib check and the oracle check, then write an evidence header. |
| `make analytics-oracle` / `make dbt-build` | Build every analytics scenario with dbt (its tests included) and compare it with the oracle. |
| `make test-dashboard` | Run the Streamlit AppTests. |
| `make pytest ARGS="..."` | Run any pytest selection in a run project of its own. |
| `make m5-evidence`, `make m6-evidence`, `make m6-controls`, `make m6-timing`, `make m7-controls` | Run the milestone evidence and mutation controls. |
| `make up` / `make up-core` | Start the demo combination, or only Kafka, PostgreSQL and Flink. |
| `make migrate` | Apply `database/migrations/` to the interactive `booking` database. |
| `make build` | Build the `python-runtime`, `dev` and `flink-job` images, including the job jar. |
| `make down` | Stop every service and delete this project's volumes. |

**How the guarded commands run:**
- **`run_exclusive.sh`:** commands that start `dev` stop the analytics and ops services first, then run through `scripts/run_exclusive.sh`. It holds a lock for the whole command and refuses when the running DC containers plus the new ones would exceed 3 CPUs or 5120 MiB of limits. It writes output to `docs/evidence/raw/<name>-<timestamp>.log`.
- **Run projects:** `ci`, `verify`'s parts, scenarios, `slo-run`, `monitoring-check`, `benchmark-query` and the evidence targets each run in a compose project of their own, `dc-streaming-reference-platform-run-<kind>-<stamp>-<random>` (KTD56). A run tears down only that project, whatever the outcome. Stop the interactive stack first; otherwise the budget check refuses.

## Services and addresses

Ports are bound to 127.0.0.1 and can be moved with the variables shown.

| Service | Address |
|---|---|
| Business dashboard (Streamlit) | http://127.0.0.1:18501 (`DC_DASHBOARD_PORT`) |
| Grafana operations dashboard | http://127.0.0.1:13000 (`DC_GRAFANA_PORT`), anonymous viewer, dashboard "Streaming reference platform: operations" |
| Prometheus | http://127.0.0.1:19090 (`DC_PROMETHEUS_PORT`) |
| Flink UI | http://127.0.0.1:18081 (`DC_FLINK_UI_PORT`) |

Kafka (`kafka:9092`) and PostgreSQL (`postgres:5432`, database `booking`) are reachable only on
the compose network. The runner's metrics (9101) and the SLO sampler's metrics (9102) are scraped
inside it.

## Resources

Container limits per combination (`scripts/check_compose.py` enforces them, and swap is capped at
each memory limit):

| Combination | Services | CPUs | Memory |
|---|---|---|---|
| demo | core, analytics, ops, producer | 2.90 | 5056 MiB |
| test | core, producer, dev | 3.00 | 4800 MiB |
| m7 | core, warehouse-runner, ops, producer, probe | 2.90 | 4928 MiB |

## Contracts

- `contracts/booking-envelope/v1.schema.json`: the booking event envelope, validated by Python and Java against shared vectors.
- `contracts/reason-codes.json`: the closed reason-code sets. They are ingestion and contract (stream), fee and dimension (warehouse build), and source (loader).
- `contracts/dimension-attributes.json`: each dimension's required attributes, which are `segment` for customer and `region` for property. A revision without its required attribute as a non-empty string is rejected at load with `dimension_missing_attribute`. It is recorded in `source.dimension_rejection` without its payload, and it never enters `source.dimension_revision`. The database refuses a direct insert too.
- `contracts/currencies.json`: the currencies and their minor-unit exponents.
- `contracts/booking-event.contract.yaml` (v0.1.1, KTD77): the booking schema in a data-contracts-toolkit envelope, gated by `make contract-check` (part of `make ci`) against the released `contracts/booking-event.baseline.contract.yaml` with the vendored, hash-pinned toolkit wheel. `contracts/examples/` holds one compatible and one breaking change; `make contract-check CONTRACT=contracts/examples/breaking/booking-event.contract.yaml` fails.

## Retained data

These are kept in the stack's named volumes until `make down`:
- the ingestion ledger, rejections, tombstones and late routes;
- every warehouse run's manifest and run records;
- the published generations, pruned only by `python -m runner.cli prune` under the retention rules;
- the SLO samples and windows;
- the Kafka log (7 days);
- Prometheus data (7 days);
- Flink checkpoints.

Nothing is deleted automatically in this release. The details are in `docs/runbooks/teardown-and-retention.md`.

## Runbooks

- `docs/runbooks/ingestion-recovery.md`: TaskManager crash, JobManager restart, PostgreSQL outage, replay.
- `docs/runbooks/warehouse-operations.md`: schedule, one-shot runs, backfill, rollback and hold, pruning, freshness, SLO windows, the reference run and the query experiment.
- `docs/runbooks/teardown-and-retention.md`: what each command removes and what stays.

## Evidence

Each milestone's results are in `docs/evidence/m0.md` to `m7.md`. The M7 measurements are in
`docs/evidence/m7-reference-run.md` and `docs/evidence/m7-query-benchmark.md`. Raw outputs go to
`docs/evidence/raw/`, which is not committed. Decisions made without the user are listed in
`docs/decisions/0002-autonomous-decisions.md`.

## Teardown

`make down` removes this project's containers, network and volumes: the Kafka log, PostgreSQL
data, Flink checkpoints and Prometheus data. Run projects remove themselves. The Maven cache
volume (`dc-streaming-reference-platform_m2-cache`) and the images stay. Remove them with
`docker volume rm dc-streaming-reference-platform_m2-cache` and
`docker image rm dc-streaming-reference-platform-{dev,python-runtime,flink-job}:local`.
