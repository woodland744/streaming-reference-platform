# streaming-reference-platform

A local booking data path on Kafka, a Java Flink job and PostgreSQL, with dbt-built history,
a Streamlit business dashboard and scheduled warehouse runs. The plan is
`docs/plans/2026-10-12-0436-feat-streaming-reference-platform-plan.md`; this README grows
with each milestone (U19 completes it).

## Prerequisites

Docker with Compose v2, GNU make and git. Everything else (Python 3.12, Temurin 17, Maven,
dbt, psql) runs in containers built from `Dockerfile`; image pins are listed in
`docs/decisions/0001-toolchain-pins.md`.

## Commands

| Command | What it does |
|---|---|
| `make build` | Build the `python-runtime`, `dev` and `flink-job` images |
| `make up` | Start the demo combination (core, analytics, ops) and wait until healthy |
| `make up-core` | Start Kafka, PostgreSQL and the Flink JobManager and TaskManager |
| `make check-compose` | Collect Docker facts on the host and check labels, limits, users, isolation and budgets, including four negative controls |
| `make test-py` / `make test-java` | Python and Java suites in `dev` |
| `make test-host` | Host-side tests: `run_exclusive.sh`, the errexit mutations, `stack_baseline.sh`, run projects and the oracle isolation controls |
| `make oracle-check` | The oracle container: filesystem walk, fixture regeneration (byte for byte) and the reference replay of the analytics expectations |
| `make ci` | Everything above in a run project of its own, then an evidence header under `docs/evidence/raw/` |
| `make analytics-oracle` | Every analytics scenario built with dbt and compared with its oracle, in a run project, with a header |
| `make migrate` | Apply `database/migrations/` to the stack's `booking` database |
| `make job-jar` | Build `flink/target/booking-job.jar` (the job `flink-client` submits) |
| `make scenario SCENARIO=<name>` | Run one scenario through Kafka and Flink into its own database and check it against the oracle and the loader (M2: duplicate, reorder, conflict, tombstone, uncancel, contract-rejections, late) |
| `make scenarios-m2` / `make scenarios-m3` | All M2 stream scenarios, or the M3 recovery runs, in turn |
| `make scenarios-evidence` | M2 and M3 together, then an evidence header |
| `make pytest ARGS="..."` | Any pytest selection in a run project of its own |
| `make m5-evidence` | Metric SQL against the oracle, the dashboard AppTests and the M5 mutation controls (in a scratch clone), then a header |
| `make fixtures-doc` | Re-render `docs/fixtures.md` from the fixtures |
| `make down` | Stop every service and delete this project's volumes |

`make demo`, `verify`, `analytics-demo`, `warehouse-run`, `warehouse-backfill`
and `benchmark-query` print "not yet implemented" and exit 2 until their milestone lands.
Commands that start `dev` stop the analytics and ops services first, then run through
`scripts/run_exclusive.sh`: it holds a lock for the whole command, refuses while another
`dev` container of this repo runs or when the running DC containers plus `dev` would exceed
3 CPUs / 5120 MiB of limits, and writes output to `docs/evidence/raw/<name>-<timestamp>.log`.

`make ci`, `analytics-oracle`, `scenario`, `scenarios-m2`, `scenarios-m3` and `scenarios-evidence`
run in a compose project of their own, `dc-streaming-reference-platform-run-<kind>-<stamp>-<random>`
(`scripts/run_project.sh`, KTD56). They bring up their own stack and, whatever the outcome, tear
down only that project, so a run never removes another run's or the interactive stack's
containers or volumes. Stop the interactive stack (`make down`) before such a run, or the budget
check refuses it. The Maven cache is an external volume that no teardown removes. An interactive
stack created before the owner label (KTD56) needs one `make down` (it removes its volumes):
compose otherwise asks to recreate them, and `make up` stops rather than wait for an answer.

## Contracts

- `contracts/booking-envelope/v1.schema.json`: the booking event envelope, validated by Python and Java against shared vectors.
- `contracts/reason-codes.json`: the closed reason-code sets. They are ingestion and contract (stream), fee and dimension (warehouse build), and source (loader).
- `contracts/dimension-attributes.json`: each dimension's required attributes, which are `segment` for customer and `region` for property. A revision without its required attribute as a non-empty string is rejected at load with `dimension_missing_attribute`. It is recorded in `source.dimension_rejection` without its payload, and it never enters `source.dimension_revision`. The database refuses a direct insert too.
- `contracts/currencies.json`: the currencies and their minor-unit exponents.

## Services and addresses

Ports are bound to 127.0.0.1 and can be moved with the variables shown.

| Service | Address |
|---|---|
| Flink UI | http://127.0.0.1:18081 (`DC_FLINK_UI_PORT`) |
| Dashboard | http://127.0.0.1:18501 (`DC_DASHBOARD_PORT`) |
| Grafana | http://127.0.0.1:13000 (`DC_GRAFANA_PORT`), anonymous viewer |
| Prometheus | http://127.0.0.1:19090 (`DC_PROMETHEUS_PORT`) |

Kafka (`kafka:9092`) and PostgreSQL (`postgres:5432`) are reachable only on the compose network.

## Resources

Container limits per combination (`scripts/check_compose.py` enforces them; swap is capped
at each memory limit):

| Combination | Services | CPUs | Memory |
|---|---|---|---|
| demo | core, analytics, ops, producer | 2.90 | 5056 MiB |
| test | core, producer, dev | 3.00 | 4800 MiB |
| m7 | core, warehouse-runner, ops, producer, probe | 2.90 | 4928 MiB |

## Teardown

`make down` removes this project's containers, network and volumes (Kafka log, PostgreSQL
data, Flink checkpoints, Prometheus data, Maven cache). Images stay; remove them with
`docker image rm dc-streaming-reference-platform-{dev,python-runtime,flink-job}:local`.
