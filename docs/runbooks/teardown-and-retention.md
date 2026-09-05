# Teardown and retention runbook

What each command removes, and what stays. Decisions: plan KTD56 (run projects) and the
retention decision in `DC/BLOCKERS.md` 4 (ledger, tombstones and manifests are never deleted in
this release).

## Removal by command

| Command | Removes | Keeps |
|---|---|---|
| `make down` | Every container, the network and the named volumes of the interactive project `dc-streaming-reference-platform`: the Kafka log, PostgreSQL data, Flink checkpoints and Prometheus data | Images, and the external Maven cache volume |
| any run project (`make ci`, `scenario`, `slo-run`, ...) | Its own project's containers, network and volumes, and nothing else; teardown runs whatever the outcome | Everything outside that project |
| `docker compose --profile '*' stop` (the first step of `make verify`) | Nothing: the containers stop | Volumes and data |
| `python -m runner.cli prune --run <id>` | One generation's warehouse rows, under the retention rules | Its manifest, run records and the publication history |

To remove the Maven cache and the images as well, run
`docker volume rm dc-streaming-reference-platform_m2-cache` and
`docker image rm dc-streaming-reference-platform-{dev,python-runtime,flink-job}:local`.

## What the stack retains while it runs

| Data | Where | Retention |
|---|---|---|
| Kafka topics | `kafka-data` | 7 days (`kafka_retention_ms`); this is also the replay horizon |
| Ledger, rejections, tombstones, late routes, ingest attempts | PostgreSQL `ingest` | Never deleted (append-only) |
| Dimension revisions, fee entries, dimension rejections | PostgreSQL `source` | Never deleted (append-only) |
| Run manifests, run events, stages, ticks, holds, prunes, publication events, SLO windows and samples | PostgreSQL `ops` | Never deleted (append-only) |
| Warehouse generations | PostgreSQL `wh` | Until pruned: the published generation plus two previous validated ones are always kept; failed-run outputs for at least 7 days |
| Metrics | `prometheus-data` | 7 days |
| Flink checkpoints | `flink-checkpoints` | The three most recent |
| Evidence | `docs/evidence/raw/` (not committed) | Until deleted by hand |

Growth: each real warehouse run (one whose inputs changed, or a rebuild, backfill or check)
seals a manifest of every ledger, dimension and fee row. Idle ticks seal nothing (KTD68). A
long-running stack therefore grows by real runs × input rows.

## Delete only what you created

- Scripts that stage temporary directories mark and lock them (`scripts/scratch.sh`). They reclaim only marked, unlocked leftovers.
- Scenario and benchmark databases carry a run marker, and only the run that created one drops it.
- Scenario topics carry the run ID in their name. Only the run that created a topic deletes it.
