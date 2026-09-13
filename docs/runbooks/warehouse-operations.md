# Warehouse operations runbook (M6, M7)

How the warehouse runner schedules, publishes, recovers and is measured. Every command runs from
the repo root on the host. Decisions: plan KTD9, KTD10, KTD61-KTD72.

## The schedule

The `warehouse-runner` service runs `runner.service`, which has two processes. The first is the
60-second schedule (`python -m runner.cli schedule`). The second is the SLO sampler
(`python -m quality.sampler`). When either exits, the container exits.

Each minute-aligned tick leaves exactly one `ops.tick` row:
- `ran`, naming the sealed run;
- `skipped`, with reason `lock_held` (another writer, or this process's own overrunning run) or `held` (a rollback hold);
- `no_change`, when the ledger, dimension and fee counts equal the published base's (unsealed: no run and no manifest);
- `blocked_stale`, when no event was accepted in the last 120 s, checked first and also unsealed.

A sealed run's states are in `ops.run_event`, and its stage attempts in `ops.stage`.

- **Look at:** the dashboard status line, which shows the run, the input label, the newest input event and its age, and the last tick when it did not publish. Also look at Grafana's "Runner outcomes" panel, or:
  `docker compose exec postgres psql -U postgres -d booking -c "SELECT * FROM ops.tick ORDER BY tick_id DESC LIMIT 10"`.

## One-shot runs and backfills

- `make warehouse-run [INPUT=fixture]`: one run. Unchanged inputs record `no_change`, and a stale live source `blocked_stale`.
- `make warehouse-backfill FROM=2026-01-01 TO=2026-01-03`: recompute a half-open UTC date interval over the published manifest, copying everything else from the published run. Bounds must be dates.
- Both wait up to 120 s for the writer lock, then record a skip and exit 3.

## Failures

- **Transient database errors:** connection loss, serialization, deadlock and shutdown (SQLSTATE 08, 40001, 40P01, 57P0x, and dbt's text for a lost connection) are retried up to three attempts under the same run. Anything else fails at once. `ops.stage` shows each attempt and its category.
- **Abandoned runs:** a runner killed mid-build leaves its run `running`. The next start marks it `failed/abandoned` and keeps its manifest. The next tick seals a fresh run.
- **Published layer:** a failed or blocked run never changes the published generation.

## Rollback and hold

- **Roll back:** `docker compose run --rm --no-deps warehouse-runner python -m runner.cli rollback --to <run_id> --reason "<why>"` points back at a retained published generation, with the same compare-and-swap as a publication. It marks the current run `rolled_back` and holds publication.
- **While held:** scheduled ticks record `skipped/held`.
- **Clear the hold:** `python -m runner.cli clear-hold --reason "<why>"`, run the same way.

## Pruning

`python -m runner.cli prune --run <run_id> [--keep 3]` deletes one generation's warehouse rows
under the lock. It refuses, naming the rule, for:
- the published generation and its base;
- a running run and a running run's base;
- a failed run younger than 7 days (kept for diagnosis);
- an unfinished replay's mart baseline;
- the `keep` most recently published;
- anything published in the last 15 minutes.

Manifests and run records are never deleted.

## Freshness and SLOs

The definitions are shared by the dashboard and the sampler (`published.freshness`):
- **Source freshness:** sample time minus the newest accepted `emitted_at`. The objective is 30 s.
- **Analytical freshness:** sample time minus the newest `emitted_at` in the published manifest. The objective is 120 s.

Each objective is at least 29 good samples out of 30. A rebuild of old input never refreshes
analytical freshness.

- **Continuous window:** the demo stack samples an open-ended window, `continuous-<start>`. Grafana's "Freshness" and "SLO status" panels mirror it.
- **Reference run:** `make slo-run` runs the R37 reference run. It freezes `quality/windows/reference-30min.json`, streams 9,600 events at 5 events/s with a declared 90 s pause, takes 30 samples, then evaluates them (`python -m quality.evaluator`). Its evidence is `docs/evidence/m7-reference-run.md`. A failed objective is reported as observed (exit 3).
- **Evaluate any window:** `docker compose run --rm dev python -m quality.evaluator <window_id> report.json [--manifest producer-manifest.json]`.

## Query experiment

`make benchmark-query` generates the seeded dataset (database/experiments/benchmark.json) and refuses when
its hash differs from the recorded one. It then loads the dataset into a database of its own,
builds and publishes it, and times the two metric queries before and after
`database/experiments/benchmark_index.sql`. The evidence is
`docs/evidence/m7-query-benchmark.md`.
