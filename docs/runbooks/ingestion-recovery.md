# Ingestion recovery runbook (M3)

How the stream recovers from each failure, how to reproduce it, and what to look at. Every
command runs from the repo root on the host; `make` wraps container steps with the budget and
lock guard. Decisions: plan KTD7, KTD45, KTD48.

## Why recovery is safe

Flink delivers at least once into an idempotent database function. Re-applying a committed
event changes no business state and adds one `ingest.ingest_attempt` row with outcome
`noop_retry` (or `noop_rejected`). The attempt row carries the Flink job id and the task attempt
that made it, so a re-application can be traced to the restart that caused it. Provisional
windows and the late route are not part of the guarantee: a restart resets the watermark.

## TaskManager crash between commit and checkpoint

- What happens: the TaskManager JVM dies; `restart: on-failure` brings the container back, the
  job restores the last completed checkpoint from the JobManager, and the source re-reads from
  the checkpointed offsets. Events committed after that checkpoint are re-applied as no-ops.
- Reproduce: `make scenario SCENARIO=crash` (the sink halts after commit 50, after a completed
  checkpoint). `FAULT=off make scenario SCENARIO=crash` is the negative control.
- Look at: `ingest.fault_log` (one row per injected halt), `ingest.ingest_attempt` grouped by
  `job_attempt` and `outcome`, the job's checkpoint history in the Flink UI, and
  `docs/evidence/raw/stack-baseline-accepted.log` (the accepted TaskManager restart).

## JobManager restart

- What happens: there is no HA, so the job is gone. Resubmit it with the same consumer group;
  it starts from the offsets committed at its last checkpoint, re-reads everything after them
  and re-applies it as no-ops. Only provisional window state is lost.
- Reproduce: `make scenario SCENARIO=jobmanager-restart`.
- Recover by hand: `docker compose restart flink-jobmanager`, wait for `make up-core`, then
  `docker compose run --rm flink-client flink run -d -Drest.address=flink-jobmanager -Drest.port=8081 /opt/job/booking-job.jar --topic <topic> --group <same group> --jdbc-url <url> ...`,
  and accept the restart into the baseline (below).

## PostgreSQL outage

- What happens: the ledger sink retries transient errors (SQLSTATE 08, 40001, 40P01, 57P0x)
  with bounded backoff (about 11 s in all), then fails the task. The job goes to RESTARTING
  and restarts every 10 s, up to 30 failures in 10 minutes (KTD50); recovery from an outage
  longer than the retries comes through these restarts. While the sink is blocked,
  backpressure reaches the source and Kafka holds the input. When PostgreSQL returns, the job
  catches up from its last checkpoint; nothing is lost.
- Reproduce: `make scenario SCENARIO=db-outage` (3000 generated events; PostgreSQL is stopped
  while 2500 of them are produced, for about 40 s in all).
- Look at: the `ledgerRetries` metric on the ledger sink and `backPressuredTimeMsPerSecond` on
  the source in the Flink UI or REST API; the run's `metric-samples.jsonl`.

## Full replay

- What happens: a replay record in `ops.replay` fixes the range (start and stop offsets per
  partition), contract version, input manifest hash and the digests the ledger, rejections and
  state must keep. The live job is cancelled, the same jar runs in replay mode
  (`--replay-id`, `--start-offsets`, `--stop-offsets`, its own consumer group, ledger sink only)
  until it finishes, and the live job is resubmitted. The replay is marked complete only if every
  replayed record was a no-op and no digest moved.
- Reproduce: `make scenario SCENARIO=replay`.
- Replays are valid only inside Kafka's 7-day retention (KTD7).

## Restarting a container by hand

A restart replaces the container's cgroup, so its `memory.events` history is lost; the baseline
records that the loss was deliberate (KTD45, KTD50):

1. Before: `bash scripts/stack_baseline.sh pre-action SERVICE /tmp/pre-SERVICE.txt`. It refuses
   if the container already differs from its baseline or has a non-zero `memory.events`.
2. Restart it (`docker compose restart SERVICE`, or `stop` and `make up-core`).
3. After: `bash scripts/stack_baseline.sh accept SERVICE "<reason>" /tmp/pre-SERVICE.txt 0`.
   Use 1 instead of 0 when the restart policy restarted it once (a TaskManager crash).
4. Run `make check-compose`. A container whose identity changed without an accepted restart
   fails `container_replaced`.

If a container died on its own (OOM-killed or a crash), `make up` refuses to start the stack
again until it has been inspected.
