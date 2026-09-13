# M7 reference run (U17; R35, R37)

This is the R37 30-minute active-input reference run, as observed once.
- **Command:** `make slo-run`, at commit `0ee2ea7` on a clean tree.
- **Header:** `docs/evidence/raw/header-20261013T143834Z.json`, run project `dc-streaming-reference-platform-run-live-20261013t143834z-7fa959`.
- **Raw files:** `docs/evidence/raw/m7/live-reference-20261013T143943Z-23086/`. They hold `report.json` (every number below), `manifest.json` (the producer's event IDs, start and pause), `run.json`, `ops.log` and `monitoring.json`. The mid-run monitoring check passed: every target was up and every panel query returned a series.

Everything after "Reference run" is `scripts/render_reference.py` output, unedited. That includes the Context section, so this page quotes no number by hand.

**Corrected in place (release review, KTD76):** the run's own evaluation (`report.json`, at `0ee2ea7`) did not honour the declared pause. It counted slot 14 stale for source freshness and good for analytical freshness. The evaluator now counts every slot scheduled inside the declared pause as bad (`paused`). The freshness results below were recomputed at `d86d490` from the run's raw samples and producer manifest (`python -m quality.evaluator --recompute report.json --out report-recomputed.json --manifest manifest.json`), and rendered from `report-recomputed.json`: source freshness 29/30 and analytical freshness 29/30. The data checks are the run's own.

**How to read it:**
- **Startup:** the first sample is scheduled two minutes after the stream starts, so startup is never sampled. No other exclusion was declared.
- **The pause:** the declared injected pause is counted, not excluded.
- **Analytical age:** each sample lands a few seconds after a minute-aligned tick, before that tick's run has built and published, so it sees the previous minute's run.

**Earlier runs:**
- **At `df12463`:** a run with the same window passed the same way, with the same result shape. It is superseded by this run at the final code.
- **At `b5ec8c2`:** an attempt lost its evaluation (a `docker compose ps` without `-a`) and is not evidence.

---

# Reference run 20261013T143943Z-23086

Window `reference-20261013T143943Z-23086`, frozen at 2026-10-13T14:40:12.100574+00:00 with definition SHA-256 `679b0301592109d392d6719b86c485d0bd95ed09ec84d74f0f4e8a6d40621d07`; every sample was taken after the freeze: True.

Stream: seed 31, 9600 generated events at 5 events/s, started 1791902408 (epoch s), topic `booking-live-reference-20261013T143943Z-23086`, Flink job `7ff6cd9ec643ef489080c6cefca48820`.

Definition:

```json
{
 "description": "R37 reference run: 30 one-minute samples of an active 5 events/s stream. Startup is never scheduled: scripts/live_run.sh sets the first sample 2 minutes after the producer starts. The one injected pause is declared here (the producer stops after event after_event_index for seconds); live_run.sh reads it from this file, and it counts against the objectives.",
 "exclusions": [],
 "first_sample_at": "2026-10-13T14:42:08+00:00",
 "kind": "reference",
 "objectives": {
  "analytical_freshness_s": 120,
  "good": [
   29,
   30
  ],
  "source_freshness_s": 30
 },
 "pause": {
  "after_event_index": 4500,
  "seconds": 90
 },
 "period_s": 60,
 "rolling_alert": {
  "bad": 2,
  "slots": 5
 },
 "sample_tolerance_s": 30,
 "samples": 30
}
```

Freshness results recomputed from this report's samples (`report-recomputed.json`, `quality.evaluator --recompute`); the data checks are the run's own.

**Result as observed: passed.**

## Context

- Stream: 9600 events from 2026-10-13T14:40:12+00:00 at 5 events/s; last emission 2026-10-13T15:13:41.806160Z.
- Injected pause (declared, counted): after event 4500, from 2026-10-13T14:55:12+00:00 to 2026-10-13T14:56:42+00:00.
- source freshness: age min / median / max 0.0 / 0.2 / 0.3 s; bad samples: slot 14 (2026-10-13T14:56:08+00:00, paused).
- analytical freshness: age min / median / max 68.0 / 68.2 / 116.2 s; bad samples: slot 14 (2026-10-13T14:56:08+00:00, paused).

## source freshness

Threshold 30 s, objective 29/30: 29 good of 30 counted samples (0 excluded), missed 0, bad {'paused': 1, 'missed': 0, 'empty': 0, 'stale': 0}: **passed**.

Rolling alerts: none.

| slot | scheduled | good | reason | age (s) |
|---|---|---|---|---|
| 0 | 2026-10-13T14:42:08+00:00 | True |  | 0.2 |
| 1 | 2026-10-13T14:43:08+00:00 | True |  | 0.2 |
| 2 | 2026-10-13T14:44:08+00:00 | True |  | 0.2 |
| 3 | 2026-10-13T14:45:08+00:00 | True |  | 0.2 |
| 4 | 2026-10-13T14:46:08+00:00 | True |  | 0.2 |
| 5 | 2026-10-13T14:47:08+00:00 | True |  | 0.1 |
| 6 | 2026-10-13T14:48:08+00:00 | True |  | 0.2 |
| 7 | 2026-10-13T14:49:08+00:00 | True |  | 0.3 |
| 8 | 2026-10-13T14:50:08+00:00 | True |  | 0.2 |
| 9 | 2026-10-13T14:51:08+00:00 | True |  | 0.2 |
| 10 | 2026-10-13T14:52:08+00:00 | True |  | 0.1 |
| 11 | 2026-10-13T14:53:08+00:00 | True |  | 0.2 |
| 12 | 2026-10-13T14:54:08+00:00 | True |  | 0.2 |
| 13 | 2026-10-13T14:55:08+00:00 | True |  | 0.2 |
| 14 | 2026-10-13T14:56:08+00:00 | False | paused |  |
| 15 | 2026-10-13T14:57:08+00:00 | True |  | 0.2 |
| 16 | 2026-10-13T14:58:08+00:00 | True |  | 0.2 |
| 17 | 2026-10-13T14:59:08+00:00 | True |  | 0.2 |
| 18 | 2026-10-13T15:00:08+00:00 | True |  | 0.2 |
| 19 | 2026-10-13T15:01:08+00:00 | True |  | 0.1 |
| 20 | 2026-10-13T15:02:08+00:00 | True |  | 0.0 |
| 21 | 2026-10-13T15:03:08+00:00 | True |  | 0.2 |
| 22 | 2026-10-13T15:04:08+00:00 | True |  | 0.2 |
| 23 | 2026-10-13T15:05:08+00:00 | True |  | 0.2 |
| 24 | 2026-10-13T15:06:08+00:00 | True |  | 0.2 |
| 25 | 2026-10-13T15:07:08+00:00 | True |  | 0.2 |
| 26 | 2026-10-13T15:08:08+00:00 | True |  | 0.2 |
| 27 | 2026-10-13T15:09:08+00:00 | True |  | 0.2 |
| 28 | 2026-10-13T15:10:08+00:00 | True |  | 0.2 |
| 29 | 2026-10-13T15:11:08+00:00 | True |  | 0.1 |

## analytical freshness

Threshold 120 s, objective 29/30: 29 good of 30 counted samples (0 excluded), missed 0, bad {'paused': 1, 'missed': 0, 'empty': 0, 'stale': 0}: **passed**.

Rolling alerts: none.

| slot | scheduled | good | reason | age (s) |
|---|---|---|---|---|
| 0 | 2026-10-13T14:42:08+00:00 | True |  | 68.2 |
| 1 | 2026-10-13T14:43:08+00:00 | True |  | 68.2 |
| 2 | 2026-10-13T14:44:08+00:00 | True |  | 68.0 |
| 3 | 2026-10-13T14:45:08+00:00 | True |  | 68.2 |
| 4 | 2026-10-13T14:46:08+00:00 | True |  | 68.4 |
| 5 | 2026-10-13T14:47:08+00:00 | True |  | 68.3 |
| 6 | 2026-10-13T14:48:08+00:00 | True |  | 68.2 |
| 7 | 2026-10-13T14:49:08+00:00 | True |  | 68.1 |
| 8 | 2026-10-13T14:50:08+00:00 | True |  | 68.2 |
| 9 | 2026-10-13T14:51:08+00:00 | True |  | 68.2 |
| 10 | 2026-10-13T14:52:08+00:00 | True |  | 68.3 |
| 11 | 2026-10-13T14:53:08+00:00 | True |  | 68.2 |
| 12 | 2026-10-13T14:54:08+00:00 | True |  | 68.2 |
| 13 | 2026-10-13T14:55:08+00:00 | True |  | 68.0 |
| 14 | 2026-10-13T14:56:08+00:00 | False | paused |  |
| 15 | 2026-10-13T14:57:08+00:00 | True |  | 116.2 |
| 16 | 2026-10-13T14:58:08+00:00 | True |  | 68.2 |
| 17 | 2026-10-13T14:59:08+00:00 | True |  | 68.2 |
| 18 | 2026-10-13T15:00:08+00:00 | True |  | 68.0 |
| 19 | 2026-10-13T15:01:08+00:00 | True |  | 68.3 |
| 20 | 2026-10-13T15:02:08+00:00 | True |  | 68.0 |
| 21 | 2026-10-13T15:03:08+00:00 | True |  | 68.2 |
| 22 | 2026-10-13T15:04:08+00:00 | True |  | 68.2 |
| 23 | 2026-10-13T15:05:08+00:00 | True |  | 68.0 |
| 24 | 2026-10-13T15:06:08+00:00 | True |  | 68.2 |
| 25 | 2026-10-13T15:07:08+00:00 | True |  | 68.2 |
| 26 | 2026-10-13T15:08:08+00:00 | True |  | 68.2 |
| 27 | 2026-10-13T15:09:08+00:00 | True |  | 68.2 |
| 28 | 2026-10-13T15:10:08+00:00 | True |  | 68.2 |
| 29 | 2026-10-13T15:11:08+00:00 | True |  | 68.3 |

## Data checks

- completeness: **passed**, {"numerator": 9600, "denominator": 9600, "missing": [], "deadline": "2026-10-13T15:14:41.806160+00:00"}
- uniqueness: **passed**, {"ledger_duplicates": 0, "fact_duplicates": 0}
- referential integrity: **passed**, {"unresolved": 0, "orphan_fees": 0}

## Raw samples

| slot | scheduled | sampled | source newest | analytical newest | run | ledger rows |
|---|---|---|---|---|---|---|
| 0 | 2026-10-13T14:42:08+00:00 | 2026-10-13T14:42:08.008876+00:00 | 2026-10-13T14:42:07.805000+00:00 | 2026-10-13T14:40:59.805000+00:00 | live-20261013t144100-0f6bd7 | 580 |
| 1 | 2026-10-13T14:43:08+00:00 | 2026-10-13T14:43:08.012299+00:00 | 2026-10-13T14:43:07.805000+00:00 | 2026-10-13T14:41:59.805000+00:00 | incremental-20261013t144200-87fffe | 880 |
| 2 | 2026-10-13T14:44:08+00:00 | 2026-10-13T14:44:08.008927+00:00 | 2026-10-13T14:44:07.805000+00:00 | 2026-10-13T14:43:00.005000+00:00 | incremental-20261013t144300-89a0e9 | 1180 |
| 3 | 2026-10-13T14:45:08+00:00 | 2026-10-13T14:45:08.007852+00:00 | 2026-10-13T14:45:07.805000+00:00 | 2026-10-13T14:43:59.805000+00:00 | incremental-20261013t144400-2784d4 | 1480 |
| 4 | 2026-10-13T14:46:08+00:00 | 2026-10-13T14:46:08.185933+00:00 | 2026-10-13T14:46:08.005000+00:00 | 2026-10-13T14:44:59.805000+00:00 | incremental-20261013t144500-e907cd | 1781 |
| 5 | 2026-10-13T14:47:08+00:00 | 2026-10-13T14:47:08.084224+00:00 | 2026-10-13T14:47:08.005000+00:00 | 2026-10-13T14:45:59.805000+00:00 | incremental-20261013t144600-7c2b07 | 2081 |
| 6 | 2026-10-13T14:48:08+00:00 | 2026-10-13T14:48:08.006523+00:00 | 2026-10-13T14:48:07.805000+00:00 | 2026-10-13T14:46:59.805000+00:00 | incremental-20261013t144700-bec077 | 2380 |
| 7 | 2026-10-13T14:49:08+00:00 | 2026-10-13T14:49:08.090816+00:00 | 2026-10-13T14:49:07.805000+00:00 | 2026-10-13T14:48:00.005000+00:00 | incremental-20261013t144800-2777b6 | 2680 |
| 8 | 2026-10-13T14:50:08+00:00 | 2026-10-13T14:50:08.008244+00:00 | 2026-10-13T14:50:07.805000+00:00 | 2026-10-13T14:48:59.805000+00:00 | incremental-20261013t144900-3f24b3 | 2980 |
| 9 | 2026-10-13T14:51:08+00:00 | 2026-10-13T14:51:08.006302+00:00 | 2026-10-13T14:51:07.805000+00:00 | 2026-10-13T14:49:59.805000+00:00 | incremental-20261013t145000-c0499f | 3280 |
| 10 | 2026-10-13T14:52:08+00:00 | 2026-10-13T14:52:08.094323+00:00 | 2026-10-13T14:52:08.005000+00:00 | 2026-10-13T14:50:59.805000+00:00 | incremental-20261013t145100-cb86dd | 3581 |
| 11 | 2026-10-13T14:53:08+00:00 | 2026-10-13T14:53:08.009719+00:00 | 2026-10-13T14:53:07.805000+00:00 | 2026-10-13T14:51:59.805000+00:00 | incremental-20261013t145200-320a29 | 3880 |
| 12 | 2026-10-13T14:54:08+00:00 | 2026-10-13T14:54:08.009174+00:00 | 2026-10-13T14:54:07.805000+00:00 | 2026-10-13T14:52:59.805000+00:00 | incremental-20261013t145300-31c244 | 4180 |
| 13 | 2026-10-13T14:55:08+00:00 | 2026-10-13T14:55:08.008040+00:00 | 2026-10-13T14:55:07.805000+00:00 | 2026-10-13T14:54:00.005000+00:00 | incremental-20261013t145400-586cb2 | 4480 |
| 14 | 2026-10-13T14:56:08+00:00 | 2026-10-13T14:56:08.095574+00:00 | 2026-10-13T14:55:11.805000+00:00 | 2026-10-13T14:54:59.805000+00:00 | incremental-20261013t145500-3b0dea | 4500 |
| 15 | 2026-10-13T14:57:08+00:00 | 2026-10-13T14:57:08.006833+00:00 | 2026-10-13T14:57:07.805000+00:00 | 2026-10-13T14:55:11.805000+00:00 | incremental-20261013t145600-0ae0b9 | 4630 |
| 16 | 2026-10-13T14:58:08+00:00 | 2026-10-13T14:58:08.005875+00:00 | 2026-10-13T14:58:07.805000+00:00 | 2026-10-13T14:56:59.805000+00:00 | incremental-20261013t145700-4336eb | 4930 |
| 17 | 2026-10-13T14:59:08+00:00 | 2026-10-13T14:59:08.008536+00:00 | 2026-10-13T14:59:07.805000+00:00 | 2026-10-13T14:57:59.805000+00:00 | incremental-20261013t145800-fee1e2 | 5230 |
| 18 | 2026-10-13T15:00:08+00:00 | 2026-10-13T15:00:08.020594+00:00 | 2026-10-13T15:00:07.805000+00:00 | 2026-10-13T14:59:00.005000+00:00 | incremental-20261013t145900-69eb04 | 5530 |
| 19 | 2026-10-13T15:01:08+00:00 | 2026-10-13T15:01:08.097619+00:00 | 2026-10-13T15:01:08.005000+00:00 | 2026-10-13T14:59:59.805000+00:00 | incremental-20261013t150000-1258b9 | 5831 |
| 20 | 2026-10-13T15:02:08+00:00 | 2026-10-13T15:02:08.009082+00:00 | 2026-10-13T15:02:08.005000+00:00 | 2026-10-13T15:01:00.005000+00:00 | incremental-20261013t150100-540f62 | 6131 |
| 21 | 2026-10-13T15:03:08+00:00 | 2026-10-13T15:03:08.004841+00:00 | 2026-10-13T15:03:07.805000+00:00 | 2026-10-13T15:01:59.805000+00:00 | incremental-20261013t150200-140637 | 6430 |
| 22 | 2026-10-13T15:04:08+00:00 | 2026-10-13T15:04:08.006546+00:00 | 2026-10-13T15:04:07.805000+00:00 | 2026-10-13T15:02:59.805000+00:00 | incremental-20261013t150300-0d93c8 | 6730 |
| 23 | 2026-10-13T15:05:08+00:00 | 2026-10-13T15:05:08.010325+00:00 | 2026-10-13T15:05:07.805000+00:00 | 2026-10-13T15:04:00.005000+00:00 | incremental-20261013t150400-ef408b | 7030 |
| 24 | 2026-10-13T15:06:08+00:00 | 2026-10-13T15:06:08.009065+00:00 | 2026-10-13T15:06:07.805000+00:00 | 2026-10-13T15:04:59.805000+00:00 | incremental-20261013t150500-70c7f7 | 7330 |
| 25 | 2026-10-13T15:07:08+00:00 | 2026-10-13T15:07:08.007297+00:00 | 2026-10-13T15:07:07.805000+00:00 | 2026-10-13T15:05:59.805000+00:00 | incremental-20261013t150600-9fd6d0 | 7630 |
| 26 | 2026-10-13T15:08:08+00:00 | 2026-10-13T15:08:08.008779+00:00 | 2026-10-13T15:08:07.805000+00:00 | 2026-10-13T15:06:59.805000+00:00 | incremental-20261013t150700-21b05a | 7930 |
| 27 | 2026-10-13T15:09:08+00:00 | 2026-10-13T15:09:08.007530+00:00 | 2026-10-13T15:09:07.805000+00:00 | 2026-10-13T15:07:59.805000+00:00 | incremental-20261013t150800-ee3954 | 8230 |
| 28 | 2026-10-13T15:10:08+00:00 | 2026-10-13T15:10:08.007442+00:00 | 2026-10-13T15:10:07.805000+00:00 | 2026-10-13T15:08:59.805000+00:00 | incremental-20261013t150900-d9588a | 8530 |
| 29 | 2026-10-13T15:11:08+00:00 | 2026-10-13T15:11:08.099832+00:00 | 2026-10-13T15:11:08.005000+00:00 | 2026-10-13T15:09:59.805000+00:00 | incremental-20261013t151000-1325dd | 8831 |

## Limitations

- One run on one host: it shows what this stack did once, not a distribution.
- The stream is the seeded generator at 5 events/s with one declared injected pause; real traffic varies.
- Freshness is measured against emitted_at stamped by the producer on this host; producer, Kafka, Flink and PostgreSQL share one clock, so cross-host clock skew is not exercised.
- Samples are taken by the sampler process inside the warehouse-runner container; a sample it could not take counts as missed, which the evaluator reports rather than hides.
- Completeness covers the producer's manifest only (every generated event is valid, so none is declared invalid).
