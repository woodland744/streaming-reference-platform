# M7 reference run (U17; R35, R37)

This is the R37 30-minute active-input reference run, as observed once.
- **Command:** `make slo-run`, at commit `df12463` on a clean tree.
- **Header:** `docs/evidence/raw/header-20261013T104857Z.json`, run project `dc-streaming-reference-platform-run-live-20261013t104857z-7ec528`.
- **Raw files:** `docs/evidence/raw/live-reference-20261013T104944Z-2911334/`. They hold `report.json` (every number below), `manifest.json` (the producer's 9,600 event IDs), `ops.log`, `monitoring.json` and `reference.md`.

Everything after "Reference run" is `scripts/render_reference.py` output from `report.json`, unedited.

**Context, read from the raw files:**
- **Stream:** the producer started at 10:50:03 UTC and sent 9,600 events at 5 events/s. The declared pause stopped it after event 4500 (at about 11:05:03) for 90 s.
- **Window:** it was frozen at 10:50:08 (definition SHA-256 below). Its first sample was scheduled two minutes after the stream started, so startup is never scheduled; no other exclusion was declared.
- **The pause is counted, not excluded:** slot 14 (11:06:03) saw a source 57 s old and is the one stale source sample. Slot 15 saw an analytical age of 117 s, under the 120 s threshold.
- **Analytical age:** 63 s on every other slot. The phase between the sampler and the runner's minute-aligned ticks was fixed. Each sample, at 3 s past the minute, came before that minute's run had built and published, so it saw the previous minute's run: 60 s plus 3 s.
- **Monitoring check mid-run:** passed. Every Prometheus target was up and every Grafana panel query returned a series (`monitoring.json`).
- **Result as observed:** both freshness objectives passed (source 29/30, analytical 30/30). Completeness was 9,600/9,600 at batch closure plus 60 s, uniqueness had 0 duplicates, and referential integrity had 0 unresolved keys and 0 orphan fees.

An earlier attempt at `b5ec8c2` sampled the full window, but its script lost the evaluation. `docker compose ps` skips exited containers, and that was fixed in `df12463`. Its samples went with the run project's teardown, so it is not evidence.

---

# Reference run 20261013T104944Z-2911334

Window `reference-20261013T104944Z-2911334`, frozen at 2026-10-13T10:50:08.962873+00:00 with definition SHA-256 `76f08163b0ee83448e12387525150a0c262213eeaac4727bde7b5381b93d8d98`; every sample was taken after the freeze: True.

Stream: seed 31, 9600 generated events at 5 events/s, started 1791888603 (epoch s), topic `booking-live-reference-20261013T104944Z-2911334`, Flink job `77e45eb7cd2d0ab17a96dd279cedc929`.

Definition:

```json
{
 "description": "R37 reference run: 30 one-minute samples of an active 5 events/s stream. Startup is excluded by scheduling the first sample 2 minutes after the producer starts; one injected pause is declared (scripts/reference_run.sh fills in its time) and counts against the objectives.",
 "exclusions": [],
 "first_sample_at": "2026-10-13T10:52:03+00:00",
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

**Result as observed: passed.**

## source freshness

Threshold 30 s, objective 29/30: 29 good of 30 counted samples (0 excluded), missed 0, bad {'missed': 0, 'empty': 0, 'stale': 1}: **passed**.

Rolling alerts: none.

| slot | scheduled | good | reason | age (s) |
|---|---|---|---|---|
| 0 | 2026-10-13T10:52:03+00:00 | True |  | 0.0 |
| 1 | 2026-10-13T10:53:03+00:00 | True |  | 0.2 |
| 2 | 2026-10-13T10:54:03+00:00 | True |  | 0.1 |
| 3 | 2026-10-13T10:55:03+00:00 | True |  | 0.2 |
| 4 | 2026-10-13T10:56:03+00:00 | True |  | 0.2 |
| 5 | 2026-10-13T10:57:03+00:00 | True |  | 0.0 |
| 6 | 2026-10-13T10:58:03+00:00 | True |  | 0.3 |
| 7 | 2026-10-13T10:59:03+00:00 | True |  | 0.0 |
| 8 | 2026-10-13T11:00:03+00:00 | True |  | 0.2 |
| 9 | 2026-10-13T11:01:03+00:00 | True |  | 0.0 |
| 10 | 2026-10-13T11:02:03+00:00 | True |  | 0.2 |
| 11 | 2026-10-13T11:03:03+00:00 | True |  | 0.0 |
| 12 | 2026-10-13T11:04:03+00:00 | True |  | 0.3 |
| 13 | 2026-10-13T11:05:03+00:00 | True |  | 0.2 |
| 14 | 2026-10-13T11:06:03+00:00 | False | stale | 57.2 |
| 15 | 2026-10-13T11:07:03+00:00 | True |  | 0.2 |
| 16 | 2026-10-13T11:08:03+00:00 | True |  | 0.1 |
| 17 | 2026-10-13T11:09:03+00:00 | True |  | 0.3 |
| 18 | 2026-10-13T11:10:03+00:00 | True |  | 0.2 |
| 19 | 2026-10-13T11:11:03+00:00 | True |  | 0.2 |
| 20 | 2026-10-13T11:12:03+00:00 | True |  | 0.3 |
| 21 | 2026-10-13T11:13:03+00:00 | True |  | 0.3 |
| 22 | 2026-10-13T11:14:03+00:00 | True |  | 0.1 |
| 23 | 2026-10-13T11:15:03+00:00 | True |  | 0.3 |
| 24 | 2026-10-13T11:16:03+00:00 | True |  | 0.2 |
| 25 | 2026-10-13T11:17:03+00:00 | True |  | 0.3 |
| 26 | 2026-10-13T11:18:03+00:00 | True |  | 0.2 |
| 27 | 2026-10-13T11:19:03+00:00 | True |  | 0.0 |
| 28 | 2026-10-13T11:20:03+00:00 | True |  | 0.2 |
| 29 | 2026-10-13T11:21:03+00:00 | True |  | 0.3 |

## analytical freshness

Threshold 120 s, objective 29/30: 30 good of 30 counted samples (0 excluded), missed 0, bad {'missed': 0, 'empty': 0, 'stale': 0}: **passed**.

Rolling alerts: none.

| slot | scheduled | good | reason | age (s) |
|---|---|---|---|---|
| 0 | 2026-10-13T10:52:03+00:00 | True |  | 63.2 |
| 1 | 2026-10-13T10:53:03+00:00 | True |  | 63.2 |
| 2 | 2026-10-13T10:54:03+00:00 | True |  | 63.3 |
| 3 | 2026-10-13T10:55:03+00:00 | True |  | 63.2 |
| 4 | 2026-10-13T10:56:03+00:00 | True |  | 63.2 |
| 5 | 2026-10-13T10:57:03+00:00 | True |  | 63.2 |
| 6 | 2026-10-13T10:58:03+00:00 | True |  | 63.3 |
| 7 | 2026-10-13T10:59:03+00:00 | True |  | 63.2 |
| 8 | 2026-10-13T11:00:03+00:00 | True |  | 63.0 |
| 9 | 2026-10-13T11:01:03+00:00 | True |  | 63.2 |
| 10 | 2026-10-13T11:02:03+00:00 | True |  | 63.0 |
| 11 | 2026-10-13T11:03:03+00:00 | True |  | 63.2 |
| 12 | 2026-10-13T11:04:03+00:00 | True |  | 63.3 |
| 13 | 2026-10-13T11:05:03+00:00 | True |  | 63.2 |
| 14 | 2026-10-13T11:06:03+00:00 | True |  | 63.2 |
| 15 | 2026-10-13T11:07:03+00:00 | True |  | 117.2 |
| 16 | 2026-10-13T11:08:03+00:00 | True |  | 63.3 |
| 17 | 2026-10-13T11:09:03+00:00 | True |  | 63.1 |
| 18 | 2026-10-13T11:10:03+00:00 | True |  | 63.2 |
| 19 | 2026-10-13T11:11:03+00:00 | True |  | 63.2 |
| 20 | 2026-10-13T11:12:03+00:00 | True |  | 63.3 |
| 21 | 2026-10-13T11:13:03+00:00 | True |  | 63.3 |
| 22 | 2026-10-13T11:14:03+00:00 | True |  | 63.3 |
| 23 | 2026-10-13T11:15:03+00:00 | True |  | 63.1 |
| 24 | 2026-10-13T11:16:03+00:00 | True |  | 63.2 |
| 25 | 2026-10-13T11:17:03+00:00 | True |  | 63.3 |
| 26 | 2026-10-13T11:18:03+00:00 | True |  | 63.2 |
| 27 | 2026-10-13T11:19:03+00:00 | True |  | 63.2 |
| 28 | 2026-10-13T11:20:03+00:00 | True |  | 63.2 |
| 29 | 2026-10-13T11:21:03+00:00 | True |  | 63.3 |

## Data checks

- completeness: **passed**, {"numerator": 9600, "denominator": 9600, "missing": [], "deadline": "2026-10-13T11:24:35.805501+00:00"}
- uniqueness: **passed**, {"ledger_duplicates": 0, "fact_duplicates": 0}
- referential integrity: **passed**, {"unresolved": 0, "orphan_fees": 0}

## Raw samples

| slot | scheduled | sampled | source newest | analytical newest | run | ledger rows |
|---|---|---|---|---|---|---|
| 0 | 2026-10-13T10:52:03+00:00 | 2026-10-13T10:52:03.049674+00:00 | 2026-10-13T10:52:03.005000+00:00 | 2026-10-13T10:50:59.805000+00:00 | live-20261013t105100-fe32bc | 586 |
| 1 | 2026-10-13T10:53:03+00:00 | 2026-10-13T10:53:03.053844+00:00 | 2026-10-13T10:53:02.805000+00:00 | 2026-10-13T10:51:59.805000+00:00 | incremental-20261013t105200-5ec40b | 885 |
| 2 | 2026-10-13T10:54:03+00:00 | 2026-10-13T10:54:03.055391+00:00 | 2026-10-13T10:54:03.005000+00:00 | 2026-10-13T10:52:59.805000+00:00 | incremental-20261013t105300-2f996a | 1186 |
| 3 | 2026-10-13T10:55:03+00:00 | 2026-10-13T10:55:03.049439+00:00 | 2026-10-13T10:55:02.805000+00:00 | 2026-10-13T10:53:59.805000+00:00 | incremental-20261013t105400-c6de9b | 1485 |
| 4 | 2026-10-13T10:56:03+00:00 | 2026-10-13T10:56:03.049738+00:00 | 2026-10-13T10:56:02.805000+00:00 | 2026-10-13T10:54:59.805000+00:00 | incremental-20261013t105500-a72491 | 1785 |
| 5 | 2026-10-13T10:57:03+00:00 | 2026-10-13T10:57:03.049799+00:00 | 2026-10-13T10:57:03.005000+00:00 | 2026-10-13T10:55:59.805000+00:00 | incremental-20261013t105600-75fd5f | 2086 |
| 6 | 2026-10-13T10:58:03+00:00 | 2026-10-13T10:58:03.063936+00:00 | 2026-10-13T10:58:02.805000+00:00 | 2026-10-13T10:56:59.805000+00:00 | incremental-20261013t105700-3ac78d | 2385 |
| 7 | 2026-10-13T10:59:03+00:00 | 2026-10-13T10:59:03.052632+00:00 | 2026-10-13T10:59:03.005000+00:00 | 2026-10-13T10:57:59.805000+00:00 | incremental-20261013t105800-47b996 | 2686 |
| 8 | 2026-10-13T11:00:03+00:00 | 2026-10-13T11:00:03.053233+00:00 | 2026-10-13T11:00:02.805000+00:00 | 2026-10-13T10:59:00.005000+00:00 | incremental-20261013t105900-acfa3d | 2985 |
| 9 | 2026-10-13T11:01:03+00:00 | 2026-10-13T11:01:03.049278+00:00 | 2026-10-13T11:01:03.005000+00:00 | 2026-10-13T10:59:59.805000+00:00 | incremental-20261013t110000-699655 | 3286 |
| 10 | 2026-10-13T11:02:03+00:00 | 2026-10-13T11:02:03.049725+00:00 | 2026-10-13T11:02:02.805000+00:00 | 2026-10-13T11:01:00.005000+00:00 | incremental-20261013t110100-41a384 | 3585 |
| 11 | 2026-10-13T11:03:03+00:00 | 2026-10-13T11:03:03.052971+00:00 | 2026-10-13T11:03:03.005000+00:00 | 2026-10-13T11:01:59.805000+00:00 | incremental-20261013t110200-e4b30c | 3886 |
| 12 | 2026-10-13T11:04:03+00:00 | 2026-10-13T11:04:03.056924+00:00 | 2026-10-13T11:04:02.805000+00:00 | 2026-10-13T11:02:59.805000+00:00 | incremental-20261013t110300-2930de | 4185 |
| 13 | 2026-10-13T11:05:03+00:00 | 2026-10-13T11:05:03.053710+00:00 | 2026-10-13T11:05:02.805000+00:00 | 2026-10-13T11:03:59.805000+00:00 | incremental-20261013t110400-c620c4 | 4485 |
| 14 | 2026-10-13T11:06:03+00:00 | 2026-10-13T11:06:03.051218+00:00 | 2026-10-13T11:05:05.805000+00:00 | 2026-10-13T11:04:59.805000+00:00 | incremental-20261013t110500-21e904 | 4500 |
| 15 | 2026-10-13T11:07:03+00:00 | 2026-10-13T11:07:03.053148+00:00 | 2026-10-13T11:07:02.805000+00:00 | 2026-10-13T11:05:05.805000+00:00 | incremental-20261013t110600-4d9837 | 4635 |
| 16 | 2026-10-13T11:08:03+00:00 | 2026-10-13T11:08:03.056408+00:00 | 2026-10-13T11:08:03.005000+00:00 | 2026-10-13T11:06:59.805000+00:00 | incremental-20261013t110700-257224 | 4936 |
| 17 | 2026-10-13T11:09:03+00:00 | 2026-10-13T11:09:03.056223+00:00 | 2026-10-13T11:09:02.805000+00:00 | 2026-10-13T11:08:00.005000+00:00 | incremental-20261013t110800-dde66c | 5235 |
| 18 | 2026-10-13T11:10:03+00:00 | 2026-10-13T11:10:03.050778+00:00 | 2026-10-13T11:10:02.805000+00:00 | 2026-10-13T11:08:59.805000+00:00 | incremental-20261013t110900-098115 | 5535 |
| 19 | 2026-10-13T11:11:03+00:00 | 2026-10-13T11:11:03.049032+00:00 | 2026-10-13T11:11:02.805000+00:00 | 2026-10-13T11:09:59.805000+00:00 | incremental-20261013t111000-f88f08 | 5835 |
| 20 | 2026-10-13T11:12:03+00:00 | 2026-10-13T11:12:03.065134+00:00 | 2026-10-13T11:12:02.805000+00:00 | 2026-10-13T11:10:59.805000+00:00 | incremental-20261013t111100-41e2ba | 6135 |
| 21 | 2026-10-13T11:13:03+00:00 | 2026-10-13T11:13:03.062959+00:00 | 2026-10-13T11:13:02.805000+00:00 | 2026-10-13T11:11:59.805000+00:00 | incremental-20261013t111200-39079d | 6435 |
| 22 | 2026-10-13T11:14:03+00:00 | 2026-10-13T11:14:03.057179+00:00 | 2026-10-13T11:14:03.005000+00:00 | 2026-10-13T11:12:59.805000+00:00 | incremental-20261013t111300-19293d | 6736 |
| 23 | 2026-10-13T11:15:03+00:00 | 2026-10-13T11:15:03.057151+00:00 | 2026-10-13T11:15:02.805000+00:00 | 2026-10-13T11:14:00.005000+00:00 | incremental-20261013t111400-3fa93b | 7035 |
| 24 | 2026-10-13T11:16:03+00:00 | 2026-10-13T11:16:03.052872+00:00 | 2026-10-13T11:16:02.805000+00:00 | 2026-10-13T11:14:59.805000+00:00 | incremental-20261013t111500-56d7b6 | 7335 |
| 25 | 2026-10-13T11:17:03+00:00 | 2026-10-13T11:17:03.062757+00:00 | 2026-10-13T11:17:02.805000+00:00 | 2026-10-13T11:15:59.805000+00:00 | incremental-20261013t111600-c87283 | 7635 |
| 26 | 2026-10-13T11:18:03+00:00 | 2026-10-13T11:18:03.053418+00:00 | 2026-10-13T11:18:02.805000+00:00 | 2026-10-13T11:16:59.805000+00:00 | incremental-20261013t111700-69d08f | 7935 |
| 27 | 2026-10-13T11:19:03+00:00 | 2026-10-13T11:19:03.051027+00:00 | 2026-10-13T11:19:03.005000+00:00 | 2026-10-13T11:17:59.805000+00:00 | incremental-20261013t111800-545b8b | 8236 |
| 28 | 2026-10-13T11:20:03+00:00 | 2026-10-13T11:20:03.051679+00:00 | 2026-10-13T11:20:02.805000+00:00 | 2026-10-13T11:18:59.805000+00:00 | incremental-20261013t111900-d40ac0 | 8535 |
| 29 | 2026-10-13T11:21:03+00:00 | 2026-10-13T11:21:03.063475+00:00 | 2026-10-13T11:21:02.805000+00:00 | 2026-10-13T11:19:59.805000+00:00 | incremental-20261013t112000-8ce24e | 8835 |

## Limitations

- One run on one host: it shows what this stack did once, not a distribution.
- The stream is the seeded generator at 5 events/s with one declared injected pause; real traffic varies.
- Freshness is measured against emitted_at stamped by the producer on this host; producer, Kafka, Flink and PostgreSQL share one clock, so cross-host clock skew is not exercised.
- Samples are taken by the sampler process inside the warehouse-runner container; a sample it could not take counts as missed, which the evaluator reports rather than hides.
- Completeness covers the producer's manifest only (every generated event is valid, so none is declared invalid).
