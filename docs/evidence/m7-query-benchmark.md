# M7 query experiment (U18; R38)

This is the R38 before/after experiment, as observed once.
- **Command:** `make benchmark-query`, at commit `649099c` on a clean tree.
- **Header:** `docs/evidence/raw/header-20261013T142612Z.json`, run project `dc-streaming-reference-platform-run-benchmark-20261013t142612z-1e16e7`.
- **Raw files:** `docs/evidence/raw/m7/benchmark-20261013T142612Z/benchmark.json`, which holds every plan, timing and size.

Everything after "Query experiment" is `scripts/render_benchmark.py` output from that file, unedited.

**Corrected in place (release review, KTD76):** the first rendering's p90 used Python's exclusive quantile method. With five cold runs that method extrapolates past the maximum. Every statistic below is now recomputed from the raw `timings_ms` by the renderer at `d86d490`, with the inclusive method. The earlier rendering is kept as `benchmark-v1.md` in the raw directory. The plans and their buffer counts were measured warm, after each phase's timed runs.
- It states what was observed. It does not claim the change improves anything, and it does not translate anything into cost.
- The build-stage timings of the publication are in `benchmark.json` (`build_stages`).
- The host load average is part of the record. Other teams' stacks were running on the same host, so the timings carry that noise.

Two earlier attempts found defects that are now fixed, and neither is evidence.
1. **Sealing (KTD75):** sealing the 500,000-event manifest killed the PostgreSQL backend, because the old hash built one string of every line. The hash is now chunked.
2. **The fee fact (KTD73):** the full build spent more than 20 minutes in `fct_booking_fee`. A select-list `EXISTS` scanned every booking fact for each fee. It is now a join.

---

# Query experiment

Dataset: seed 41, 500000 events, 700 dimension revisions, 179803 fee entries; SHA-256 `a3173c3183b3fa491291873ee939c1598efc79bbb08a9e237b1690d126c1d0b7`; load outcomes {'applied': 500000}.

Load 450 s, full warehouse build and publication 77 s (run `fixture-20261013t143512-b7328e`).

Change (applied between the phases):

```sql
-- The one change of the R38 query experiment (U18, KTD73), applied only by
-- scripts/benchmark_query.py to its own database, never by database/migrate.py: an index matching
-- the filtered booking query's predicates (run, currency, booking time).
CREATE INDEX fct_booking_run_currency_booked_at ON wh.fct_booking (run_id, currency, booked_at);
```

Results identical before and after the change: booking_by_region yes, fee_trend yes.

## Before the change

Host load average (1, 5, 15 min): 7.86 5.50 3.80.

| relation | table bytes | index bytes | rows (estimate) |
|---|---|---|---|
| fct_booking | 48758784 | 2179072 | 299814 |
| mart_fee_daily | 8192 | 16384 | 36 |

### booking_by_region (`sql/metrics/detail.sql`)

Parameters: {"currency": "EUR", "date_from": "2026-09-01", "date_to": "2026-09-01", "extra": {"row_limit": 1000}, "regions": ["north", "south"]}; result checksum `b397ea1c4f71b95e14b512f22b8856a6909d36d26caceff5c4823d8af47279bf`.

| runs | n | min ms | median ms | p90 ms | max ms |
|---|---|---|---|---|---|
| cold | 5 | 123.18 | 175.61 | 242.25 | 285.40 |
| warm | 20 | 108.47 | 203.39 | 280.19 | 370.93 |

Plan (EXPLAIN ANALYZE, BUFFERS, measured warm): execution 128.617 ms, planning 0.155 ms.

| node | relation or index | shared hit | shared read |
|---|---|---|---|
| Limit |  | 5953 | 0 |
| Sort |  | 5953 | 0 |
| WindowAgg |  | 5953 | 0 |
| Nested Loop |  | 5953 | 0 |
| Seq Scan | fct_booking | 5952 | 0 |
| Materialize |  | 1 | 0 |
| Seq Scan | publication | 1 | 0 |

Raw timings (ms): {"cold": [285.4, 177.522, 135.725, 123.179, 175.608], "warm": [206.977, 175.845, 121.618, 204.679, 168.097, 153.343, 145.877, 108.469, 117.374, 170.71, 206.163, 270.156, 213.133, 201.234, 294.262, 278.623, 202.106, 223.938, 370.932, 205.992]}

### fee_trend (`sql/metrics/daily_trend_fee.sql`)

Parameters: {"currency": "EUR", "date_from": "2026-09-01", "date_to": "2026-09-05", "regions": null}; result checksum `9c720bf3f3dcced6156a6bac0df835d1a63e98c9f46a26f0cd4bdcfeae486961`.

| runs | n | min ms | median ms | p90 ms | max ms |
|---|---|---|---|---|---|
| cold | 5 | 1.47 | 1.80 | 61.04 | 99.50 |
| warm | 20 | 0.05 | 0.09 | 0.20 | 1.67 |

Plan (EXPLAIN ANALYZE, BUFFERS, measured warm): execution 0.05 ms, planning 0.045 ms.

| node | relation or index | shared hit | shared read |
|---|---|---|---|
| Sort |  | 2 | 0 |
| Aggregate |  | 2 | 0 |
| Nested Loop |  | 2 | 0 |
| Seq Scan | mart_fee_daily | 1 | 0 |
| Materialize |  | 1 | 0 |
| Seq Scan | publication | 1 | 0 |

Raw timings (ms): {"cold": [99.503, 3.348, 1.804, 1.474, 1.768], "warm": [1.674, 0.271, 0.194, 0.151, 0.135, 0.171, 0.108, 0.093, 0.086, 0.087, 0.196, 0.063, 0.076, 0.058, 0.064, 0.053, 0.051, 0.051, 0.05, 0.052]}

## After the change

Host load average (1, 5, 15 min): 8.24 5.84 3.97.

| relation | table bytes | index bytes | rows (estimate) |
|---|---|---|---|
| fct_booking | 48758784 | 22544384 | 299814 |
| mart_fee_daily | 8192 | 16384 | 36 |

### booking_by_region (`sql/metrics/detail.sql`)

Parameters: {"currency": "EUR", "date_from": "2026-09-01", "date_to": "2026-09-01", "extra": {"row_limit": 1000}, "regions": ["north", "south"]}; result checksum `b397ea1c4f71b95e14b512f22b8856a6909d36d26caceff5c4823d8af47279bf`.

| runs | n | min ms | median ms | p90 ms | max ms |
|---|---|---|---|---|---|
| cold | 5 | 115.01 | 159.82 | 259.87 | 320.52 |
| warm | 20 | 40.08 | 93.26 | 115.90 | 156.13 |

Plan (EXPLAIN ANALYZE, BUFFERS, measured warm): execution 151.989 ms, planning 0.186 ms.

| node | relation or index | shared hit | shared read |
|---|---|---|---|
| Limit |  | 5831 | 0 |
| Sort |  | 5831 | 0 |
| WindowAgg |  | 5831 | 0 |
| Nested Loop |  | 5831 | 0 |
| Bitmap Heap Scan | fct_booking | 5830 | 0 |
| Bitmap Index Scan | fct_booking_run_currency_booked_at | 714 | 0 |
| Materialize |  | 1 | 0 |
| Seq Scan | publication | 1 | 0 |

Raw timings (ms): {"cold": [320.516, 132.14, 168.902, 115.007, 159.815], "warm": [115.088, 100.548, 98.604, 101.394, 156.127, 122.542, 115.157, 97.968, 90.704, 90.686, 83.733, 40.081, 83.566, 91.141, 90.219, 89.427, 89.618, 95.994, 95.372, 44.893]}

### fee_trend (`sql/metrics/daily_trend_fee.sql`)

Parameters: {"currency": "EUR", "date_from": "2026-09-01", "date_to": "2026-09-05", "regions": null}; result checksum `9c720bf3f3dcced6156a6bac0df835d1a63e98c9f46a26f0cd4bdcfeae486961`.

| runs | n | min ms | median ms | p90 ms | max ms |
|---|---|---|---|---|---|
| cold | 5 | 1.48 | 1.97 | 30.99 | 50.20 |
| warm | 20 | 0.12 | 0.22 | 0.58 | 3.86 |

Plan (EXPLAIN ANALYZE, BUFFERS, measured warm): execution 0.079 ms, planning 0.153 ms.

| node | relation or index | shared hit | shared read |
|---|---|---|---|
| Sort |  | 2 | 0 |
| Aggregate |  | 2 | 0 |
| Nested Loop |  | 2 | 0 |
| Seq Scan | mart_fee_daily | 1 | 0 |
| Materialize |  | 1 | 0 |
| Seq Scan | publication | 1 | 0 |

Raw timings (ms): {"cold": [2.187, 1.968, 1.477, 1.547, 50.197], "warm": [3.864, 0.953, 0.535, 0.302, 0.296, 0.373, 0.23, 0.217, 0.219, 0.278, 0.479, 0.147, 0.127, 0.123, 0.126, 0.125, 0.119, 0.119, 0.119, 0.118]}

## Limitations

- One host, one run of each phase: the distributions are of repeated queries within that run.
- "Cold" is the first execution on a fresh connection: PostgreSQL's shared buffers and the OS page cache are not cleared (that needs a server restart or host privileges), so a cold run may still hit cached pages. The plans and their buffer counts were measured warm, after each phase's timed runs.
- The planner's costs and these timings are local observations; they are not cloud prices or savings.
- The dataset is seeded and synthetic (the generator's 500 customers, 200 properties, three currencies).
