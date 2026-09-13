---
title: A manifest hash built as one string in PL/pgSQL killed the PostgreSQL backend at 500,000 events
date: 2026-10-13
category: performance-issues
module: database/migrations (ops.seal_manifest, 0018_manifest_digest.sql)
problem_type: performance_issue
component: database
symptoms:
  - "Sealing the 500,000-event benchmark manifest killed the PostgreSQL backend and the server went into recovery"
  - "Every fixture-sized test and the 30-minute reference run had passed with the same function"
root_cause: memory_leak
resolution_type: migration
severity: high
tags: [postgresql, plpgsql, memory, sha256, string-agg, bounded-memory, scale, mutation-testing]
---

# A manifest hash built as one string in PL/pgSQL killed the PostgreSQL backend at 500,000 events

## Problem

`ops.seal_manifest` (migration 0007) hashed a run's manifest by building one text value of every sorted manifest line: ledger event IDs and envelope hashes, dimension and fee entries. It then called SHA-256 on that value. With intermediate copies, that was tens of MB inside a PostgreSQL container capped at 384 MiB (KTD17). Every correctness test used fixtures of tens of rows, and the 30-minute reference run produced about 9,000 events, so nothing exercised the size. The first M7 query-experiment build sealed the 500,000-event dataset, killed the backend, and put the server into recovery (`docs/evidence/m7-query-benchmark.md`; plan KTD75). A live stack running for days would grow its manifest to the same size.

## What Didn't Work

- **Testing correctness at fixture scale only.** The hash was exactly right, and its memory was proportional to the input.
- **Container headroom.** The 384 MiB limit (KTD17) is deliberately tight, so a per-call allocation that grows with history will cross it eventually.

## Solution

Migration `0018_manifest_digest.sql`, hash v2:
1. Each part (ledger, dimensions, fees) is streamed in sort order by a PL/pgSQL loop that holds at most one chunk of 10,000 lines.
2. Each chunk is reduced to its SHA-256 digest. A part is the newline-joined chunk digests.
3. The manifest hash is SHA-256 of the three parts joined by `--` lines, as before. Content, sort order and the empty-input hash are unchanged.
4. The helpers (`ops.manifest_part`, `ops.manifest_stream_part`, `ops.manifest_digest`) are executable by no login role, and `seal_manifest` keeps its `pg_catalog, pg_temp` path.

Hashes are only ever compared between runs sealed by the same definition (retries, backfill copies, check runs, replay baselines), so changing the definition breaks no comparison.

`tests/db/test_manifest.py` recomputes v2 independently in Python at chunk size 2, across a partial chunk, an exact multiple and several chunks. The M7 control mutates the chunk's line separator, which that recomputation catches. A mutation of the flush point was rejected as a control: chunking is deterministic whatever the flush point, so such a mutation survives and proves nothing.

## Why This Works

Memory per call is now bounded by the chunk size, not by history. A chunked digest is still a pure function of the sorted content, so retries and copies still agree. The independent recomputation pins the exact definition, and the chosen control is one the test can actually see.

## Prevention

- Any function that aggregates a growing history (`string_agg`, `array_agg`, building a value in a loop) must be bounded by a chunk or a stream, and tested once at the largest volume the release claims, inside its real memory limit.
- A hash format change needs a version marker on the stored hash before mixed versions can ever meet. That marker is a v0.1.1 follow-up, tracked in the workspace `DC/STATUS.md`.
- Choose mutation controls the oracle can observe. If a mutation cannot change the output, it is not a control.

## Related Issues

- `docs/solutions/performance-issues/docker-default-swap-hides-memory-limit-breaches.md`: why the tight PostgreSQL limit exists and stays.
- Plan KTD17, KTD51, KTD75; `docs/evidence/m7-query-benchmark.md`.
