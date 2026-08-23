"""R33 (U14): over one manifest, an incremental run (here with a transient failure and an
in-process retry of its marts stage), a full rebuild and a backfill over the whole span give
identical logical outputs, for every analytics scenario split into two ingestion batches. The
base is published in live mode, so a first batch with unresolved fees, staged reversals or
unknown members still publishes (the live-mode equivalence of U14). Checksums per mode are kept
as M6 evidence."""

import json
from pathlib import Path

import pytest

from tests.analytics.test_models_vs_oracle import ANALYTICS
from tests.runner.conftest import EVIDENCE
from tests.runner.support import batches, checksum, core, load_batch, logical, pointer


@pytest.mark.parametrize("name", ANALYTICS)
def test_incremental_retry_full_and_backfill_agree(db, make_runner, name):
    first, second = batches(name)
    load_batch(db, first)
    runner = make_runner(input_mode="live", sleep=lambda s: None)
    base, state = runner.one_shot("full")
    assert state == "published"
    load_batch(db, second)

    def transient_once(run_id, attempt):
        if attempt == 1:
            raise core.StageError("transient", "terminating connection due to administrator command")

    runner.hooks = {"marts": transient_once}
    incremental, state = runner.one_shot("incremental")
    assert state == "published"
    runner.hooks = {}
    full, state = runner.one_shot("full", rebuild=True)
    assert state == "published"
    with db.connect() as su:
        first_day, last_day = su.execute(
            "SELECT min(d), max(d) FROM (SELECT (booked_at AT TIME ZONE 'UTC')::date d FROM wh.fct_booking WHERE run_id = %(r)s "
            "UNION ALL SELECT (effective_at AT TIME ZONE 'UTC')::date FROM wh.fct_booking_fee WHERE run_id = %(r)s) x",
            {"r": full}).fetchone()
    from datetime import timedelta
    backfill, state = runner.one_shot("backfill", (first_day, last_day + timedelta(days=1)))
    assert state == "published" and pointer(db) == backfill
    outputs = {mode: logical(db, run) for mode, run in
               (("incremental_with_retry", incremental), ("full_rebuild", full), ("backfill", backfill))}
    sums = {mode: checksum(rows) for mode, rows in outputs.items()}
    if EVIDENCE:
        out = Path(EVIDENCE) / "equivalence"
        out.mkdir(parents=True, exist_ok=True)
        (out / f"{name}.json").write_text(json.dumps(
            {"base": base, "runs": {"incremental_with_retry": incremental, "full_rebuild": full, "backfill": backfill},
             "checksums": sums, "rows": {t: len(r) for t, r in outputs["full_rebuild"].items()}}, indent=1) + "\n")
    with db.connect() as su:
        retried = su.execute("SELECT attempt, status FROM ops.stage WHERE run_id = %s AND stage = 'marts' ORDER BY attempt",
                             (incremental,)).fetchall()
        hashes = {h for (h,) in su.execute("SELECT manifest_hash FROM ops.run WHERE run_id IN (%s, %s, %s)",
                                           (incremental, full, backfill))}
    assert retried == [(1, "failed"), (2, "succeeded")] and len(hashes) == 1
    for table in outputs["full_rebuild"]:
        assert outputs["incremental_with_retry"][table] == outputs["full_rebuild"][table], (name, table, "incremental")
        assert outputs["backfill"][table] == outputs["full_rebuild"][table], (name, table, "backfill")
    assert len(set(sums.values())) == 1
