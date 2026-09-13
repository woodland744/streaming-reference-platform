"""R33 (U14): over one manifest, an incremental run (here with a transient failure and an
in-process retry of its marts stage), a full rebuild and a backfill over the whole span give
identical logical outputs, for every analytics scenario split into two ingestion batches. The
base is published in live mode, so a first batch with unresolved fees, staged reversals or
unknown members still publishes. The plan's live-mode case (an unresolved fee and a staged
reversal resolved by the next batch) has its own test. Checksums per mode are kept as M6 evidence."""

import json
from datetime import timedelta
from pathlib import Path

import pytest

from tests.analytics.test_models_vs_oracle import ANALYTICS
from tests.runner.conftest import EVIDENCE
from tests.runner.support import batches, core, load_batch, load_phase, logical, pointer


def equivalence(db, runner, name, first, second):
    """Publish `first` in full, load `second`, then build it incrementally (with a transient
    failure of the marts stage), as a full rebuild and as a backfill over the whole span; every
    mode must give the same logical output. Returns the base run and the full rebuild's output."""
    load_batch(db, first)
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
    backfill, state = runner.one_shot("backfill", (first_day, last_day + timedelta(days=1)))
    assert state == "published" and pointer(db) == backfill
    outputs = {mode: logical(db, run) for mode, run in
               (("incremental_with_retry", incremental), ("full_rebuild", full), ("backfill", backfill))}
    sums = {mode: core.checksum(rows) for mode, rows in outputs.items()}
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
    return base, outputs["full_rebuild"]


@pytest.mark.parametrize("name", ANALYTICS)
def test_incremental_retry_full_and_backfill_agree(db, make_runner, name):
    first, second = batches(name)
    equivalence(db, make_runner(input_mode="live", sleep=lambda s: None), name, first, second)


def emission(ref, booking, version, status="confirmed"):
    return {"ref": ref, "partition": 0, "event": {
        "event_id": f"lv-{ref}", "event_type": "booking_created" if version == 1 else "booking_updated",
        "booking_id": booking, "booking_version": version, "event_time": f"2026-09-0{version}T10:00:00.000000Z",
        "emitted_at": f"2026-09-0{version}T10:00:01.000000Z", "schema_version": 1,
        "booked_at": "2026-09-01T10:00:00.000000Z", "customer_id": "C1", "property_id": "P1", "status": status,
        "amount_minor": 40000, "currency": "EUR"}}


def fee(entry_id, booking, minor, day, reversed_entry_id=None):
    return {"fee_entry_id": entry_id, "booking_id": booking, "property_id": "P1",
            "entry_type": "reversal" if reversed_entry_id else "earned", "fee_minor": minor, "currency": "EUR",
            "effective_at": f"2026-09-{day:02d}T12:00:00.000000Z", "reversed_entry_id": reversed_entry_id}


def revision(dimension, key, attributes):
    return {"dimension_name": dimension, "natural_key": key, "revision": 1, "valid_from": "2025-01-01T00:00:00.000000Z",
            "recorded_at": "2025-01-01T00:00:00.000000Z", "attributes": attributes}


def test_live_mode_equivalence_with_an_unresolved_fee_and_a_staged_reversal(db, make_runner):
    """U14's live-mode case. The base publishes fee lv-F1 of booking LV2, which has not arrived (an
    unresolved key), and reversal lv-R1 of earned entry lv-F2, which has not arrived (staged). The
    next batch delivers LV2, lv-F2 (500) and a second reversal lv-R2 (400): in commit order R1 (200)
    is accepted and R2 would take the reversed total to 600 > 500, so it is rejected over_reversal.
    Incremental, full rebuild and backfill agree on that."""
    first = ([emission("e1", "LV1", 1)], [revision("customer", "C1", {"segment": "leisure"}),
                                          revision("property", "P1", {"region": "north"})],
             [fee("lv-F1", "LV2", 300, 2), fee("lv-R1", "LV1", -200, 3, "lv-F2")])
    second = ([emission("e2", "LV2", 1)], [], [fee("lv-F2", "LV1", 500, 2), fee("lv-R2", "LV1", -400, 4, "lv-F2")])
    base, rows = equivalence(db, make_runner(input_mode="live", sleep=lambda s: None), "live-mode", first, second)
    with db.connect() as su:
        before = dict(su.execute("SELECT fee_entry_id, decision FROM wh.fee_decision WHERE run_id = %s", (base,)).fetchall())
        unresolved = sorted(su.execute("SELECT kind, key, referenced_by FROM wh.unresolved_keys WHERE run_id = %s",
                                       (base,)).fetchall())
    assert before == {"lv-F1": "accepted", "lv-R1": "staged"}, before
    assert unresolved == [("fee_booking", "LV2", "lv-F1"), ("reversal_parent", "lv-F2", "lv-R1")], unresolved
    decisions = {(d := json.loads(r))["fee_entry_id"]: (d["decision"], d["reason"]) for r in rows["fee_decision"]}
    assert decisions == {"lv-F1": ("accepted", None), "lv-F2": ("accepted", None), "lv-R1": ("accepted", None),
                         "lv-R2": ("rejected", "over_reversal")}, decisions


def test_a_reversal_of_a_newly_arrived_reversal_is_recomputed(db, make_runner):
    """The Z -> Y -> X chain (M6 review): the base has earned X and reversal Z of a Y that has not
    arrived (staged). The next batch delivers Y, a reversal of X. Z's parent is now a reversal, so
    Z is rejected reversal_mismatch; Z's fee group is Y, not X, so the incremental run must take
    the entries whose reversed_entry_id is a new entry too. Every mode agrees."""
    first = ([emission("e1", "LV1", 1)], [revision("customer", "C1", {"segment": "leisure"}),
                                          revision("property", "P1", {"region": "north"})],
             [fee("lv-X", "LV1", 500, 2), fee("lv-Z", "LV1", -100, 4, "lv-Y")])
    second = ([], [], [fee("lv-Y", "LV1", -200, 3, "lv-X")])
    base, rows = equivalence(db, make_runner(input_mode="live", sleep=lambda s: None), "reversal-chain", first, second)
    with db.connect() as su:
        before = dict(su.execute("SELECT fee_entry_id, decision FROM wh.fee_decision WHERE run_id = %s", (base,)).fetchall())
    assert before == {"lv-X": "accepted", "lv-Z": "staged"}, before
    decisions = {(d := json.loads(r))["fee_entry_id"]: (d["decision"], d["reason"]) for r in rows["fee_decision"]}
    assert decisions == {"lv-X": ("accepted", None), "lv-Y": ("accepted", None),
                         "lv-Z": ("rejected", "reversal_mismatch")}, decisions


def test_a_null_key_group_of_the_base_is_carried_unchanged(db, make_runner):
    """carry_forward compares keys null-safely (M6 review). A NULL group key cannot pass a build's
    own not_null tests, so it is planted: the base is published from a variant whose 2026-09-02
    mart group (booking NB2, property P2) has a NULL region. The next batch updates only NB1 (P1,
    2026-09-01), so that group is not affected and the incremental run must copy the row
    unchanged; NOT IN dropped it, since a NULL key is never NOT IN anything. The other group
    equals a full rebuild's."""
    def booking(ref, booking_id, version, prop, day, amount):
        return {"ref": ref, "partition": 0, "event": {
            "event_id": f"nk-{ref}", "event_type": "booking_created" if version == 1 else "booking_updated",
            "booking_id": booking_id, "booking_version": version, "event_time": f"2026-09-0{day}T1{version}:00:00.000000Z",
            "emitted_at": f"2026-09-0{day}T1{version}:00:01.000000Z", "schema_version": 1,
            "booked_at": f"2026-09-0{day}T10:00:00.000000Z", "customer_id": "C1", "property_id": prop,
            "status": "confirmed", "amount_minor": amount, "currency": "EUR"}}

    load_batch(db, ([booking("a1", "NB1", 1, "P1", 1, 1000), booking("b1", "NB2", 1, "P2", 2, 2000)],
                    [revision("customer", "C1", {"segment": "leisure"}), revision("property", "P1", {"region": "north"}),
                     revision("property", "P2", {"region": "south"})], []))

    def null_region(run_id, attempt):
        with db.connect("warehouse_runner") as wh:
            n = wh.execute("UPDATE wh.mart_booking_daily SET region = NULL WHERE run_id = %s AND date = '2026-09-02'",
                           (run_id,)).rowcount
        assert n == 1

    runner = make_runner(input_mode="live", hooks={"publish": null_region}, sleep=lambda s: None)
    base, state = runner.one_shot()
    assert state == "published"
    runner.hooks = {}
    load_batch(db, ([booking("a2", "NB1", 2, "P1", 1, 1500)], [], []))
    incremental, state = runner.one_shot("incremental")
    full, full_state = runner.one_shot("full", rebuild=True)
    assert (state, full_state) == ("published", "published")
    with db.connect() as su:
        def marts(run_id, where):
            return sorted(json.dumps(r, sort_keys=True) for (r,) in su.execute(
                f"SELECT to_jsonb(m) - 'run_id' FROM wh.mart_booking_daily m WHERE run_id = %s AND {where}", (run_id,)))
        carried, planted = marts(incremental, "region IS NULL"), marts(base, "region IS NULL")
        assert carried == planted and len(planted) == 1, (carried, planted)
        recomputed = marts(incremental, "region IS NOT NULL")
        assert recomputed == marts(full, "date = '2026-09-01'") and len(recomputed) == 1, recomputed
