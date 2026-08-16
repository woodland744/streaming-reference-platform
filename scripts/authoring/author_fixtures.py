"""Generate scenarios/*.json and booking-analytics/fixtures/**.json (U4). It expands compact
event tuples and writes the hand-typed expectations as given. No rule of the system under
test is computed here: every expected booking row, rejection, late identity, mart row and
metric below was worked out by hand from the requirement rules and typed in.
ASCII-only (see README.md here). Usage: python scripts/authoring/author_fixtures.py REPO_ROOT

Rule for every helper here: it computes no rule of the system under test, and it imports only
the Python standard library, never producer/, flink/, rfc8785 or jsonschema
(tests/python/test_fixture_generators.py enforces both the imports and byte equality).
"""
import json, os, sys
from datetime import datetime, timedelta

ROOT = sys.argv[1]
OPEN_END = "9999-12-31T00:00:00.000000Z"


def ts(s):
    return s + ".000000Z" if len(s) == 19 else s


STATUS = {"booking_created": "confirmed", "booking_updated": "confirmed",
          "booking_cancelled": "cancelled", "booking_deleted": "deleted"}
SHORT = {"c": "booking_created", "u": "booking_updated", "x": "booking_cancelled", "d": "booking_deleted"}


def plus_one_second(t):
    return (datetime.strptime(t, "%Y-%m-%dT%H:%M:%S") + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%S")


def ev(ref, event_id, kind, booking, version, event_time, booked_at, amount, currency="EUR",
       customer="C1", prop="P1", partition=0, phase=None, emitted_at=None, set=None, **overrides):
    """One structured emission; `set` and keyword overrides replace envelope fields verbatim."""
    event_type = SHORT[kind]
    event = {
        "event_id": event_id, "event_type": event_type, "booking_id": booking, "booking_version": version,
        "event_time": ts(event_time), "emitted_at": ts(emitted_at or plus_one_second(event_time)),
        "schema_version": 1, "booked_at": ts(booked_at), "customer_id": customer, "property_id": prop,
        "status": STATUS[event_type], "amount_minor": amount, "currency": currency,
    }
    event.update(overrides)
    event.update(set or {})
    e = {"ref": ref, "partition": partition, "event": event}
    if phase:
        e["phase"] = phase
    return e


def again(ref, emission):
    """An identical re-delivery of an earlier emission."""
    e = {k: v for k, v in emission.items() if k != "ref"}
    return {"ref": ref, **e}


def raw(ref, text, partition=0):
    return {"ref": ref, "partition": partition, "raw": text}


def row(booking, version, status, amount, currency, booked_at, event_ref, customer="C1", prop="P1"):
    return {"booking_id": booking, "booking_version": version, "status": status, "amount_minor": amount,
            "currency": currency, "booked_at": ts(booked_at), "customer_id": customer, "property_id": prop,
            "event_ref": event_ref}


def write(path, doc):
    full = os.path.join(ROOT, path)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=2, ensure_ascii=True)
        f.write("\n")


def scenario(name, description, covers, emissions, accepted, retries=(), rejected=(), late=(),
             bookings=(), config=None, analytics=False, extra=None, barriers=(), late_possible=()):
    """`late` lists emissions that are late whatever the cross-partition read order;
    `late_possible` lists those whose lateness depends on read order or source idleness."""
    doc = {"scenario": name, "description": description, "covers": covers,
           "config": config or {"base": "default"}, "analytics": analytics,
           "emissions": emissions, "barriers": list(barriers),
           "expected": {"accepted": list(accepted), "retries": list(retries), "rejected": list(rejected),
                        "late": list(late), "late_possible": list(late_possible), "bookings": list(bookings)}}
    if extra:
        doc["expected"].update(extra)
    write(f"scenarios/{name}.json", doc)


write("scenarios/config/default.json", {
    "description": "Default scenario configuration (KTD6, KTD7). Durations in milliseconds.",
    "window_size_ms": 60000, "watermark_delay_ms": 10000, "allowed_lateness_ms": 30000,
    "idle_timeout_ms": 30000, "partitions": 3, "source_parallelism": 1,
    "checkpoint_interval_ms": 10000, "kafka_retention_ms": 604800000,
})

# 1 duplicate ------------------------------------------------------------------------------
e1 = ev("e1", "dup-e1", "c", "D1", 1, "2026-01-05T10:00:00", "2026-01-05T10:00:00", 50000)
e2 = ev("e2", "dup-e2", "u", "D1", 2, "2026-01-05T10:05:00", "2026-01-05T10:00:00", 55000)
e3 = ev("e3", "dup-e3", "c", "D2", 1, "2026-01-05T11:00:00", "2026-01-05T11:00:00", 30000, "USD", partition=1)
scenario("duplicate", "Transport retries re-deliver identical events; each is a no-op for business state.",
         ["R5 rule 2", "R6", "test matrix: duplicate"],
         [e1, again("e1-retry", e1), e2, again("e2-retry", e2), e3, again("e1-retry-2", e1)],
         accepted=["e1", "e2", "e3"],
         retries=[{"ref": "e1-retry", "of": "e1"}, {"ref": "e2-retry", "of": "e2"}, {"ref": "e1-retry-2", "of": "e1"}],
         late_possible=["e1-retry-2"],  # 10:00 after 11:00 on another partition
         bookings=[row("D1", 2, "confirmed", 55000, "EUR", "2026-01-05T10:00:00", "e2"),
                   row("D2", 1, "confirmed", 30000, "USD", "2026-01-05T11:00:00", "e3")])

# 2 reorder (AE1) ------------------------------------------------------------------------------
scenario("reorder", "Revisions arrive out of order; the greatest revision is current and older ones stay in the ledger.",
         ["AE1", "R5 rule 4", "test matrix: reordered revisions"],
         [ev("e1", "ro-e1", "c", "R1", 1, "2026-01-06T11:00:00", "2026-01-06T11:00:00", 60000),
          ev("e3", "ro-e3", "u", "R1", 3, "2026-01-06T11:20:00", "2026-01-06T11:00:00", 70000),
          ev("e2", "ro-e2", "u", "R1", 2, "2026-01-06T11:10:00", "2026-01-06T11:00:00", 65000),
          ev("e5", "ro-e5", "u", "R2", 2, "2026-01-06T12:10:00", "2026-01-06T12:00:00", 21000, partition=2),
          ev("e4", "ro-e4", "c", "R2", 1, "2026-01-06T12:00:00", "2026-01-06T12:00:00", 20000, partition=2)],
         accepted=["e1", "e3", "e2", "e5", "e4"],
         late_possible=["e2", "e4"],  # 11:10 after 11:20, 12:00 after 12:10
         bookings=[row("R1", 3, "confirmed", 70000, "EUR", "2026-01-06T11:00:00", "e3"),
                   row("R2", 2, "confirmed", 21000, "EUR", "2026-01-06T12:00:00", "e5")])

# 3 conflict (AE2) ------------------------------------------------------------------------------
c1 = ev("e1", "cf-e1", "c", "K1", 1, "2026-01-07T09:00:00", "2026-01-07T09:00:00", 40000)
c1x = ev("e1-conflict", "cf-e1", "c", "K1", 1, "2026-01-07T09:00:00", "2026-01-07T09:00:00", 41000)
scenario("conflict", "An event ID reused with other content, and a revision claimed by other content or by a second event ID, are rejected; the first committed event stays.",
         ["AE2", "R5 rules 2-3", "R8", "R42", "test matrix: identity/revision conflict"],
         [c1, c1x,
          ev("e2", "cf-e2", "u", "K1", 2, "2026-01-07T09:30:00", "2026-01-07T09:00:00", 42000),
          ev("e3", "cf-e3", "u", "K1", 2, "2026-01-07T09:30:00", "2026-01-07T09:00:00", 43000),
          ev("e4", "cf-e4", "u", "K1", 2, "2026-01-07T09:30:00", "2026-01-07T09:00:00", 42000, emitted_at="2026-01-07T09:45:00"),
          again("e1-conflict-retry", c1x)],
         accepted=["e1", "e2"],
         retries=[{"ref": "e1-conflict-retry", "of": "e1-conflict"}],
         late_possible=["e1-conflict-retry"],  # 09:00 after 09:30
         rejected=[{"ref": "e1-conflict", "reason": "event_id_conflict", "collides_with": "e1"},
                   {"ref": "e3", "reason": "revision_conflict", "collides_with": "e2"},
                   {"ref": "e4", "reason": "revision_duplicate", "collides_with": "e2"}],
         bookings=[row("K1", 2, "confirmed", 42000, "EUR", "2026-01-07T09:00:00", "e2")])

# 4 tombstone (AE3) ------------------------------------------------------------------------------
scenario("tombstone", "Deletion is terminal: a greater revision is rejected as restore_after_delete, an older one is ledger-only; an old event after a cancellation does not revive the booking.",
         ["AE3", "R5 rules 6-7", "test matrix: cancellation/tombstone then old event"],
         [ev("e1", "tb-e1", "c", "T1", 1, "2026-01-08T08:00:00", "2026-01-08T08:00:00", 20000),
          ev("e4", "tb-e4", "d", "T1", 4, "2026-01-08T09:00:00", "2026-01-08T08:00:00", 20000),
          ev("e5", "tb-e5", "u", "T1", 5, "2026-01-08T10:00:00", "2026-01-08T08:00:00", 25000),
          ev("e2", "tb-e2", "u", "T1", 2, "2026-01-08T08:30:00", "2026-01-08T08:00:00", 22000),
          ev("e7", "tb-e7", "x", "T2", 2, "2026-01-08T12:00:00", "2026-01-08T11:00:00", 15000, partition=1),
          ev("e6", "tb-e6", "c", "T2", 1, "2026-01-08T11:00:00", "2026-01-08T11:00:00", 15000, partition=1)],
         accepted=["e1", "e4", "e2", "e7", "e6"],
         rejected=[{"ref": "e5", "reason": "restore_after_delete", "collides_with": "e4"}],
         late_possible=["e2", "e6"],  # 08:30 after 10:00, 11:00 after 12:00
         bookings=[row("T1", 4, "deleted", 20000, "EUR", "2026-01-08T08:00:00", "e4"),
                   row("T2", 2, "cancelled", 15000, "EUR", "2026-01-08T11:00:00", "e7")])

# 5 uncancel (AE11) ------------------------------------------------------------------------------
scenario("uncancel", "A greater confirmed revision un-cancels a booking; an older revision arriving afterwards does not change it.",
         ["AE11", "R5"],
         [ev("e2", "uc-e2", "x", "U1", 2, "2026-01-09T10:00:00", "2026-01-09T09:00:00", 33000),
          ev("e3", "uc-e3", "u", "U1", 3, "2026-01-09T11:00:00", "2026-01-09T09:00:00", 34000),
          ev("e1", "uc-e1", "c", "U1", 1, "2026-01-09T09:00:00", "2026-01-09T09:00:00", 33000)],
         accepted=["e2", "e3", "e1"],
         late_possible=["e1"],  # 09:00 after 11:00
         bookings=[row("U1", 3, "confirmed", 34000, "EUR", "2026-01-09T09:00:00", "e3")])

# 6 contract rejections ------------------------------------------------------------------------
x1 = raw("x1", '{"event_id":"cr-x1","event_type":"booking_created",')
float_amount = ('{"amount_minor":12000.0,"booked_at":"2026-01-11T10:00:00.000000Z","booking_id":"V3",'
                '"booking_version":1,"currency":"EUR","customer_id":"C1","emitted_at":"2026-01-11T10:00:01.000000Z",'
                '"event_id":"cr-x4","event_time":"2026-01-11T10:00:00.000000Z","event_type":"booking_created",'
                '"property_id":"P1","schema_version":1,"status":"confirmed"}')
scenario("contract-rejections", "Events the contract refuses are stored as rejections with their reason and never reach booking state; a re-delivered rejected event adds no second rejection.",
         ["R2", "R8", "R42"],
         [ev("ok", "cr-ok", "c", "V1", 1, "2026-01-11T09:00:00", "2026-01-11T09:00:00", 10000),
          x1,
          ev("x2", "cr-x2", "c", "V2", 1, "2026-01-11T09:10:00", "2026-01-11T09:10:00", 10000, partition=1, schema_version=2),
          ev("x3", "cr-x3", "x", "V2", 1, "2026-01-11T09:20:00", "2026-01-11T09:10:00", 10000, partition=1, status="confirmed"),
          raw("x4", float_amount, partition=2),
          ev("x5", "cr-x5", "c", "V4", 1, "2026-01-11T09:30:00", "2026-01-11T09:30:00", 10000, set={"event_time": "2026-01-11T09:30:00.000000+00:00"}),
          ev("x6", "cr-x6", "c", "V4", 1, "2026-01-11T09:40:00", "2026-01-11T09:40:00", 10000, amount_minor="10000"),
          again("x1-retry", x1)],
         accepted=["ok"],
         retries=[{"ref": "x1-retry", "of": "x1"}],
         rejected=[{"ref": "x1", "reason": "invalid_contract"},
                   {"ref": "x2", "reason": "unknown_schema_version"},
                   {"ref": "x3", "reason": "status_type_mismatch"},
                   {"ref": "x4", "reason": "invalid_contract"},
                   {"ref": "x5", "reason": "invalid_contract"},
                   {"ref": "x6", "reason": "invalid_contract"}],
         bookings=[row("V1", 1, "confirmed", 10000, "EUR", "2026-01-11T09:00:00", "ok")])

# 7 late (AE4) ------------------------------------------------------------------------------
D = "2026-06-01T"
scenario("late",
         "Event time advances to 00:02:10 on all three partitions, so the watermark (minimum over partitions of max event time, minus 10 s and 1 ms) can reach 00:01:59.999 and fire window [00:01, 00:02). The producer waits at a barrier until that window's row is in PostgreSQL, which proves the watermark passed 00:01:59.999, beyond window [00:00, 00:01)'s last timestamp plus 30 s of allowed lateness (00:01:29.999). Two events for that window then arrive: both go to the late route, one is accepted to the ledger and current state, the other is also a restore after delete.",
         ["AE4", "R9", "R10", "test matrix: event after window closure"],
         [ev("e1", "lt-e1", "c", "LB1", 1, D + "00:00:05", D + "00:00:05", 11000, partition=0),
          ev("e2", "lt-e2", "c", "LB2", 1, D + "00:00:40", D + "00:00:40", 12000, partition=1),
          ev("e3", "lt-e3", "c", "LB3", 1, D + "00:00:50", D + "00:00:50", 13000, partition=2),
          ev("e4", "lt-e4", "c", "LB7", 1, D + "00:01:05", D + "00:01:05", 17000, partition=1),
          ev("e5", "lt-e5", "d", "LB7", 2, D + "00:01:10", D + "00:01:05", 17000, partition=1),
          ev("adv0", "lt-adv0", "c", "LB4", 1, D + "00:02:10", D + "00:02:10", 14000, partition=0),
          ev("adv1", "lt-adv1", "c", "LB5", 1, D + "00:02:10", D + "00:02:10", 15000, partition=1),
          ev("adv2", "lt-adv2", "c", "LB6", 1, D + "00:02:10", D + "00:02:10", 16000, partition=2),
          ev("late1", "lt-late1", "u", "LB1", 2, D + "00:00:20", D + "00:00:05", 11500, partition=0, emitted_at=D + "00:02:20"),
          ev("late2", "lt-late2", "u", "LB7", 3, D + "00:00:30", D + "00:01:05", 17500, partition=1, emitted_at=D + "00:02:21")],
         barriers=[{"before": "late1", "wait_for_window_start": ts(D + "00:01:00"),
                    "why": "the row for window [00:01, 00:02) exists only after the watermark passed 00:01:59.999"}],
         accepted=["e1", "e2", "e3", "e4", "e5", "adv0", "adv1", "adv2", "late1"],
         rejected=[{"ref": "late2", "reason": "restore_after_delete", "collides_with": "e5"}],
         late=["late1", "late2"],
         bookings=[row("LB1", 2, "confirmed", 11500, "EUR", D + "00:00:05", "late1"),
                   row("LB2", 1, "confirmed", 12000, "EUR", D + "00:00:40", "e2"),
                   row("LB3", 1, "confirmed", 13000, "EUR", D + "00:00:50", "e3"),
                   row("LB4", 1, "confirmed", 14000, "EUR", D + "00:02:10", "adv0"),
                   row("LB5", 1, "confirmed", 15000, "EUR", D + "00:02:10", "adv1"),
                   row("LB6", 1, "confirmed", 16000, "EUR", D + "00:02:10", "adv2"),
                   row("LB7", 2, "deleted", 17000, "EUR", D + "00:01:05", "e5")])

# 8 crash (AE5) ------------------------------------------------------------------------------
crash = []
for v, kind in ((1, None), (2, "u"), (3, None)):
    for i in range(1, 21):
        b = "CR%02d" % i
        sec = (v - 1) * 20 + i - 1
        t = "2026-07-01T08:%02d:%02d" % (sec // 60, sec % 60)
        if v == 1:
            k, amount = "c", 10000 * i
        elif v == 2:
            k, amount = "u", 10000 * i + 500
        else:
            k, amount = ("x", 10000 * i + 500) if i % 2 == 0 else ("u", 10000 * i + 1000)
        crash.append(ev("v%d-%02d" % (v, i), "cr-%s-v%d" % (b, v), k, b, v, t, "2026-07-01T08:00:00", amount, partition=i % 3))
crash_rows = [  # hand-typed: odd bookings end confirmed at 10000*i+1000, even ones cancelled at 10000*i+500
    row("CR01", 3, "confirmed", 11000, "EUR", "2026-07-01T08:00:00", "v3-01"),
    row("CR02", 3, "cancelled", 20500, "EUR", "2026-07-01T08:00:00", "v3-02"),
    row("CR03", 3, "confirmed", 31000, "EUR", "2026-07-01T08:00:00", "v3-03"),
    row("CR04", 3, "cancelled", 40500, "EUR", "2026-07-01T08:00:00", "v3-04"),
    row("CR05", 3, "confirmed", 51000, "EUR", "2026-07-01T08:00:00", "v3-05"),
    row("CR06", 3, "cancelled", 60500, "EUR", "2026-07-01T08:00:00", "v3-06"),
    row("CR07", 3, "confirmed", 71000, "EUR", "2026-07-01T08:00:00", "v3-07"),
    row("CR08", 3, "cancelled", 80500, "EUR", "2026-07-01T08:00:00", "v3-08"),
    row("CR09", 3, "confirmed", 91000, "EUR", "2026-07-01T08:00:00", "v3-09"),
    row("CR10", 3, "cancelled", 100500, "EUR", "2026-07-01T08:00:00", "v3-10"),
    row("CR11", 3, "confirmed", 111000, "EUR", "2026-07-01T08:00:00", "v3-11"),
    row("CR12", 3, "cancelled", 120500, "EUR", "2026-07-01T08:00:00", "v3-12"),
    row("CR13", 3, "confirmed", 131000, "EUR", "2026-07-01T08:00:00", "v3-13"),
    row("CR14", 3, "cancelled", 140500, "EUR", "2026-07-01T08:00:00", "v3-14"),
    row("CR15", 3, "confirmed", 151000, "EUR", "2026-07-01T08:00:00", "v3-15"),
    row("CR16", 3, "cancelled", 160500, "EUR", "2026-07-01T08:00:00", "v3-16"),
    row("CR17", 3, "confirmed", 171000, "EUR", "2026-07-01T08:00:00", "v3-17"),
    row("CR18", 3, "cancelled", 180500, "EUR", "2026-07-01T08:00:00", "v3-18"),
    row("CR19", 3, "confirmed", 191000, "EUR", "2026-07-01T08:00:00", "v3-19"),
    row("CR20", 3, "cancelled", 200500, "EUR", "2026-07-01T08:00:00", "v3-20"),
]
scenario("crash", "60 events (20 bookings, three revisions each). The sink halts the TaskManager after 50 commits on the first attempt, with checkpoints every 60 s, so the restart re-applies committed events.",
         ["AE5", "R12", "test matrix: commit before checkpoint/crash"],
         crash, accepted=[e["ref"] for e in crash], bookings=crash_rows,
         config={"base": "default", "overrides": {"checkpoint_interval_ms": 60000, "fault_halt_after_commits": 50}},
         extra={"recovery": {"kind": "taskmanager_halt", "halt_after_commits": 50,
                             # 40 events, then wait for a completed checkpoint: the halt after commit
                             # 50 lands between that checkpoint and the next (60 s later)
                             "checkpoint_before": "v3-01", "min_noop_reapplications": 10}})

# 8b jobmanager-restart ---------------------------------------------------------------------
jm = []
for v in (1, 2, 3):
    for i in range(1, 11):
        b = "JR%02d" % i
        sec = (v - 1) * 10 + i - 1
        t = "2026-07-03T08:00:%02d" % sec
        if v == 1:
            k, amount = "c", 1000 * i
        elif v == 2:
            k, amount = "u", 1000 * i + 50
        else:
            k, amount = ("x", 1000 * i + 50) if i % 2 == 0 else ("u", 1000 * i + 100)
        jm.append(ev("v%d-%02d" % (v, i), "jr-%s-v%d" % (b, v), k, b, v, t, "2026-07-03T08:00:00", amount, partition=i % 3))
jm_rows = [  # hand-typed: odd bookings end confirmed at 1000*i+100, even ones cancelled at 1000*i+50
    row("JR01", 3, "confirmed", 1100, "EUR", "2026-07-03T08:00:00", "v3-01"),
    row("JR02", 3, "cancelled", 2050, "EUR", "2026-07-03T08:00:00", "v3-02"),
    row("JR03", 3, "confirmed", 3100, "EUR", "2026-07-03T08:00:00", "v3-03"),
    row("JR04", 3, "cancelled", 4050, "EUR", "2026-07-03T08:00:00", "v3-04"),
    row("JR05", 3, "confirmed", 5100, "EUR", "2026-07-03T08:00:00", "v3-05"),
    row("JR06", 3, "cancelled", 6050, "EUR", "2026-07-03T08:00:00", "v3-06"),
    row("JR07", 3, "confirmed", 7100, "EUR", "2026-07-03T08:00:00", "v3-07"),
    row("JR08", 3, "cancelled", 8050, "EUR", "2026-07-03T08:00:00", "v3-08"),
    row("JR09", 3, "confirmed", 9100, "EUR", "2026-07-03T08:00:00", "v3-09"),
    row("JR10", 3, "cancelled", 10050, "EUR", "2026-07-03T08:00:00", "v3-10"),
]
scenario("jobmanager-restart", "30 events. After the first 10 a checkpoint completes and commits their offsets; the next 10 are applied; the JobManager restarts before the next checkpoint (60 s interval), and without HA the job is resubmitted and starts from the committed offsets, so the second 10 are re-read and re-applied as no-ops; the last 10 follow.",
         ["R12", "KTD7", "test matrix: commit before checkpoint/crash"],
         jm, accepted=[e["ref"] for e in jm], bookings=jm_rows,
         config={"base": "default", "overrides": {"checkpoint_interval_ms": 60000}},
         extra={"recovery": {"kind": "jobmanager_restart", "checkpoint_before": "v2-01", "restart_before": "v3-01",
                             "min_noop_reapplications": 10}})

# 9 replay ------------------------------------------------------------------------------
r6 = ev("e6", "rp-e6", "c", "RP3", 1, "2026-07-02T10:00:00", "2026-07-02T10:00:00", 9000, partition=2)
scenario("replay", "A full replay of the retained range re-applies every event as a no-op and ends with the same ledger and state.",
         ["R11", "test matrix: duplicate/full replay"],
         [ev("e1", "rp-e1", "c", "RP1", 1, "2026-07-02T09:00:00", "2026-07-02T09:00:00", 7000),
          ev("e2", "rp-e2", "u", "RP1", 2, "2026-07-02T09:10:00", "2026-07-02T09:00:00", 7500),
          ev("e3", "rp-e3", "c", "RP2", 1, "2026-07-02T09:30:00", "2026-07-02T09:30:00", 8000, partition=1),
          ev("e5", "rp-e5", "u", "RP2", 3, "2026-07-02T09:50:00", "2026-07-02T09:30:00", 8800, partition=1),
          ev("e4", "rp-e4", "u", "RP2", 2, "2026-07-02T09:40:00", "2026-07-02T09:30:00", 8400, partition=1),
          r6, again("e6-retry", r6),
          ev("e7", "rp-e7", "x", "RP3", 2, "2026-07-02T10:30:00", "2026-07-02T10:00:00", 9000, partition=2),
          ev("e8", "rp-e8", "d", "RP1", 3, "2026-07-02T11:00:00", "2026-07-02T09:00:00", 7500)],
         accepted=["e1", "e2", "e3", "e5", "e4", "e6", "e7", "e8"],
         retries=[{"ref": "e6-retry", "of": "e6"}],
         late_possible=["e4"],  # 09:40 after 09:50
         bookings=[row("RP1", 3, "deleted", 7500, "EUR", "2026-07-02T09:00:00", "e8"),
                   row("RP2", 3, "confirmed", 8800, "EUR", "2026-07-02T09:30:00", "e5"),
                   row("RP3", 2, "cancelled", 9000, "EUR", "2026-07-02T10:00:00", "e7")],
         extra={"replay": {"from": "earliest", "to": "end_of_emissions"},
                "recovery": {"kind": "full_replay", "min_noop_reapplications": 9}})


# ---------------------------------------------------------------------------------- analytics
def dim(name, key, revision, valid_from, recorded_at, phase=1, **attributes):
    return {"dimension_name": name, "natural_key": key, "revision": revision, "valid_from": ts(valid_from),
            "recorded_at": ts(recorded_at), "attributes": attributes, "phase": phase}


def fee(fee_id, booking, prop, entry_type, minor, currency, effective_at, reversed_entry_id=None, phase=1):
    return {"fee_entry_id": fee_id, "booking_id": booking, "property_id": prop, "entry_type": entry_type,
            "fee_minor": minor, "currency": currency, "effective_at": ts(effective_at),
            "reversed_entry_id": reversed_entry_id, "phase": phase}


def interval(key, revision, valid_from, valid_to, current, **attributes):
    return {"natural_key": key, "revision": revision, "valid_from": ts(valid_from),
            "valid_to": ts(valid_to), "is_current": current, **attributes}


def fbook(booking, version, status, amount, currency, booked_at, segment, region, customer="C1", prop="P1"):
    return {"booking_id": booking, "booking_version": version, "status": status, "amount_minor": amount,
            "currency": currency, "booked_at": ts(booked_at), "customer_id": customer, "property_id": prop,
            "customer_segment": segment, "property_region": region}


def ffee(fee_id, booking, prop, entry_type, minor, currency, effective_at, region, booking_resolved=True,
         reverses=None):
    return {"fee_entry_id": fee_id, "booking_id": booking, "property_id": prop, "entry_type": entry_type,
            "fee_minor": minor, "currency": currency, "effective_at": ts(effective_at),
            "reversed_entry_id": reverses, "property_region": region, "booking_resolved": booking_resolved}


def mbook(date, region, currency, bookings, cancelled, active):
    return {"date": date, "region": region, "currency": currency, "bookings": bookings,
            "cancelled_bookings": cancelled, "active_booking_value_minor": active}


def mfee(date, region, currency, net):
    return {"date": date, "region": region, "currency": currency, "net_fee_minor": net}


def metric(date_from, date_to, currency, bookings, rate, active, net, display, regions=None):
    return {"filter": {"date_from": date_from, "date_to": date_to, "regions": regions, "currency": currency},
            "bookings": bookings,
            "cancellation_rate": None if rate is None else {"numerator": rate[0], "denominator": rate[1]},
            "active_booking_value_minor": active, "net_fee_revenue_minor": net, "display": display}


def phase(n, publication, *, events, bookings, customers, properties, fees=(), fee_rejections=(), fee_retries=(),
          staged=(), unresolved=(), mart_booking=(), mart_fee=(), metrics=(), published_phase=None,
          dimension_conflicts=()):
    return {"phase": n, "publication": publication,
            "published_phase": n if published_phase is None and publication == "published" else published_phase,
            "fct_booking_event": list(events), "fct_booking": list(bookings),
            "dim_customer_history": list(customers), "dim_property_history": list(properties),
            "dimension_conflicts": list(dimension_conflicts),
            "fct_booking_fee": list(fees), "fee_rejections": list(fee_rejections), "fee_retries": list(fee_retries),
            "staged_reversals": list(staged), "unresolved": list(unresolved),
            "mart_booking_daily": list(mart_booking), "mart_fee_daily": list(mart_fee), "metrics": list(metrics)}


def analytics(name, description, covers, emissions, dimensions, fees, phases, late_possible=(), mode="fixture"):
    # mode: "fixture" blocks publication on any unresolved key (R18); "live" publishes with the
    # unknown member and the unresolved keys visible (plan, live mode).
    # Final ingestion rows copy the last phase's hand-typed fct_booking; event_ref names the
    # emission carrying that booking revision.
    refs = {(e["event"]["booking_id"], e["event"]["booking_version"]): e["ref"] for e in emissions}
    final = [row(b["booking_id"], b["booking_version"], b["status"], b["amount_minor"], b["currency"],
                 b["booked_at"], refs[(b["booking_id"], b["booking_version"])], b["customer_id"], b["property_id"])
             for b in phases[-1]["fct_booking"]]
    scenario(name, description, covers, emissions, accepted=[e["ref"] for e in emissions],
             bookings=final, analytics=True, late_possible=late_possible)
    write(f"booking-analytics/fixtures/dimensions/{name}.json", {"scenario": name, "revisions": dimensions})
    write(f"booking-analytics/fixtures/fees/{name}.json", {"scenario": name, "entries": fees})
    write(f"booking-analytics/fixtures/expected/{name}.json", {"scenario": name, "mode": mode, "phases": phases})


BASE_DIMS = [dim("customer", "C1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", segment="leisure"),
             dim("customer", "C2", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", segment="business"),
             dim("property", "P1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", region="north"),
             dim("property", "P2", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", region="south")]
BASE_CUSTOMERS = [interval("C1", 1, "2025-01-01T00:00:00", OPEN_END, True, segment="leisure"),
                  interval("C2", 1, "2025-01-01T00:00:00", OPEN_END, True, segment="business")]
BASE_PROPERTIES = [interval("P1", 1, "2025-01-01T00:00:00", OPEN_END, True, region="north"),
                   interval("P2", 1, "2025-01-01T00:00:00", OPEN_END, True, region="south")]

# 10 mixed-currency (AE10, AE9) --------------------------------------------------------------
analytics("mixed-currency",
          "EUR and JPY bookings and fees on one day, two fees on one booking and a cancelled booking. Metrics are per currency, multiple fees do not multiply booking counts, and an empty cohort has no cancellation rate.",
          ["AE9", "AE10", "R21-R25", "test matrix: multiple fees/mixed currencies, dashboard empty denominator"],
          [ev("e1", "mc-e1", "c", "MB1", 1, "2026-01-10T09:00:00", "2026-01-10T09:00:00", 120000, "EUR", "C1", "P1", 0),
           ev("e2", "mc-e2", "c", "MB2", 1, "2026-01-10T15:30:00", "2026-01-10T15:30:00", 25000, "JPY", "C2", "P1", 1),
           ev("e3", "mc-e3", "c", "MB3", 1, "2026-01-10T20:00:00", "2026-01-10T20:00:00", 80000, "EUR", "C1", "P2", 2),
           ev("e4", "mc-e4", "x", "MB3", 2, "2026-01-11T08:00:00", "2026-01-10T20:00:00", 80000, "EUR", "C1", "P2", 2)],
          BASE_DIMS,
          [fee("mc-F1", "MB1", "P1", "earned", 1500, "EUR", "2026-01-10T09:00:00"),
           fee("mc-F2", "MB1", "P1", "earned", 500, "EUR", "2026-01-10T10:00:00"),
           fee("mc-F3", "MB2", "P1", "earned", 1200, "JPY", "2026-01-10T16:00:00"),
           fee("mc-F4", "MB3", "P2", "earned", 900, "EUR", "2026-01-10T20:00:00")],
          [phase(1, "published",
                 events=["mc-e1", "mc-e2", "mc-e3", "mc-e4"],
                 bookings=[fbook("MB1", 1, "confirmed", 120000, "EUR", "2026-01-10T09:00:00", "leisure", "north"),
                           fbook("MB2", 1, "confirmed", 25000, "JPY", "2026-01-10T15:30:00", "business", "north", "C2"),
                           fbook("MB3", 2, "cancelled", 80000, "EUR", "2026-01-10T20:00:00", "leisure", "south", prop="P2")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("mc-F1", "MB1", "P1", "earned", 1500, "EUR", "2026-01-10T09:00:00", "north"),
                       ffee("mc-F2", "MB1", "P1", "earned", 500, "EUR", "2026-01-10T10:00:00", "north"),
                       ffee("mc-F3", "MB2", "P1", "earned", 1200, "JPY", "2026-01-10T16:00:00", "north"),
                       ffee("mc-F4", "MB3", "P2", "earned", 900, "EUR", "2026-01-10T20:00:00", "south")],
                 mart_booking=[mbook("2026-01-10", "north", "EUR", 1, 0, 120000),
                               mbook("2026-01-10", "north", "JPY", 1, 0, 25000),
                               mbook("2026-01-10", "south", "EUR", 1, 1, 0)],
                 mart_fee=[mfee("2026-01-10", "north", "EUR", 2000),
                           mfee("2026-01-10", "north", "JPY", 1200),
                           mfee("2026-01-10", "south", "EUR", 900)],
                 metrics=[metric("2026-01-10", "2026-01-10", "EUR", 2, (1, 2), 120000, 2900,
                                 {"active_booking_value": "1200.00", "net_fee_revenue": "29.00"}),
                          metric("2026-01-10", "2026-01-10", "JPY", 1, (0, 1), 25000, 1200,
                                 {"active_booking_value": "25000", "net_fee_revenue": "1200"}),
                          metric("2026-01-10", "2026-01-10", "EUR", 1, (0, 1), 120000, 2000,
                                 {"active_booking_value": "1200.00", "net_fee_revenue": "20.00"}, regions=["north"]),
                          metric("2026-01-11", "2026-01-11", "EUR", 0, None, 0, 0,
                                 {"active_booking_value": "0.00", "net_fee_revenue": "0.00"})])])

# 11 fee-reversal ------------------------------------------------------------------------------
fr_f1 = fee("fr-F1", "FB1", "P1", "earned", 1000, "EUR", "2026-02-01T10:00:00")
analytics("fee-reversal",
          "Fee entries in source commit order: a reversal before its parent is staged and then resolves, reversals accumulate up to exactly 100 %, the one that would cross it is over_reversal, a reversal in another currency is reversal_mismatch, a reused fee_entry_id with other content is fee_entry_conflict, and an identical re-delivery is a no-op.",
          ["R20", "test matrix: fee reversal/over-reversal"],
          [ev("e1", "fr-e1", "c", "FB1", 1, "2026-02-01T10:00:00", "2026-02-01T10:00:00", 100000)],
          BASE_DIMS,
          [fee("fr-F2", "FB1", "P1", "reversal", -200, "EUR", "2026-02-03T00:00:00", "fr-F1"),
           fr_f1,
           fee("fr-F3", "FB1", "P1", "reversal", -300, "EUR", "2026-02-04T00:00:00", "fr-F1"),
           fee("fr-F4", "FB1", "P1", "reversal", -600, "EUR", "2026-02-05T00:00:00", "fr-F1"),
           fee("fr-F5", "FB1", "P1", "reversal", -100, "USD", "2026-02-05T12:00:00", "fr-F1"),
           fee("fr-F3", "FB1", "P1", "reversal", -350, "EUR", "2026-02-04T00:00:00", "fr-F1"),
           fee("fr-F6", "FB1", "P1", "reversal", -500, "EUR", "2026-02-06T00:00:00", "fr-F1"),
           dict(fr_f1)],
          [phase(1, "published",
                 events=["fr-e1"],
                 bookings=[fbook("FB1", 1, "confirmed", 100000, "EUR", "2026-02-01T10:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("fr-F1", "FB1", "P1", "earned", 1000, "EUR", "2026-02-01T10:00:00", "north"),
                       ffee("fr-F2", "FB1", "P1", "reversal", -200, "EUR", "2026-02-03T00:00:00", "north", reverses="fr-F1"),
                       ffee("fr-F3", "FB1", "P1", "reversal", -300, "EUR", "2026-02-04T00:00:00", "north", reverses="fr-F1"),
                       ffee("fr-F6", "FB1", "P1", "reversal", -500, "EUR", "2026-02-06T00:00:00", "north", reverses="fr-F1")],
                 fee_rejections=[{"fee_entry_id": "fr-F4", "entry_index": 3, "reason": "over_reversal"},
                                 {"fee_entry_id": "fr-F5", "entry_index": 4, "reason": "reversal_mismatch"},
                                 {"fee_entry_id": "fr-F3", "entry_index": 5, "reason": "fee_entry_conflict"}],
                 fee_retries=[{"fee_entry_id": "fr-F1", "entry_index": 7}],
                 mart_booking=[mbook("2026-02-01", "north", "EUR", 1, 0, 100000)],
                 mart_fee=[mfee("2026-02-01", "north", "EUR", 1000),
                           mfee("2026-02-03", "north", "EUR", -200),
                           mfee("2026-02-04", "north", "EUR", -300),
                           mfee("2026-02-06", "north", "EUR", -500)],
                 metrics=[metric("2026-02-01", "2026-02-06", "EUR", 1, (0, 1), 100000, 0,
                                 {"active_booking_value": "1000.00", "net_fee_revenue": "0.00"}),
                          metric("2026-02-01", "2026-02-03", "EUR", 1, (0, 1), 100000, 800,
                                 {"active_booking_value": "1000.00", "net_fee_revenue": "8.00"})])])

# 12 scd-boundary ------------------------------------------------------------------------------
analytics("scd-boundary",
          "Half-open intervals: a booking exactly at valid_from takes the new version, one a microsecond earlier the old one; a same-valid_from correction with a higher revision replaces the earlier one; a booking before the first version gets unknown members and blocks the completed fixture.",
          ["R16", "R17", "R18", "test matrix: SCD boundary, missing dimension"],
          [ev("e1", "sb-e1", "c", "SB1", 1, "2026-03-10T00:00:00", "2026-03-10T00:00:00", 50000),
           ev("e2", "sb-e2", "c", "SB2", 1, "2026-03-09T23:59:59.999999Z", "2026-03-09T23:59:59.999999Z", 60000,
              partition=1, emitted_at="2026-03-10T00:00:01"),
           ev("e3", "sb-e3", "c", "SB3", 1, "2026-02-28T12:00:00", "2026-02-28T12:00:00", 70000, partition=2)],
          [dim("customer", "C1", 1, "2026-03-01T00:00:00", "2026-03-01T00:00:00", segment="leisure"),
           dim("property", "P1", 1, "2026-03-01T00:00:00", "2026-03-01T00:00:00", region="north"),
           dim("property", "P1", 2, "2026-03-10T00:00:00", "2026-03-10T00:00:00", region="east"),
           dim("property", "P1", 3, "2026-03-10T00:00:00", "2026-03-11T00:00:00", region="west")],
          [],
          [phase(1, "blocked_unresolved",
                 events=["sb-e1", "sb-e2", "sb-e3"],
                 bookings=[fbook("SB1", 1, "confirmed", 50000, "EUR", "2026-03-10T00:00:00", "leisure", "west"),
                           fbook("SB2", 1, "confirmed", 60000, "EUR", "2026-03-09T23:59:59.999999Z", "leisure", "north"),
                           fbook("SB3", 1, "confirmed", 70000, "EUR", "2026-02-28T12:00:00", "unknown", "unknown")],
                 customers=[interval("C1", 1, "2026-03-01T00:00:00", OPEN_END, True, segment="leisure")],
                 properties=[interval("P1", 1, "2026-03-01T00:00:00", "2026-03-10T00:00:00", False, region="north"),
                             interval("P1", 3, "2026-03-10T00:00:00", OPEN_END, True, region="west")],
                 unresolved=[{"kind": "customer", "key": "C1", "as_of": ts("2026-02-28T12:00:00"), "referenced_by": "SB3"},
                             {"kind": "property", "key": "P1", "as_of": ts("2026-02-28T12:00:00"), "referenced_by": "SB3"}],
                 mart_booking=[mbook("2026-02-28", "unknown", "EUR", 1, 0, 70000),
                               mbook("2026-03-09", "north", "EUR", 1, 0, 60000),
                               mbook("2026-03-10", "west", "EUR", 1, 0, 50000)])],
          late_possible=["e3"])  # 2026-02-28 after 2026-03-10

# 13 retro-correction (AE7) -------------------------------------------------------------------
analytics("retro-correction",
          "Phase 2 appends a property revision recorded on 2026-04-01 that moves P1 to south from 2026-01-01. Bookings on and after that date move to south; the 2025 booking stays north; recorded_at never becomes an interval boundary.",
          ["AE7", "R19", "R31", "test matrix: retroactive correction"],
          [ev("e1", "rc-e1", "c", "RC1", 1, "2026-01-05T12:00:00", "2026-01-05T12:00:00", 10000),
           ev("e2", "rc-e2", "c", "RC2", 1, "2025-12-20T12:00:00", "2025-12-20T12:00:00", 20000, partition=1),
           ev("e3", "rc-e3", "c", "RC3", 1, "2026-02-10T12:00:00", "2026-02-10T12:00:00", 30000, partition=2)],
          [dim("customer", "C1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", segment="leisure"),
           dim("property", "P1", 1, "2025-06-01T00:00:00", "2025-06-01T00:00:00", region="north"),
           dim("property", "P1", 2, "2026-01-01T00:00:00", "2026-04-01T00:00:00", phase=2, region="south")],
          [],
          [phase(1, "published",
                 events=["rc-e1", "rc-e2", "rc-e3"],
                 bookings=[fbook("RC1", 1, "confirmed", 10000, "EUR", "2026-01-05T12:00:00", "leisure", "north"),
                           fbook("RC2", 1, "confirmed", 20000, "EUR", "2025-12-20T12:00:00", "leisure", "north"),
                           fbook("RC3", 1, "confirmed", 30000, "EUR", "2026-02-10T12:00:00", "leisure", "north")],
                 customers=[interval("C1", 1, "2025-01-01T00:00:00", OPEN_END, True, segment="leisure")],
                 properties=[interval("P1", 1, "2025-06-01T00:00:00", OPEN_END, True, region="north")],
                 mart_booking=[mbook("2025-12-20", "north", "EUR", 1, 0, 20000),
                               mbook("2026-01-05", "north", "EUR", 1, 0, 10000),
                               mbook("2026-02-10", "north", "EUR", 1, 0, 30000)]),
           phase(2, "published",
                 events=["rc-e1", "rc-e2", "rc-e3"],
                 bookings=[fbook("RC1", 1, "confirmed", 10000, "EUR", "2026-01-05T12:00:00", "leisure", "south"),
                           fbook("RC2", 1, "confirmed", 20000, "EUR", "2025-12-20T12:00:00", "leisure", "north"),
                           fbook("RC3", 1, "confirmed", 30000, "EUR", "2026-02-10T12:00:00", "leisure", "south")],
                 customers=[interval("C1", 1, "2025-01-01T00:00:00", OPEN_END, True, segment="leisure")],
                 properties=[interval("P1", 1, "2025-06-01T00:00:00", "2026-01-01T00:00:00", False, region="north"),
                             interval("P1", 2, "2026-01-01T00:00:00", OPEN_END, True, region="south")],
                 mart_booking=[mbook("2025-12-20", "north", "EUR", 1, 0, 20000),
                               mbook("2026-01-05", "south", "EUR", 1, 0, 10000),
                               mbook("2026-02-10", "south", "EUR", 1, 0, 30000)],
                 metrics=[metric("2025-12-01", "2026-02-28", "EUR", 2, (0, 2), 40000, 0,
                                 {"active_booking_value": "400.00", "net_fee_revenue": "0.00"}, regions=["south"]),
                          metric("2025-12-01", "2026-02-28", "EUR", 1, (0, 1), 20000, 0,
                                 {"active_booking_value": "200.00", "net_fee_revenue": "0.00"}, regions=["north"])])],
          late_possible=["e2"])  # 2025-12-20 after 2026-01-05

# 14 date-region-move ---------------------------------------------------------------------------
analytics("date-region-move",
          "Phase 2 moves booking DM1 to another booked_at date and property. Its old group loses it, its new group gains it, the other booking in the old group stays, and its fee keeps its immutable property key.",
          ["R17", "R31", "test matrix: changed date/region"],
          [ev("e1", "dm-e1", "c", "DM1", 1, "2026-05-01T10:00:00", "2026-05-01T10:00:00", 40000),
           ev("e2", "dm-e2", "c", "DM2", 1, "2026-05-01T11:00:00", "2026-05-01T11:00:00", 10000, partition=1),
           ev("e3", "dm-e3", "u", "DM1", 2, "2026-05-02T09:00:00", "2026-05-03T10:00:00", 45000, prop="P2", phase=2)],
          BASE_DIMS,
          [fee("dm-F1", "DM1", "P1", "earned", 400, "EUR", "2026-05-01T10:00:00")],
          [phase(1, "published",
                 events=["dm-e1", "dm-e2"],
                 bookings=[fbook("DM1", 1, "confirmed", 40000, "EUR", "2026-05-01T10:00:00", "leisure", "north"),
                           fbook("DM2", 1, "confirmed", 10000, "EUR", "2026-05-01T11:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("dm-F1", "DM1", "P1", "earned", 400, "EUR", "2026-05-01T10:00:00", "north")],
                 mart_booking=[mbook("2026-05-01", "north", "EUR", 2, 0, 50000)],
                 mart_fee=[mfee("2026-05-01", "north", "EUR", 400)]),
           phase(2, "published",
                 events=["dm-e1", "dm-e2", "dm-e3"],
                 bookings=[fbook("DM1", 2, "confirmed", 45000, "EUR", "2026-05-03T10:00:00", "leisure", "south", prop="P2"),
                           fbook("DM2", 1, "confirmed", 10000, "EUR", "2026-05-01T11:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("dm-F1", "DM1", "P1", "earned", 400, "EUR", "2026-05-01T10:00:00", "north")],
                 mart_booking=[mbook("2026-05-01", "north", "EUR", 1, 0, 10000),
                               mbook("2026-05-03", "south", "EUR", 1, 0, 45000)],
                 mart_fee=[mfee("2026-05-01", "north", "EUR", 400)],
                 metrics=[metric("2026-05-01", "2026-05-03", "EUR", 2, (0, 2), 55000, 400,
                                 {"active_booking_value": "550.00", "net_fee_revenue": "4.00"})])])

# 15 missing-parent (AE6) ------------------------------------------------------------------------
analytics("missing-parent",
          "Phase 2 adds a fee for a booking that does not exist and a reversal of a fee that does not exist. The fee is kept with an unknown booking, the reversal stays staged, both are recorded as unresolved, publication is blocked and phase 1's generation stays published.",
          ["AE6", "R18", "R29", "test matrix: missing dimension/fee parent"],
          [ev("e1", "mp-e1", "c", "MP1", 1, "2026-08-01T10:00:00", "2026-08-01T10:00:00", 30000)],
          BASE_DIMS,
          [fee("mp-F1", "MP1", "P1", "earned", 300, "EUR", "2026-08-01T10:00:00"),
           fee("mp-F2", "MP404", "P1", "earned", 200, "EUR", "2026-08-02T10:00:00", phase=2),
           fee("mp-F3", "MP1", "P1", "reversal", -50, "EUR", "2026-08-02T11:00:00", "mp-F999", phase=2)],
          [phase(1, "published",
                 events=["mp-e1"],
                 bookings=[fbook("MP1", 1, "confirmed", 30000, "EUR", "2026-08-01T10:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("mp-F1", "MP1", "P1", "earned", 300, "EUR", "2026-08-01T10:00:00", "north")],
                 mart_booking=[mbook("2026-08-01", "north", "EUR", 1, 0, 30000)],
                 mart_fee=[mfee("2026-08-01", "north", "EUR", 300)],
                 metrics=[metric("2026-08-01", "2026-08-02", "EUR", 1, (0, 1), 30000, 300,
                                 {"active_booking_value": "300.00", "net_fee_revenue": "3.00"})]),
           phase(2, "blocked_unresolved", published_phase=1,
                 events=["mp-e1"],
                 bookings=[fbook("MP1", 1, "confirmed", 30000, "EUR", "2026-08-01T10:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("mp-F1", "MP1", "P1", "earned", 300, "EUR", "2026-08-01T10:00:00", "north"),
                       ffee("mp-F2", "MP404", "P1", "earned", 200, "EUR", "2026-08-02T10:00:00", "north", booking_resolved=False)],
                 staged=[{"fee_entry_id": "mp-F3", "reversed_entry_id": "mp-F999"}],
                 unresolved=[{"kind": "fee_booking", "key": "MP404", "referenced_by": "mp-F2"},
                             {"kind": "reversal_parent", "key": "mp-F999", "referenced_by": "mp-F3"}],
                 mart_booking=[mbook("2026-08-01", "north", "EUR", 1, 0, 30000)],
                 mart_fee=[mfee("2026-08-01", "north", "EUR", 300),
                           mfee("2026-08-02", "north", "EUR", 200)])])

# 16 tombstone-fees ------------------------------------------------------------------------------
P3_LATE = dim("property", "P3", 1, "2026-09-02T00:00:00", "2026-09-02T00:00:00", region="east")
analytics("tombstone-fees",
          "A deleted booking keeps its tombstone row and its fee but counts in no booking group. A reversal whose parent has not arrived stays staged in phase 1 and is applied in phase 2 once the parent is loaded. A fee before its property's first version gets the unknown region until phase 2 adds an earlier version retroactively.",
          ["R5 rule 6", "R17", "R18", "R19", "R20", "test matrix: missing dimension/fee parent, fee reversal, tombstone"],
          [ev("e1", "ds-e1", "c", "DS1", 1, "2026-08-31T10:00:00", "2026-08-31T10:00:00", 50000),
           ev("e2", "ds-e2", "d", "DS1", 2, "2026-08-31T15:00:00", "2026-08-31T10:00:00", 50000),
           ev("e3", "ds-e3", "c", "DS2", 1, "2026-09-01T12:00:00", "2026-09-01T12:00:00", 20000, partition=1)],
          BASE_DIMS + [P3_LATE,
                       dim("property", "P3", 2, "2026-08-01T00:00:00", "2026-09-03T00:00:00", phase=2, region="east")],
          [fee("ds-F2", "DS2", "P1", "reversal", -100, "EUR", "2026-09-02T09:00:00", "ds-F1"),
           fee("ds-F3", "DS1", "P1", "earned", 300, "EUR", "2026-08-31T11:00:00"),
           fee("ds-F4", "DS2", "P3", "earned", 70, "EUR", "2026-09-01T13:00:00"),
           fee("ds-F1", "DS2", "P1", "earned", 500, "EUR", "2026-09-01T12:00:00", phase=2)],
          [phase(1, "blocked_unresolved",
                 events=["ds-e1", "ds-e2", "ds-e3"],
                 bookings=[fbook("DS1", 2, "deleted", 50000, "EUR", "2026-08-31T10:00:00", "leisure", "north"),
                           fbook("DS2", 1, "confirmed", 20000, "EUR", "2026-09-01T12:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS,
                 properties=BASE_PROPERTIES + [interval("P3", 1, "2026-09-02T00:00:00", OPEN_END, True, region="east")],
                 fees=[ffee("ds-F3", "DS1", "P1", "earned", 300, "EUR", "2026-08-31T11:00:00", "north"),
                       ffee("ds-F4", "DS2", "P3", "earned", 70, "EUR", "2026-09-01T13:00:00", "unknown")],
                 staged=[{"fee_entry_id": "ds-F2", "reversed_entry_id": "ds-F1"}],
                 unresolved=[{"kind": "reversal_parent", "key": "ds-F1", "referenced_by": "ds-F2"},
                             {"kind": "property", "key": "P3", "as_of": ts("2026-09-01T13:00:00"), "referenced_by": "ds-F4"}],
                 mart_booking=[mbook("2026-09-01", "north", "EUR", 1, 0, 20000)],
                 mart_fee=[mfee("2026-08-31", "north", "EUR", 300),
                           mfee("2026-09-01", "unknown", "EUR", 70)]),
           phase(2, "published",
                 events=["ds-e1", "ds-e2", "ds-e3"],
                 bookings=[fbook("DS1", 2, "deleted", 50000, "EUR", "2026-08-31T10:00:00", "leisure", "north"),
                           fbook("DS2", 1, "confirmed", 20000, "EUR", "2026-09-01T12:00:00", "leisure", "north")],
                 customers=BASE_CUSTOMERS,
                 properties=BASE_PROPERTIES + [
                     interval("P3", 2, "2026-08-01T00:00:00", "2026-09-02T00:00:00", False, region="east"),
                     interval("P3", 1, "2026-09-02T00:00:00", OPEN_END, True, region="east")],
                 fees=[ffee("ds-F3", "DS1", "P1", "earned", 300, "EUR", "2026-08-31T11:00:00", "north"),
                       ffee("ds-F4", "DS2", "P3", "earned", 70, "EUR", "2026-09-01T13:00:00", "east"),
                       ffee("ds-F1", "DS2", "P1", "earned", 500, "EUR", "2026-09-01T12:00:00", "north"),
                       ffee("ds-F2", "DS2", "P1", "reversal", -100, "EUR", "2026-09-02T09:00:00", "north", reverses="ds-F1")],
                 mart_booking=[mbook("2026-09-01", "north", "EUR", 1, 0, 20000)],
                 mart_fee=[mfee("2026-08-31", "north", "EUR", 300),
                           mfee("2026-09-01", "north", "EUR", 500),
                           mfee("2026-09-01", "east", "EUR", 70),
                           mfee("2026-09-02", "north", "EUR", -100)],
                 metrics=[metric("2026-08-31", "2026-09-02", "EUR", 1, (0, 1), 20000, 770,
                                 {"active_booking_value": "200.00", "net_fee_revenue": "7.70"}),
                          metric("2026-08-31", "2026-08-31", "EUR", 0, None, 0, 300,
                                 {"active_booking_value": "0.00", "net_fee_revenue": "3.00"})])])

# 17 dimension-conflict ------------------------------------------------------------------------
# Two payloads claim property P1 revision 2. Both are recorded as dimension_conflict and left out
# of the history, so neither east from 2026-06-01 nor west from 2026-07-01 applies; phase 2's
# revision 3 then moves P1 to east from 2026-06-01.
DC_CONFLICTS = [{"dimension_name": "property", "natural_key": "P1", "revision": 2, "entry_index": 2},
                {"dimension_name": "property", "natural_key": "P1", "revision": 2, "entry_index": 3}]
DC_CUSTOMERS = [interval("C1", 1, "2025-01-01T00:00:00", OPEN_END, True, segment="leisure")]
analytics("dimension-conflict",
          "Two different payloads for the same property revision are a dimension_conflict: both are recorded and neither enters the history, so bookings keep the earlier region; a later revision then applies normally.",
          ["R16", "R19", "test matrix: SCD boundary/retroactive correction (conflicting identity)"],
          [ev("e1", "dc-e1", "c", "DC1", 1, "2026-06-10T10:00:00", "2026-06-10T10:00:00", 10000),
           ev("e2", "dc-e2", "c", "DC2", 1, "2026-07-10T10:00:00", "2026-07-10T10:00:00", 20000, partition=1)],
          [dim("customer", "C1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", segment="leisure"),
           dim("property", "P1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", region="north"),
           dim("property", "P1", 2, "2026-06-01T00:00:00", "2026-06-01T00:00:00", region="east"),
           dim("property", "P1", 2, "2026-07-01T00:00:00", "2026-07-01T00:00:00", region="west"),
           dim("property", "P1", 3, "2026-06-01T00:00:00", "2026-08-01T00:00:00", phase=2, region="east")],
          [],
          [phase(1, "published",
                 events=["dc-e1", "dc-e2"],
                 bookings=[fbook("DC1", 1, "confirmed", 10000, "EUR", "2026-06-10T10:00:00", "leisure", "north"),
                           fbook("DC2", 1, "confirmed", 20000, "EUR", "2026-07-10T10:00:00", "leisure", "north")],
                 customers=DC_CUSTOMERS,
                 properties=[interval("P1", 1, "2025-01-01T00:00:00", OPEN_END, True, region="north")],
                 dimension_conflicts=DC_CONFLICTS,
                 mart_booking=[mbook("2026-06-10", "north", "EUR", 1, 0, 10000),
                               mbook("2026-07-10", "north", "EUR", 1, 0, 20000)],
                 metrics=[metric("2026-06-01", "2026-07-31", "EUR", 2, (0, 2), 30000, 0,
                                 {"active_booking_value": "300.00", "net_fee_revenue": "0.00"}, regions=["north"])]),
           phase(2, "published",
                 events=["dc-e1", "dc-e2"],
                 bookings=[fbook("DC1", 1, "confirmed", 10000, "EUR", "2026-06-10T10:00:00", "leisure", "east"),
                           fbook("DC2", 1, "confirmed", 20000, "EUR", "2026-07-10T10:00:00", "leisure", "east")],
                 customers=DC_CUSTOMERS,
                 properties=[interval("P1", 1, "2025-01-01T00:00:00", "2026-06-01T00:00:00", False, region="north"),
                             interval("P1", 3, "2026-06-01T00:00:00", OPEN_END, True, region="east")],
                 dimension_conflicts=DC_CONFLICTS,
                 mart_booking=[mbook("2026-06-10", "east", "EUR", 1, 0, 10000),
                               mbook("2026-07-10", "east", "EUR", 1, 0, 20000)],
                 metrics=[metric("2026-06-01", "2026-07-31", "EUR", 2, (0, 2), 30000, 0,
                                 {"active_booking_value": "300.00", "net_fee_revenue": "0.00"}, regions=["east"])])])

# 18 reversal-attribution ------------------------------------------------------------------------
# A reversal must match its parent's currency, booking and property. Two earned parents; one
# reversal names another property, one another booking (both reversal_mismatch); each parent's
# own reversal is accepted, so net fee revenue never moves between regions.
analytics("reversal-attribution",
          "Reversals that name another property or another booking than their parent are reversal_mismatch; reversals of two different parents are applied to their own parent and region.",
          ["R20", "test matrix: fee reversal/over-reversal (attribution)"],
          [ev("e1", "ra-e1", "c", "RA1", 1, "2026-10-01T10:00:00", "2026-10-01T10:00:00", 30000),
           ev("e2", "ra-e2", "c", "RA2", 1, "2026-10-01T11:00:00", "2026-10-01T11:00:00", 20000, "EUR", "C2", "P2",
              partition=1)],
          BASE_DIMS,
          [fee("ra-F1", "RA1", "P1", "earned", 1000, "EUR", "2026-10-01T10:00:00"),
           fee("ra-F2", "RA2", "P2", "earned", 500, "EUR", "2026-10-01T11:00:00"),
           fee("ra-F3", "RA1", "P2", "reversal", -100, "EUR", "2026-10-02T09:00:00", "ra-F1"),
           fee("ra-F4", "RA2", "P1", "reversal", -100, "EUR", "2026-10-02T10:00:00", "ra-F1"),
           fee("ra-F5", "RA2", "P2", "reversal", -200, "EUR", "2026-10-03T09:00:00", "ra-F2"),
           fee("ra-F6", "RA1", "P1", "reversal", -300, "EUR", "2026-10-03T10:00:00", "ra-F1")],
          [phase(1, "published",
                 events=["ra-e1", "ra-e2"],
                 bookings=[fbook("RA1", 1, "confirmed", 30000, "EUR", "2026-10-01T10:00:00", "leisure", "north"),
                           fbook("RA2", 1, "confirmed", 20000, "EUR", "2026-10-01T11:00:00", "business", "south",
                                 "C2", "P2")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 fees=[ffee("ra-F1", "RA1", "P1", "earned", 1000, "EUR", "2026-10-01T10:00:00", "north"),
                       ffee("ra-F2", "RA2", "P2", "earned", 500, "EUR", "2026-10-01T11:00:00", "south"),
                       ffee("ra-F5", "RA2", "P2", "reversal", -200, "EUR", "2026-10-03T09:00:00", "south", reverses="ra-F2"),
                       ffee("ra-F6", "RA1", "P1", "reversal", -300, "EUR", "2026-10-03T10:00:00", "north", reverses="ra-F1")],
                 fee_rejections=[{"fee_entry_id": "ra-F3", "entry_index": 2, "reason": "reversal_mismatch"},
                                 {"fee_entry_id": "ra-F4", "entry_index": 3, "reason": "reversal_mismatch"}],
                 mart_booking=[mbook("2026-10-01", "north", "EUR", 1, 0, 30000),
                               mbook("2026-10-01", "south", "EUR", 1, 0, 20000)],
                 mart_fee=[mfee("2026-10-01", "north", "EUR", 1000),
                           mfee("2026-10-01", "south", "EUR", 500),
                           mfee("2026-10-03", "south", "EUR", -200),
                           mfee("2026-10-03", "north", "EUR", -300)],
                 metrics=[metric("2026-10-01", "2026-10-03", "EUR", 2, (0, 2), 50000, 1000,
                                 {"active_booking_value": "500.00", "net_fee_revenue": "10.00"}),
                          metric("2026-10-01", "2026-10-03", "EUR", 1, (0, 1), 30000, 700,
                                 {"active_booking_value": "300.00", "net_fee_revenue": "7.00"}, regions=["north"]),
                          metric("2026-10-01", "2026-10-03", "EUR", 1, (0, 1), 20000, 300,
                                 {"active_booking_value": "200.00", "net_fee_revenue": "3.00"}, regions=["south"])])])

# 19 cancellation-cohorts ------------------------------------------------------------------------
# North has 1 cancelled of 1 booking, south 0 of 3. Over both regions the cancellation rate is the
# ratio of sums, 1/4; the mean of the per-region ratios would be 1/2.
analytics("cancellation-cohorts",
          "One cancelled booking in north and three confirmed in south on one day. A multi-region cancellation rate is the ratio of sums (1/4), not the mean of the regions' ratios (1/2); a cancelled booking counts as a booking but carries no active value.",
          ["R21", "KTD11", "test matrix: dashboard filter (multi-region ratio)"],
          [ev("e1", "cc-e1", "c", "CC1", 1, "2026-11-02T09:00:00", "2026-11-02T09:00:00", 10000),
           ev("e2", "cc-e2", "c", "CC2", 1, "2026-11-02T09:10:00", "2026-11-02T09:10:00", 20000, prop="P2", partition=1),
           ev("e3", "cc-e3", "c", "CC3", 1, "2026-11-02T09:20:00", "2026-11-02T09:20:00", 30000, prop="P2", partition=2),
           ev("e4", "cc-e4", "c", "CC4", 1, "2026-11-02T09:30:00", "2026-11-02T09:30:00", 40000, prop="P2", partition=1),
           ev("e5", "cc-e5", "x", "CC1", 2, "2026-11-02T09:40:00", "2026-11-02T09:00:00", 10000)],
          BASE_DIMS,
          [],
          [phase(1, "published",
                 events=["cc-e1", "cc-e2", "cc-e3", "cc-e4", "cc-e5"],
                 bookings=[fbook("CC1", 2, "cancelled", 10000, "EUR", "2026-11-02T09:00:00", "leisure", "north"),
                           fbook("CC2", 1, "confirmed", 20000, "EUR", "2026-11-02T09:10:00", "leisure", "south", prop="P2"),
                           fbook("CC3", 1, "confirmed", 30000, "EUR", "2026-11-02T09:20:00", "leisure", "south", prop="P2"),
                           fbook("CC4", 1, "confirmed", 40000, "EUR", "2026-11-02T09:30:00", "leisure", "south", prop="P2")],
                 customers=BASE_CUSTOMERS, properties=BASE_PROPERTIES,
                 mart_booking=[mbook("2026-11-02", "north", "EUR", 1, 1, 0),
                               mbook("2026-11-02", "south", "EUR", 3, 0, 90000)],
                 metrics=[metric("2026-11-02", "2026-11-02", "EUR", 4, (1, 4), 90000, 0,
                                 {"active_booking_value": "900.00", "net_fee_revenue": "0.00"}),
                          metric("2026-11-02", "2026-11-02", "EUR", 4, (1, 4), 90000, 0,
                                 {"active_booking_value": "900.00", "net_fee_revenue": "0.00"},
                                 regions=["north", "south"]),
                          metric("2026-11-02", "2026-11-02", "EUR", 1, (1, 1), 0, 0,
                                 {"active_booking_value": "0.00", "net_fee_revenue": "0.00"}, regions=["north"]),
                          metric("2026-11-02", "2026-11-02", "EUR", 3, (0, 3), 90000, 0,
                                 {"active_booking_value": "900.00", "net_fee_revenue": "0.00"}, regions=["south"])])])

# 20 unknown-member-live ------------------------------------------------------------------------
# Live mode: property P9's first version starts 2026-12-05, so the bookings and the fee on P9
# before it carry the unknown region, the run still publishes, and the unknown member is a region
# of its own in the metrics. North over two days is a ratio of sums, 1/4, where the mean of the
# daily ratios would be (0/1 + 1/3) / 2 = 1/6.
analytics("unknown-member-live",
          "Live mode: bookings and a fee on a property before its first version get the unknown region and unresolved keys, and the run is published anyway; metrics select the unknown region like any other. North over two days has a cancellation rate of 1/4 (ratio of sums), not the mean of the daily ratios.",
          ["R18", "R21", "R24", "KTD11", "test matrix: missing dimension (live), dashboard filter (unknown, multi-day ratio)"],
          [ev("e1", "un-e1", "c", "UN1", 1, "2026-12-01T09:00:00", "2026-12-01T09:00:00", 10000),
           ev("e2", "un-e2", "c", "UN2", 1, "2026-12-01T10:00:00", "2026-12-01T10:00:00", 20000, prop="P9", partition=1),
           ev("e3", "un-e3", "c", "UN3", 1, "2026-12-01T10:30:00", "2026-12-01T10:30:00", 25000, prop="P9", partition=2),
           ev("e4", "un-e4", "x", "UN3", 2, "2026-12-01T12:00:00", "2026-12-01T10:30:00", 25000, prop="P9", partition=2),
           ev("e5", "un-e5", "c", "UN4", 1, "2026-12-02T09:00:00", "2026-12-02T09:00:00", 30000),
           ev("e6", "un-e6", "c", "UN5", 1, "2026-12-02T10:00:00", "2026-12-02T10:00:00", 40000, partition=1),
           ev("e7", "un-e7", "c", "UN6", 1, "2026-12-02T11:00:00", "2026-12-02T11:00:00", 50000, partition=2),
           ev("e8", "un-e8", "x", "UN6", 2, "2026-12-02T12:00:00", "2026-12-02T11:00:00", 50000, partition=2)],
          [dim("customer", "C1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", segment="leisure"),
           dim("property", "P1", 1, "2025-01-01T00:00:00", "2025-01-01T00:00:00", region="north"),
           dim("property", "P9", 1, "2026-12-05T00:00:00", "2026-12-05T00:00:00", region="east")],
          [fee("un-F1", "UN1", "P1", "earned", 100, "EUR", "2026-12-01T09:00:00"),
           fee("un-F2", "UN2", "P9", "earned", 200, "EUR", "2026-12-01T11:00:00")],
          [phase(1, "published",
                 events=["un-e1", "un-e2", "un-e3", "un-e4", "un-e5", "un-e6", "un-e7", "un-e8"],
                 bookings=[fbook("UN1", 1, "confirmed", 10000, "EUR", "2026-12-01T09:00:00", "leisure", "north"),
                           fbook("UN2", 1, "confirmed", 20000, "EUR", "2026-12-01T10:00:00", "leisure", "unknown", prop="P9"),
                           fbook("UN3", 2, "cancelled", 25000, "EUR", "2026-12-01T10:30:00", "leisure", "unknown", prop="P9"),
                           fbook("UN4", 1, "confirmed", 30000, "EUR", "2026-12-02T09:00:00", "leisure", "north"),
                           fbook("UN5", 1, "confirmed", 40000, "EUR", "2026-12-02T10:00:00", "leisure", "north"),
                           fbook("UN6", 2, "cancelled", 50000, "EUR", "2026-12-02T11:00:00", "leisure", "north")],
                 customers=[interval("C1", 1, "2025-01-01T00:00:00", OPEN_END, True, segment="leisure")],
                 properties=[interval("P1", 1, "2025-01-01T00:00:00", OPEN_END, True, region="north"),
                             interval("P9", 1, "2026-12-05T00:00:00", OPEN_END, True, region="east")],
                 fees=[ffee("un-F1", "UN1", "P1", "earned", 100, "EUR", "2026-12-01T09:00:00", "north"),
                       ffee("un-F2", "UN2", "P9", "earned", 200, "EUR", "2026-12-01T11:00:00", "unknown")],
                 unresolved=[{"kind": "property", "key": "P9", "as_of": ts("2026-12-01T10:00:00"), "referenced_by": "UN2"},
                             {"kind": "property", "key": "P9", "as_of": ts("2026-12-01T10:30:00"), "referenced_by": "UN3"},
                             {"kind": "property", "key": "P9", "as_of": ts("2026-12-01T11:00:00"), "referenced_by": "un-F2"}],
                 mart_booking=[mbook("2026-12-01", "north", "EUR", 1, 0, 10000),
                               mbook("2026-12-01", "unknown", "EUR", 2, 1, 20000),
                               mbook("2026-12-02", "north", "EUR", 3, 1, 70000)],
                 mart_fee=[mfee("2026-12-01", "north", "EUR", 100),
                           mfee("2026-12-01", "unknown", "EUR", 200)],
                 metrics=[metric("2026-12-01", "2026-12-02", "EUR", 6, (2, 6), 100000, 300,
                                 {"active_booking_value": "1000.00", "net_fee_revenue": "3.00"}),
                          metric("2026-12-01", "2026-12-01", "EUR", 2, (1, 2), 20000, 200,
                                 {"active_booking_value": "200.00", "net_fee_revenue": "2.00"}, regions=["unknown"]),
                          metric("2026-12-01", "2026-12-02", "EUR", 4, (1, 4), 80000, 100,
                                 {"active_booking_value": "800.00", "net_fee_revenue": "1.00"}, regions=["north"])])],
          mode="live")
