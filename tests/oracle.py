"""Compare a database's ingest tables with a scenario's hand-written oracle (U4).

Used by the loader tests and the stream scenarios, so both paths are held to one comparison.
Expected identities come from the fixture: an accepted emission's event_id and envelope hash,
a database rejection's event_id, a contract rejection's raw-bytes SHA-256.
"""

from datetime import datetime, timedelta

from producer import canonical, contract, scenarios

EPOCH = datetime(1970, 1, 1)


def expected_tables(name):
    s = scenarios.load(name)
    refs = {e["ref"]: e for e in s["emissions"]}
    exp = s["expected"]
    ledger = set()
    for ref in exp["accepted"]:
        outcome = contract.validate(scenarios.emission_bytes(refs[ref]))
        ledger.add((outcome.event["event_id"], outcome.envelope_hash))
    rejections = set()
    for r in exp["rejected"]:
        raw = scenarios.emission_bytes(refs[r["ref"]])
        if r["reason"] in scenarios.CONTRACT_REASONS:
            identity = canonical.sha256_hex(raw)
            rejections.add((identity, identity, r["reason"], None))
        else:
            outcome = contract.validate(raw)
            collided = refs[r["collides_with"]]["event"]["event_id"]
            rejections.add((outcome.event["event_id"], outcome.envelope_hash, r["reason"], collided))
    bookings = {(b["booking_id"], b["booking_version"], b["status"], b["amount_minor"], b["currency"],
                 b["booked_at"], b["customer_id"], b["property_id"], refs[b["event_ref"]]["event"]["event_id"])
                for b in exp["bookings"]}
    return {"ledger": ledger, "rejections": rejections, "bookings": bookings, "emissions": len(s["emissions"])}


def actual_tables(conn):
    """conn: a superuser or observer connection to the scenario's database."""
    conn.execute("SET TimeZone = 'UTC'")
    ledger = set(conn.execute("SELECT event_id, envelope_hash FROM ingest.ledger").fetchall())
    rejections = set(conn.execute(
        "SELECT identity, envelope_hash, reason, collided_event_id FROM ingest.rejection").fetchall())
    bookings = {(b, v, st, a, c, booked.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), cu, p, e) for b, v, st, a, c, booked, cu, p, e
                in conn.execute("SELECT booking_id, booking_version, status, amount_minor, currency, booked_at, "
                                "customer_id, property_id, event_id FROM ingest.booking_current").fetchall()}
    attempts = conn.execute("SELECT count(*) FROM ingest.ingest_attempt").fetchone()[0]
    return {"ledger": ledger, "rejections": rejections, "bookings": bookings, "attempts": attempts}


def assert_matches(conn, name, exact_attempts=True):
    """Assert the database holds exactly the scenario's expected ledger, rejections and state,
    and, with exact_attempts, one attempt per emission (the loader). The stream delivers at least
    once, so its callers check attempts by Kafka coordinates instead (stream_scenario.py).
    Returns ingest.digests() for loader-versus-stream checks."""
    exp, act = expected_tables(name), actual_tables(conn)
    assert act["ledger"] == exp["ledger"], f"{name} ledger: missing {exp['ledger'] - act['ledger']}, " \
                                           f"unexpected {act['ledger'] - exp['ledger']}"
    assert act["rejections"] == exp["rejections"], \
        f"{name} rejections: missing {exp['rejections'] - act['rejections']}, " \
        f"unexpected {act['rejections'] - exp['rejections']}"
    assert act["bookings"] == exp["bookings"], f"{name} state: missing {exp['bookings'] - act['bookings']}, " \
                                               f"unexpected {act['bookings'] - exp['bookings']}"
    if exact_attempts:
        assert act["attempts"] == exp["emissions"], f"{name}: {act['attempts']} attempts for {exp['emissions']} emissions"
    return conn.execute("SELECT ledger_digest, rejection_digest, state_digest FROM ingest.digests()").fetchone()


def micros(timestamp):
    return (datetime.strptime(timestamp, "%Y-%m-%dT%H:%M:%S.%fZ") - EPOCH) // timedelta(microseconds=1)


def window_max(t, size):
    """Last timestamp (us) of the event-time window holding t; Flink's window.maxTimestamp()."""
    return t - t % size + size - 1000


def lateness_class(s, cfg):
    """For each contract-valid emission: 'late' when it is late under every read order,
    'on_time' when it cannot be late, 'possible' otherwise.

    Flink drops an element to the late route when window.maxTimestamp() + allowed lateness <=
    watermark. The watermark never exceeds (latest event time read anywhere) - delay - 1 ms,
    which bounds it from above. A barrier waits until window W's row exists, which needs the
    watermark at or past W.maxTimestamp(), which bounds it from below after the barrier.
    """
    size, delay, lateness = (cfg[k] * 1000 for k in ("window_size_ms", "watermark_delay_ms", "allowed_lateness_ms"))
    barriers = {b["before"]: micros(b["wait_for_window_start"]) for b in s["barriers"]}
    floor, latest, out = None, None, {}
    for e in s["emissions"]:
        if e["ref"] in barriers:
            floor = max(floor or 0, barriers[e["ref"]] + size - 1000)
        if scenarios.declared_contract_outcome(s, e["ref"]) != "accepted":
            continue
        t = micros(e["event"]["event_time"])
        limit = window_max(t, size) + lateness
        if floor is not None and limit <= floor:
            out[e["ref"]] = "late"
        elif latest is None or limit > latest - delay - 1000:
            out[e["ref"]] = "on_time"
        else:
            out[e["ref"]] = "possible"
        latest = t if latest is None else max(latest, t)
    return out


def window_bounds(s, cfg):
    """Expected provisional window counts, {(window_start_us, event_type): (least, most)}.

    Every contract-accepted record counts in its window (re-deliveries and database rejections
    too), except late ones: `late` emissions never count, `late_possible` ones may (KTD36)."""
    size = cfg["window_size_ms"] * 1000
    classes = lateness_class(s, cfg)
    bounds = {}
    for e in s["emissions"]:
        cls = classes.get(e["ref"])
        if cls is None:
            continue  # refused by the contract: never reaches the windows
        t = micros(e["event"]["event_time"])
        key = (t - t % size, e["event"]["event_type"])
        least, most = bounds.get(key, (0, 0))
        bounds[key] = (least + (cls == "on_time"), most + (cls != "late"))
    return bounds


def windows_that_must_fire(s, cfg):
    """Windows with a positive lower bound that the watermark is certain to have passed: every
    partition read an accepted event at or after the window's end plus the watermark delay."""
    size, delay = cfg["window_size_ms"] * 1000, cfg["watermark_delay_ms"] * 1000
    latest = {}
    for e in s["emissions"]:
        if scenarios.declared_contract_outcome(s, e["ref"]) == "accepted":
            t = micros(e["event"]["event_time"])
            latest[e["partition"]] = max(latest.get(e["partition"], t), t)
    if len(latest) < cfg["partitions"]:
        return set()
    floor = min(latest.values())
    return {key for key, (least, _) in window_bounds(s, cfg).items() if least > 0 and key[0] + size + delay <= floor}
