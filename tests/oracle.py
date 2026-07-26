"""Compare a database's ingest tables with a scenario's hand-written oracle (U4).

Used by the loader tests and the stream scenarios, so both paths are held to one comparison.
Expected identities come from the fixture: an accepted emission's event_id and envelope hash,
a database rejection's event_id, a contract rejection's raw-bytes SHA-256.
"""

from producer import canonical, contract, scenarios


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


def assert_matches(conn, name):
    """Assert the database holds exactly the scenario's expected ledger, rejections and state,
    with one attempt per emission. Returns ingest.digests() for loader-versus-stream checks."""
    exp, act = expected_tables(name), actual_tables(conn)
    assert act["ledger"] == exp["ledger"], f"{name} ledger: missing {exp['ledger'] - act['ledger']}, " \
                                           f"unexpected {act['ledger'] - exp['ledger']}"
    assert act["rejections"] == exp["rejections"], \
        f"{name} rejections: missing {exp['rejections'] - act['rejections']}, " \
        f"unexpected {act['rejections'] - exp['rejections']}"
    assert act["bookings"] == exp["bookings"], f"{name} state: missing {exp['bookings'] - act['bookings']}, " \
                                               f"unexpected {act['bookings'] - exp['bookings']}"
    assert act["attempts"] == exp["emissions"], f"{name}: {act['attempts']} attempts for {exp['emissions']} emissions"
    return conn.execute("SELECT ledger_digest, rejection_digest, state_digest FROM ingest.digests()").fetchone()
