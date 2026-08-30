"""The dashboard's status line (U15; R34, AE6): which generation is shown, how old its input is,
what kind of input it closed over, and why a newer run did not publish."""

from datetime import datetime, timezone


def status(conn, now=None):
    """None without a published generation, else a dict for the status line."""
    cur = conn.execute("SELECT * FROM published.status")
    row = cur.fetchone()
    if row is None or row[0] is None:
        return None
    s = dict(zip([c.name for c in cur.description], row))
    now = now or datetime.now(timezone.utc)
    s["age_s"] = int((now - s["source_cutoff"]).total_seconds())
    # fixture and backfill runs close over a declared input: never presented as live (R34)
    s["input_label"] = "live" if s["input_mode"] == "live" else "closed input, not live"
    s["blocked"] = s["last_state"]
    if s["last_state"] and s["last_category"]:
        s["blocked"] += f" ({s['last_category']})"
    return s


def line(s):
    parts = [f"Run {s['run_id']}", s["input_label"], f"source cutoff {s['source_cutoff']:%Y-%m-%d %H:%M:%S} UTC",
             f"input age {s['age_s']} s"]
    if s["blocked"] and s["last_run_id"]:
        parts.append(f"newer run {s['last_run_id']} not published: {s['blocked']}")
    elif s["blocked"]:                                    # an unsealed tick (KTD68)
        parts.append(f"last tick: {s['blocked']}")
    if s["held"]:
        parts.append(f"publication held: {s['hold_reason']}")
    return " · ".join(parts)
