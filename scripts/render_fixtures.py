"""Render docs/fixtures.md from the fixture files, for human review (U4).

The page lays the hand-written fixtures and expectations out as tables and computes nothing,
so it cannot disagree with them; tests/python/test_fixtures.py fails when it is stale.
Usage: python scripts/render_fixtures.py > docs/fixtures.md
"""

import sys
import unicodedata
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from producer import scenarios  # noqa: E402
from fixture_hash import compute  # noqa: E402


# Characters that start Markdown or HTML syntax in a table cell or paragraph.
MARKDOWN_META = set("\\`*_{}[]<>|#~&!")


def escape(text):
    """Fixture text as inert Markdown: every C*/Z* character except space as \\uXXXX (or
    \\UXXXXXXXX), and Markdown metacharacters behind a backslash, so a fixture string cannot
    break a table row, open a code span or link, or hide text (CLAUDE.md, untrusted text)."""
    out = []
    for ch in text:
        if ch != " " and unicodedata.category(ch)[0] in "CZ":
            out.append("\\u%04x" % ord(ch) if ord(ch) <= 0xFFFF else "\\U%08x" % ord(ch))
        elif ch in MARKDOWN_META:
            out.append("\\" + ch)
        else:
            out.append(ch)
    return "".join(out)


def cell(value):
    if value is None:
        return ""
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, list):
        return ", ".join(cell(v) for v in value)
    return escape(str(value))


def table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(cell(v) for v in row) + " |" for row in rows]
    return out + [""]


def outcome(s, ref):
    exp = s["expected"]
    late = " + late" if ref in exp["late"] else " + possibly late" if ref in exp["late_possible"] else ""
    for r in exp["retries"]:
        if r["ref"] == ref:
            return f"retry of {r['of']} (no-op){late}"
    for r in exp["rejected"]:
        if r["ref"] == ref:
            collides = f" (collides with {r['collides_with']})" if "collides_with" in r else ""
            return f"rejected: {r['reason']}{collides}{late}"
    return "accepted" + late


def emissions(s):
    rows = []
    for i, e in enumerate(s["emissions"], 1):
        if "raw" in e:
            rows.append([i, e["ref"], e["partition"], e.get("phase", 1), "raw: " + e["raw"],
                         "", "", "", "", "", "", "", "", outcome(s, e["ref"])])
            continue
        ev = e["event"]
        rows.append([i, e["ref"], e["partition"], e.get("phase", 1), ev.get("event_id"), ev.get("booking_id"),
                     ev.get("booking_version"), ev.get("event_type"), ev.get("status"), ev.get("amount_minor"),
                     ev.get("currency"), ev.get("event_time"), ev.get("booked_at"), outcome(s, e["ref"])])
    return table(["#", "ref", "part.", "phase", "event_id", "booking", "ver.", "event_type", "status",
                  "amount_minor", "cur.", "event_time", "booked_at", "expected outcome"], rows)


def analytics(name):
    dims = scenarios.load_analytics(name, "dimensions")["revisions"]
    fees = scenarios.load_analytics(name, "fees")["entries"]
    out = ["### Dimension revisions", ""]
    out += table(["dimension", "key", "revision", "valid_from", "recorded_at", "attributes", "phase"],
                 [[d["dimension_name"], d["natural_key"], d["revision"], d["valid_from"], d["recorded_at"],
                   ", ".join(f"{k}={v}" for k, v in d["attributes"].items()), d["phase"]] for d in dims])
    if fees:
        out += ["### Fee entries (source commit order)", ""]
        out += table(["index", "fee_entry_id", "booking", "property", "type", "fee_minor", "cur.", "effective_at",
                      "reverses", "phase"],
                     [[i, f["fee_entry_id"], f["booking_id"], f["property_id"], f["entry_type"], f["fee_minor"],
                       f["currency"], f["effective_at"], f["reversed_entry_id"], f["phase"]] for i, f in enumerate(fees)])
    for p in scenarios.load_analytics(name, "expected")["phases"]:
        published = "" if p["published_phase"] == p["phase"] else \
            f" (published generation stays phase {p['published_phase']})"
        out += [f"### Phase {p['phase']} expected: {cell(p['publication'])}{published}", ""]
        out += [f"fct_booking_event: {cell(p['fct_booking_event'])}", ""]
        out += ["fct_booking:", ""] + table(
            ["booking", "ver.", "status", "amount_minor", "cur.", "booked_at", "customer", "segment", "property", "region"],
            [[b["booking_id"], b["booking_version"], b["status"], b["amount_minor"], b["currency"], b["booked_at"],
              b["customer_id"], b["customer_segment"], b["property_id"], b["property_region"]] for b in p["fct_booking"]])
        intervals = [["customer", r["natural_key"], r["revision"], r["valid_from"], r["valid_to"], r["is_current"],
                      r["segment"]] for r in p["dim_customer_history"]]
        intervals += [["property", r["natural_key"], r["revision"], r["valid_from"], r["valid_to"], r["is_current"],
                       r["region"]] for r in p["dim_property_history"]]
        out += ["Dimension intervals `[valid_from, valid_to)`:", ""] + table(
            ["dimension", "key", "revision", "valid_from", "valid_to", "current", "value"], intervals)
        if p["fct_booking_fee"]:
            out += ["fct_booking_fee:", ""] + table(
                ["fee_entry_id", "booking", "booking resolved", "property", "region", "type", "fee_minor", "cur.",
                 "effective_at"],
                [[f["fee_entry_id"], f["booking_id"], f["booking_resolved"], f["property_id"], f["property_region"],
                  f["entry_type"], f["fee_minor"], f["currency"], f["effective_at"]] for f in p["fct_booking_fee"]])
        for label, key, cols in (("Fee rejections", "fee_rejections", ["entry_index", "fee_entry_id", "reason"]),
                                 ("Fee retries (no-op)", "fee_retries", ["entry_index", "fee_entry_id"]),
                                 ("Staged reversals", "staged_reversals", ["fee_entry_id", "reversed_entry_id"]),
                                 ("Unresolved keys", "unresolved", ["kind", "key", "as_of", "referenced_by"])):
            if p[key]:
                out += [f"{label}:", ""] + table(cols, [[r.get(c) for c in cols] for r in p[key]])
        out += ["mart_booking_daily:", ""] + table(
            ["date", "region", "cur.", "bookings", "cancelled", "active_booking_value_minor"],
            [[m["date"], m["region"], m["currency"], m["bookings"], m["cancelled_bookings"],
              m["active_booking_value_minor"]] for m in p["mart_booking_daily"]])
        if p["mart_fee_daily"]:
            out += ["mart_fee_daily:", ""] + table(
                ["date", "region", "cur.", "net_fee_minor"],
                [[m["date"], m["region"], m["currency"], m["net_fee_minor"]] for m in p["mart_fee_daily"]])
        if p["metrics"]:
            out += ["Metrics (dates inclusive, UTC):", ""] + table(
                ["dates", "regions", "cur.", "bookings", "cancellation rate", "active value (minor)",
                 "net fee (minor)", "display"],
                [[f"{m['filter']['date_from']} .. {m['filter']['date_to']}", m["filter"]["regions"] or "all",
                  m["filter"]["currency"], m["bookings"],
                  "no value" if m["cancellation_rate"] is None else
                  f"{m['cancellation_rate']['numerator']}/{m['cancellation_rate']['denominator']}",
                  m["active_booking_value_minor"], m["net_fee_revenue_minor"],
                  ", ".join(f"{k} {v}" for k, v in m["display"].items())] for m in p["metrics"]])
    return out


def render():
    hashes = compute()
    out = ["# Fixtures and expected outcomes", "",
           "Generated by `python scripts/render_fixtures.py > docs/fixtures.md` from the hand-written files in",
           "`scenarios/` and `booking-analytics/fixtures/`. Edit those files, not this page; the fixture test",
           "fails when this page is stale. Every expected value was written by hand, not produced by the",
           "pipeline (R4, KTD15).", "",
           f"Fixture manifest hash (`scripts/fixture_hash.py`): `{hashes['manifest_sha256']}`", "",
           "Structured events are emitted as their RFC 8785 canonical bytes; `raw` emissions are sent exactly",
           "as written. `ver.` is booking_version, `part.` the Kafka partition.", ""]
    for name in scenarios.names():
        s = scenarios.load(name)
        exp = s["expected"]
        out += [f"## {cell(name)}", "", cell(s["description"]), "", f"Covers: {cell(s['covers'])}."]
        overrides = s["config"].get("overrides")
        if overrides:
            out += ["", "Config overrides: " + ", ".join(f"{cell(k)} = {cell(v)}" for k, v in overrides.items()) + "."]
        out += ["", "### Emissions", ""] + emissions(s)
        out += [f"Accepted: {cell(exp['accepted'])}.", "",
                f"Late under every read order: {cell(exp['late']) or 'none'}.", "",
                f"Possibly late, depending on cross-partition read order or idleness: "
                f"{cell(exp['late_possible']) or 'none'}.", ""]
        for b in s["barriers"]:
            out += [f"Barrier before {cell(b['before'])}: wait until the window starting "
                    f"{cell(b['wait_for_window_start'])} has a row ({cell(b['why'])}).", ""]
        for key in ("recovery", "replay"):
            if key in exp:
                out += [f"{key.capitalize()}: " + ", ".join(f"{cell(k)} = {cell(v)}" for k, v in exp[key].items()) + ".", ""]
        out += ["### Expected final booking state", ""] + table(
            ["booking", "ver.", "status", "amount_minor", "cur.", "booked_at", "customer", "property", "from"],
            [[b["booking_id"], b["booking_version"], b["status"], b["amount_minor"], b["currency"], b["booked_at"],
              b["customer_id"], b["property_id"], b["event_ref"]] for b in exp["bookings"]])
        if s["analytics"]:
            out += analytics(name)
    return "\n".join(out).rstrip("\n") + "\n"


if __name__ == "__main__":
    sys.stdout.write(render())
