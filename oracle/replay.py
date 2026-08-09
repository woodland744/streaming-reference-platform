"""Independent reference replay of the hand-written analytics expectations (KTD57).

A second, deliberately plain derivation of every expected key, from the scenario inputs alone: the
booking events, the dimension revisions and the fee entries of each phase. It shares no code with
the dbt models, the loader or the authoring helpers, imports only the standard library, and runs
in the oracle container, where the implementation is not present. If the replay and the
hand-typed expectation disagree, one of them is wrong; check.py fails and names the key.

The rules it replays (plan R15-R23, KTD9, KTD32, KTD53):
- every analytics emission is accepted; a booking's row is its highest revision;
- dimension revisions load in phase, then file order; an identical re-delivery stores nothing;
  two payloads for one (dimension, key, revision) are a dimension_conflict and both are left
  out; per (key, valid_from) the highest revision wins; intervals are half-open and end at the
  next valid_from or the open-end sentinel;
- fee entries load the same way; the first payload of a fee_entry_id wins and later ones are
  fee_entry_conflict; a reversal whose parent is absent is staged; a parent that is not earned
  or differs in currency, booking or property is reversal_mismatch; reversals of one parent are
  taken in load order and one that takes the total past the earned amount is over_reversal;
- missing versions give the unknown member and an unresolved key; deleted bookings count in no
  booking group; dates are the UTC date of the timestamp; publication is blocked while anything
  is unresolved, and the last published phase stays published;
- a metric sums the marts over its inclusive date range, regions and currency.
"""

import json
from collections import Counter, defaultdict

OPEN_END = "9999-12-31T00:00:00.000000Z"
UNKNOWN = "unknown"
ATTRIBUTE = {"customer": "segment", "property": "region"}


def read(path):
    def no_duplicates(pairs):
        keys = [k for k, _ in pairs]
        if len(keys) != len(set(keys)):
            raise ValueError(f"{path}: duplicate key")
        return dict(pairs)
    with open(path, "rb") as f:
        return json.loads(f.read().decode("utf-8"), object_pairs_hook=no_duplicates)


def content(entry):
    return json.dumps({k: v for k, v in entry.items() if k != "phase"}, sort_keys=True)


def loaded(entries, phase):
    """(stored, retried): entries loaded up to `phase` in load order (phase, then file order),
    each as (file index, entry); an identical re-delivery is retried, not stored."""
    seen, stored, retried = set(), [], []
    for index, entry in sorted(enumerate(entries), key=lambda e: e[1]["phase"]):
        if entry["phase"] > phase:
            continue
        key = content(entry)
        (retried if key in seen else stored).append((index, entry))
        seen.add(key)
    return stored, retried


def histories(revisions, phase):
    stored, _ = loaded(revisions, phase)
    payloads = defaultdict(list)
    for index, d in stored:
        payloads[(d["dimension_name"], d["natural_key"], d["revision"])].append((index, d))
    conflicts = [{"dimension_name": d["dimension_name"], "natural_key": d["natural_key"],
                  "revision": d["revision"], "entry_index": index}
                 for group in payloads.values() if len(group) > 1 for index, d in group]
    out = {}
    for name, attribute in ATTRIBUTE.items():
        best = {}
        for (dim, key, revision), group in payloads.items():
            if dim != name or len(group) > 1:
                continue
            d = group[0][1]
            slot = (key, d["valid_from"])
            if slot not in best or revision > best[slot]["revision"]:
                best[slot] = d
        rows = []
        for key in sorted({k for k, _ in best}):
            starts = sorted(vf for k, vf in best if k == key)
            for i, start in enumerate(starts):
                d = best[(key, start)]
                end = starts[i + 1] if i + 1 < len(starts) else OPEN_END
                rows.append({"natural_key": key, "revision": d["revision"], "valid_from": start, "valid_to": end,
                             "is_current": end == OPEN_END, attribute: d["attributes"].get(attribute)})
        out[name] = rows
    return out, conflicts


def at(history, key, when, attribute):
    """The attribute of the interval of `key` holding `when`, or None."""
    for row in history:
        if row["natural_key"] == key and row["valid_from"] <= when < row["valid_to"]:
            return row[attribute]
    return None


def fee_decisions(entries, phase):
    stored, retried = loaded(entries, phase)
    first, rejections, accepted, staged = {}, [], [], []
    for index, f in stored:
        if f["fee_entry_id"] in first:
            rejections.append({"fee_entry_id": f["fee_entry_id"], "entry_index": index, "reason": "fee_entry_conflict"})
        else:
            first[f["fee_entry_id"]] = f
    reversed_total = Counter()
    for index, f in stored:
        if first.get(f["fee_entry_id"]) is not f:
            continue
        if f["entry_type"] == "earned":
            accepted.append(f)
            continue
        parent = first.get(f["reversed_entry_id"])
        if parent is None:
            staged.append(f)
        elif parent["entry_type"] != "earned" or any(parent[k] != f[k] for k in ("currency", "booking_id", "property_id")):
            rejections.append({"fee_entry_id": f["fee_entry_id"], "entry_index": index, "reason": "reversal_mismatch"})
        elif reversed_total[parent["fee_entry_id"]] - f["fee_minor"] <= parent["fee_minor"]:
            reversed_total[parent["fee_entry_id"]] -= f["fee_minor"]
            accepted.append(f)
        else:
            rejections.append({"fee_entry_id": f["fee_entry_id"], "entry_index": index, "reason": "over_reversal"})
    retries = [{"fee_entry_id": f["fee_entry_id"], "entry_index": index} for index, f in retried]
    return accepted, staged, rejections, retries


def display(minor, exponent):
    sign, minor = ("-" if minor < 0 else ""), abs(minor)
    if exponent == 0:
        return f"{sign}{minor}"
    return f"{sign}{minor // 10 ** exponent}.{minor % 10 ** exponent:0{exponent}d}"


def metric(query, marts, exponents):
    f = query["filter"]

    def chosen(row):
        return (f["date_from"] <= row["date"] <= f["date_to"] and row["currency"] == f["currency"]
                and (f["regions"] is None or row["region"] in f["regions"]))
    bookings = [r for r in marts["mart_booking_daily"] if chosen(r)]
    fees = [r for r in marts["mart_fee_daily"] if chosen(r)]
    count = sum(r["bookings"] for r in bookings)
    cancelled = sum(r["cancelled_bookings"] for r in bookings)
    active = sum(r["active_booking_value_minor"] for r in bookings)
    net = sum(r["net_fee_minor"] for r in fees)
    exponent = exponents[f["currency"]]
    return {"filter": f, "bookings": count,
            "cancellation_rate": None if count == 0 else {"numerator": cancelled, "denominator": count},
            "active_booking_value_minor": active, "net_fee_revenue_minor": net,
            "display": {"active_booking_value": display(active, exponent), "net_fee_revenue": display(net, exponent)}}


def replay(scenario, dimensions, fees, expected, exponents):
    """Every phase of one analytics scenario, keyed like the expectation. The metric filters are
    taken from the expectation (they are queries); their values are replayed."""
    phases, published = [], None
    for want in expected["phases"]:
        n = want["phase"]
        events = [e["event"] for e in scenario["emissions"] if e.get("phase", 1) <= n]
        latest = {}
        for e in events:
            if e["booking_id"] not in latest or e["booking_version"] > latest[e["booking_id"]]["booking_version"]:
                latest[e["booking_id"]] = e
        history, conflicts = histories(dimensions["revisions"], n)
        unresolved, bookings = [], []
        for b in latest.values():
            segment = at(history["customer"], b["customer_id"], b["booked_at"], "segment")
            region = at(history["property"], b["property_id"], b["booked_at"], "region")
            for kind, key, value in (("customer", b["customer_id"], segment), ("property", b["property_id"], region)):
                if value is None:
                    unresolved.append({"kind": kind, "key": key, "as_of": b["booked_at"], "referenced_by": b["booking_id"]})
            bookings.append({**{k: b[k] for k in ("booking_id", "booking_version", "status", "amount_minor", "currency",
                                                  "booked_at", "customer_id", "property_id")},
                             "customer_segment": UNKNOWN if segment is None else segment,
                             "property_region": UNKNOWN if region is None else region})
        accepted, staged, rejections, retries = fee_decisions(fees["entries"], n)
        fee_rows = []
        for f in accepted:
            region = at(history["property"], f["property_id"], f["effective_at"], "region")
            if region is None:
                unresolved.append({"kind": "property", "key": f["property_id"], "as_of": f["effective_at"],
                                   "referenced_by": f["fee_entry_id"]})
            if f["booking_id"] not in latest:
                unresolved.append({"kind": "fee_booking", "key": f["booking_id"], "referenced_by": f["fee_entry_id"]})
            fee_rows.append({**{k: f[k] for k in ("fee_entry_id", "booking_id", "property_id", "entry_type", "fee_minor",
                                                  "currency", "effective_at", "reversed_entry_id")},
                             "property_region": UNKNOWN if region is None else region,
                             "booking_resolved": f["booking_id"] in latest})
        for f in staged:
            unresolved.append({"kind": "reversal_parent", "key": f["reversed_entry_id"], "referenced_by": f["fee_entry_id"]})
        booking_groups = defaultdict(lambda: [0, 0, 0])
        for b in bookings:
            if b["status"] == "deleted":
                continue
            g = booking_groups[(b["booked_at"][:10], b["property_region"], b["currency"])]
            g[0] += 1
            g[1] += b["status"] == "cancelled"
            g[2] += b["amount_minor"] if b["status"] == "confirmed" else 0
        fee_groups = Counter()
        for f in fee_rows:
            fee_groups[(f["effective_at"][:10], f["property_region"], f["currency"])] += f["fee_minor"]
        marts = {
            "mart_booking_daily": [{"date": d, "region": r, "currency": c, "bookings": g[0], "cancelled_bookings": g[1],
                                    "active_booking_value_minor": g[2]} for (d, r, c), g in booking_groups.items()],
            "mart_fee_daily": [{"date": d, "region": r, "currency": c, "net_fee_minor": v}
                               for (d, r, c), v in fee_groups.items()],
        }
        publication = "blocked_unresolved" if unresolved else "published"
        if publication == "published":
            published = n
        phases.append({
            "phase": n, "publication": publication, "published_phase": published,
            "fct_booking_event": [e["event_id"] for e in events], "fct_booking": bookings,
            "dim_customer_history": history["customer"], "dim_property_history": history["property"],
            "dimension_conflicts": conflicts, "fct_booking_fee": fee_rows, "fee_rejections": rejections,
            "fee_retries": retries,
            "staged_reversals": [{"fee_entry_id": f["fee_entry_id"], "reversed_entry_id": f["reversed_entry_id"]}
                                 for f in staged],
            "unresolved": unresolved, **marts,
            "metrics": [metric(q, marts, exponents) for q in want["metrics"]],
        })
    return phases


def bag(value):
    rows = value if isinstance(value, list) else [value]
    return Counter(json.dumps(r, sort_keys=True) for r in rows)


def differences(expected, replayed):
    """[(phase, key)] where the hand-written expectation and the replay differ."""
    out = []
    for want, got in zip(expected["phases"], replayed):
        for key in sorted(set(want) | set(got)):
            if bag(want.get(key)) != bag(got.get(key)):
                out.append((want["phase"], key))
    if len(expected["phases"]) != len(replayed):
        out.append((None, "phases"))
    return out
