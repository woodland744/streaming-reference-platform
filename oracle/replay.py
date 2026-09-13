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
  booking group; dates are the UTC date of the timestamp; in fixture mode publication is blocked
  while anything is unresolved (live mode publishes anyway), and the last published phase stays
  published;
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
        # fixture mode blocks on any unresolved key (R18); live mode publishes with them visible
        publication = "blocked_unresolved" if unresolved and expected["mode"] == "fixture" else "published"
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


# ------------------------------------------------------------------ ingestion (every scenario)
# A second derivation of every scenario's ingestion expectation: which emissions are accepted,
# which are rejected and why (and with which earlier emission they collide), which are retries,
# and the final booking rows. Rules (plan R1-R5, KTD3-KTD5, contracts/booking-envelope/v1):
# - contract: the payload must be strict JSON (integers only, within +-(2^53-1), no duplicate
#   keys); schema_version missing or not an integer is invalid_contract, another integer is
#   unknown_schema_version; then every field of the v1 envelope (no others), ids and
#   timestamps by their patterns and the calendar; then status must match event_type;
# - a payload byte-identical to an earlier one is a retry of the first emission that carried it;
# - an event_id already accepted with other content is event_id_conflict;
# - a (booking, version) already accepted under another event_id is revision_duplicate when the
#   envelope without event_id and emitted_at is the same, else revision_conflict;
# - a greater version after a deletion is restore_after_delete (with the deletion);
# - anything else is accepted; it becomes the booking's row only if its version is the highest.
# Late classification is stream timing and is not replayed.

import re  # noqa: E402
from datetime import datetime  # noqa: E402

LIMIT = 2 ** 53 - 1
FIELDS = ("event_id", "event_type", "booking_id", "booking_version", "event_time", "emitted_at", "schema_version",
          "booked_at", "customer_id", "property_id", "status", "amount_minor", "currency")
STATUS_BY_TYPE = {"booking_created": "confirmed", "booking_updated": "confirmed",
                  "booking_cancelled": "cancelled", "booking_deleted": "deleted"}
ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z")
ROW = ("booking_id", "booking_version", "status", "amount_minor", "currency", "booked_at", "customer_id", "property_id")


class Invalid(ValueError):
    pass


def strict(raw):
    def pairs(items):
        if len({k for k, _ in items}) != len(items):
            raise Invalid("duplicate key")
        return dict(items)

    def no_float(text):
        raise Invalid("not an integer")

    try:
        value = json.loads(raw, object_pairs_hook=pairs, parse_float=no_float, parse_constant=no_float)
    except (ValueError, RecursionError):
        raise Invalid("not JSON") from None

    def walk(v):
        if isinstance(v, bool) or v is None:
            return
        if isinstance(v, int) and not -LIMIT <= v <= LIMIT:
            raise Invalid("integer out of range")
        for child in (v.values() if isinstance(v, dict) else v if isinstance(v, list) else ()):
            walk(child)
    walk(value)
    return value


def contract_reason(event):
    """None for a valid v1 envelope, else the contract's rejection reason."""
    if not isinstance(event, dict):
        return "invalid_contract"
    version = event.get("schema_version")
    if not isinstance(version, int) or isinstance(version, bool):
        return "invalid_contract"
    if version != 1:
        return "unknown_schema_version"
    if set(event) != set(FIELDS):
        return "invalid_contract"
    for key in ("event_id", "booking_id", "customer_id", "property_id"):
        if not isinstance(event[key], str) or not ID.fullmatch(event[key]):
            return "invalid_contract"
    for key in ("event_time", "emitted_at", "booked_at"):
        if not isinstance(event[key], str) or not TIMESTAMP.fullmatch(event[key]):
            return "invalid_contract"
        try:
            datetime.strptime(event[key], "%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError:
            return "invalid_contract"
    for key, low in (("booking_version", 1), ("amount_minor", 0)):
        value = event[key]
        if not isinstance(value, int) or isinstance(value, bool) or not low <= value <= LIMIT:
            return "invalid_contract"
    if event["event_type"] not in STATUS_BY_TYPE or event["status"] not in ("confirmed", "cancelled", "deleted") \
            or event["currency"] not in ("EUR", "JPY", "USD"):
        return "invalid_contract"
    if STATUS_BY_TYPE[event["event_type"]] != event["status"]:
        return "status_type_mismatch"
    return None


def canonical_key(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def ingest(scenario):
    """{"accepted", "retries", "rejected", "bookings"} for one scenario, in emission order."""
    seen_payloads, ledger, revisions, current = {}, {}, {}, {}
    accepted, retries, rejected = [], [], []
    for emission in scenario["emissions"]:
        ref = emission["ref"]
        payload = emission["raw"] if "raw" in emission else canonical_key(emission["event"])
        if payload in seen_payloads:
            retries.append({"ref": ref, "of": seen_payloads[payload]})
            continue
        seen_payloads[payload] = ref
        try:
            event = strict(payload) if "raw" in emission else emission["event"]
        except Invalid:
            rejected.append({"ref": ref, "reason": "invalid_contract"})
            continue
        reason = contract_reason(event)
        if reason:
            rejected.append({"ref": ref, "reason": reason})
            continue
        if event["event_id"] in ledger:
            rejected.append({"ref": ref, "reason": "event_id_conflict", "collides_with": ledger[event["event_id"]][0]})
            continue
        slot = (event["booking_id"], event["booking_version"])
        if slot in revisions:
            other_ref, other = revisions[slot]
            same = canonical_key({k: v for k, v in other.items() if k not in ("event_id", "emitted_at")}) == \
                canonical_key({k: v for k, v in event.items() if k not in ("event_id", "emitted_at")})
            rejected.append({"ref": ref, "reason": "revision_duplicate" if same else "revision_conflict",
                             "collides_with": other_ref})
            continue
        state = current.get(event["booking_id"])
        if state and state[1]["status"] == "deleted" and event["booking_version"] > state[1]["booking_version"]:
            rejected.append({"ref": ref, "reason": "restore_after_delete", "collides_with": state[0]})
            continue
        ledger[event["event_id"]] = (ref, event)
        revisions[slot] = (ref, event)
        accepted.append(ref)
        if state is None or event["booking_version"] > state[1]["booking_version"]:
            current[event["booking_id"]] = (ref, event)
    bookings = [{**{k: e[k] for k in ROW}, "event_ref": ref} for ref, e in current.values()]
    return {"accepted": accepted, "retries": retries, "rejected": rejected, "bookings": bookings}


INGESTION_KEYS = ("accepted", "retries", "rejected", "bookings")


def ingestion_differences(scenario):
    """The ingestion keys where the scenario's hand-written expectation and the replay differ."""
    got = ingest(scenario)
    return [key for key in INGESTION_KEYS if bag(scenario["expected"][key]) != bag(got[key])]
