"""The SLO evaluator (U17; R35, R37, KTD72): computes the freshness objectives of an observation
window from its frozen definition and its recorded samples, plus completeness, uniqueness and
referential integrity from the database, and reports raw samples, numerators, denominators,
missed samples, rolling alerts and the result, failures included.

A window definition (frozen and hashed by the sampler before its first sample):
  period_s, samples (None: open-ended), first_sample_at (ISO), sample_tolerance_s,
  objectives: {"source_freshness_s": 30, "analytical_freshness_s": 120, "good": [29, 30]},
  exclusions: [{"from": ISO, "to": ISO, "reason": ...}]   declared before the run; not counted,
  pause: {"after_event_index": I, "seconds": S}         an injected pause: declared and counted, its
                                                          slots bad (from the producer manifest's start,
                                                          or an explicit "from": ISO),
  rolling_alert: {"slots": 5, "bad": 2}.

A scheduled sample is bad when its slot falls inside the declared injected pause (paused), when
it is missing or taken more than sample_tolerance_s late (missed), when the input is empty (no
accepted or published event), or when its age exceeds the threshold (stale). An open-ended window
is evaluated up to its highest recorded slot, so a gap is a missed sample. Ages are sample time minus the newest emitted_at, so a rebuild of old input
never refreshes them (published.freshness).

Usage (dev): python -m quality.evaluator WINDOW_ID REPORT [--manifest PATH ...] [--invalid ID ...]
       python -m quality.evaluator --recompute SAVED_REPORT --out OUT [--manifest PATH ...]
           the freshness results again from a saved report's samples (its data checks are kept)
Exit 0 when every objective passed, 3 when one failed (the report still holds every result).
"""

import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

INDICATORS = (("source_freshness", "source_newest", "source_freshness_s"),
              ("analytical_freshness", "analytical_newest", "analytical_freshness_s"))
SQL = Path(__file__).with_name("indicators.sql")


def ts(value):
    return value if isinstance(value, datetime) or value is None else datetime.fromisoformat(value)


def statements():
    """The named statements of indicators.sql."""
    named, name, lines = {}, None, []
    for line in SQL.read_bytes().decode("utf-8").split("\n"):
        if line.startswith("-- name: "):
            if name:
                named[name] = "\n".join(lines).strip()
            name, lines = line.removeprefix("-- name: ").strip(), []
        elif name and not line.startswith("--"):
            lines.append(line)
    if name:
        named[name] = "\n".join(lines).strip()
    return named


def scheduled(definition, slot):
    return ts(definition["first_sample_at"]) + timedelta(seconds=definition["period_s"] * slot)


def excluded(definition, at):
    return next((x["reason"] for x in definition.get("exclusions", ())
                 if ts(x["from"]) <= at < ts(x["to"])), None)


def pause_interval(definition, manifests=()):
    """[from, to) of the declared injected pause, or None: an explicit "from" in the definition, or
    the producer manifest's start plus the pause's event index at 5 events/s."""
    pause = definition.get("pause")
    if not pause:
        return None
    if pause.get("from"):
        begin = ts(pause["from"])
    else:
        generated = next((m["generated"] for m in manifests if m.get("generated", {}).get("pause")), None)
        if generated is None:
            raise ValueError("the window declares a pause, but no producer manifest says when it started")
        begin = ts(generated["start"]) + timedelta(seconds=0.2 * pause["after_event_index"])
    return begin, begin + timedelta(seconds=pause["seconds"])


def slot_count(definition, samples):
    """The window's slots: its declared count, or for an open-ended window up to the highest
    recorded slot (so a gap or a missed slot before it counts)."""
    if definition["samples"]:
        return definition["samples"]
    return max((s["slot"] for s in samples), default=-1) + 1


def classify(definition, slot, sample, newest_field, threshold_s, pause=None):
    """(good, reason, age_s) of one scheduled slot for one indicator."""
    due = scheduled(definition, slot)
    if pause is not None and pause[0] <= due < pause[1]:
        return False, "paused", None
    if sample is None:
        return False, "missed", None
    if (ts(sample["sampled_at"]) - due).total_seconds() > definition["sample_tolerance_s"]:
        return False, "missed", None
    newest = ts(sample[newest_field])
    if newest is None:
        return False, "empty", None
    age = (ts(sample["sampled_at"]) - newest).total_seconds()
    return (age <= threshold_s), (None if age <= threshold_s else "stale"), age


def evaluate_freshness(definition, samples, slots=None, first_slot=0, pause=None):
    """{indicator: result} over slots first_slot..first_slot+n-1 (n = definition samples, or
    `slots`); each result also says whether its rolling alert is raised at the last slot."""
    n = definition["samples"] if slots is None else slots
    by_slot = {s["slot"]: s for s in samples}
    good_num, good_den = definition["objectives"]["good"]
    alert = definition.get("rolling_alert", {"slots": 5, "bad": 2})
    out = {}
    for name, field, objective in INDICATORS:
        threshold = definition["objectives"][objective]
        rows, recent, alerts, alerting = [], [], [], False
        for slot in range(first_slot, first_slot + n):
            due = scheduled(definition, slot)
            reason_excluded = excluded(definition, due)
            if reason_excluded:
                rows.append({"slot": slot, "scheduled_at": due.isoformat(), "excluded": reason_excluded})
                continue
            good, reason, age = classify(definition, slot, by_slot.get(slot), field, threshold, pause)
            rows.append({"slot": slot, "scheduled_at": due.isoformat(), "good": good, "reason": reason, "age_s": age})
            recent = (recent + [good])[-alert["slots"]:]
            bad_recent = recent.count(False)
            if bad_recent >= alert["bad"] and not alerting:
                alerts.append({"raised_at_slot": slot, "bad_in_last": [bad_recent, len(recent)]})
            alerting = bad_recent >= alert["bad"]
        counted = [r for r in rows if "excluded" not in r]
        good = sum(r["good"] for r in counted)
        out[name] = {"threshold_s": threshold, "numerator": good, "denominator": len(counted),
                     "missed": sum(r["reason"] == "missed" for r in counted),
                     "bad": {k: sum(r["reason"] == k for r in counted) for k in ("paused", "missed", "empty", "stale")},
                     "excluded": len(rows) - len(counted), "objective": f"{good_num}/{good_den}",
                     "passed": bool(counted) and good * good_den >= len(counted) * good_num,
                     "rolling_alerts": alerts, "alerting": alerting, "slots": rows}
    return out


def data_checks(conn, eligible, deadline):
    """Completeness, uniqueness and referential integrity (indicators.sql)."""
    sql = statements()
    rows = conn.execute(sql["completeness"], {"eligible": eligible, "deadline": deadline}).fetchall()
    missing = [e for e, accepted in rows if not accepted]
    ledger_dup, fact_dup = conn.execute(sql["uniqueness"]).fetchone()
    unresolved, orphans = conn.execute(sql["referential_integrity"]).fetchone()
    return {
        "completeness": {"numerator": len(rows) - len(missing), "denominator": len(rows), "missing": missing,
                         "deadline": deadline.isoformat() if deadline else None,
                         "passed": bool(rows) and not missing},
        "uniqueness": {"ledger_duplicates": ledger_dup, "fact_duplicates": fact_dup,
                       "passed": ledger_dup == 0 and fact_dup == 0},
        "referential_integrity": {"unresolved": unresolved, "orphan_fees": orphans,
                                  "passed": unresolved == 0 and orphans == 0},
    }


def eligible_events(manifests, invalid):
    """Event IDs the producer manifests emitted, minus the declared invalid ones, and the batch
    closure (the last emission)."""
    ids, closure = [], None
    for m in manifests:
        ids += [e["event_id"] for e in m["emissions"] if "event_id" in e and e["event_id"] not in invalid]
        closure = max(filter(None, [closure, ts(m["final_emission_at"])]))
    return sorted(set(ids)), closure


def report(conn, window_id, manifests=(), invalid=()):
    definition, digest, frozen_at = conn.execute(
        "SELECT definition, definition_sha256, frozen_at FROM ops.slo_window WHERE window_id = %s", (window_id,)).fetchone()
    cols = ("slot", "scheduled_at", "sampled_at", "source_newest", "analytical_newest", "run_id", "ledger_rows")
    samples = [dict(zip(cols, r)) for r in conn.execute(
        f"SELECT {', '.join(cols)} FROM ops.slo_sample WHERE window_id = %s ORDER BY slot", (window_id,))]
    eligible, closure = eligible_events(manifests, set(invalid))
    deadline = closure + timedelta(seconds=60) if closure else None
    pause = pause_interval(definition, manifests)
    result = {"window_id": window_id, "definition": definition, "definition_sha256": digest,
              "frozen_at": frozen_at.isoformat(), "first_sample_after_freeze": all(
                  ts(s["sampled_at"]) >= frozen_at for s in samples),
              "pause": None if pause is None else [p.isoformat() for p in pause],
              "freshness": evaluate_freshness(definition, samples, slot_count(definition, samples), pause=pause),
              "checks": data_checks(conn, eligible, deadline),
              "samples": [{k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in s.items()} for s in samples]}
    result["passed"] = (all(r["passed"] for r in result["freshness"].values())
                        and all(c["passed"] for c in result["checks"].values()))
    return result


def recompute(saved, manifests=()):
    """A saved report with its freshness results computed again from its own samples and frozen
    definition (the data checks need the database and are kept as they were)."""
    definition, samples = saved["definition"], saved["samples"]
    pause = pause_interval(definition, manifests)
    out = {**saved, "pause": None if pause is None else [p.isoformat() for p in pause],
           "freshness": evaluate_freshness(definition, samples, slot_count(definition, samples), pause=pause),
           "recomputed": True}
    out["passed"] = (all(r["passed"] for r in out["freshness"].values())
                     and all(c["passed"] for c in out["checks"].values()))
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("window_id", nargs="?")
    parser.add_argument("report", nargs="?")
    parser.add_argument("--recompute", metavar="SAVED_REPORT")
    parser.add_argument("--out")
    parser.add_argument("--manifest", action="append", default=[])
    parser.add_argument("--invalid", action="append", default=[])
    args = parser.parse_args(argv)
    manifests = [json.loads(Path(m).read_bytes()) for m in args.manifest]
    if args.recompute:
        if not args.out:
            parser.error("--recompute needs --out")
        out = recompute(json.loads(Path(args.recompute).read_bytes()), manifests)
        target = args.out
    else:
        if not (args.window_id and args.report):
            parser.error("give WINDOW_ID REPORT, or --recompute SAVED_REPORT --out OUT")
        import psycopg

        with psycopg.connect(autocommit=True) as conn:
            out = report(conn, args.window_id, manifests, args.invalid)
        target = args.report
    Path(target).write_text(json.dumps(out, indent=1, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: {"numerator": v["numerator"], "denominator": v["denominator"], "passed": v["passed"]}
                      for k, v in out["freshness"].items()}))
    print(json.dumps({k: v["passed"] for k, v in out["checks"].items()}))
    return 0 if out["passed"] else 3   # 3: an objective failed (reported as observed); 1 is a crash


if __name__ == "__main__":
    sys.exit(main())
