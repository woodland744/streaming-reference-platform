"""Renders a live run's evidence directory (scripts/live_run.sh reference) as Markdown: the frozen
window, every raw sample, each indicator's calculation (numerator, denominator, missed samples,
the reasons of the bad ones, rolling alerts), the data checks, the result as observed, and the
limitations. Every number comes from report.json (quality.evaluator), run.json and the producer's
manifest.json.

Usage: python scripts/render_reference.py EVIDENCE_DIR [REPORT] > reference.md
(REPORT defaults to report.json; a report recomputed by `quality.evaluator --recompute` is named here.)
"""

import json
import statistics
import sys
from datetime import datetime, timedelta
from pathlib import Path

LIMITATIONS = [
    "One run on one host: it shows what this stack did once, not a distribution.",
    "The stream is the seeded generator at 5 events/s with one declared injected pause; real traffic varies.",
    "Freshness is measured against emitted_at stamped by the producer on this host; producer, Kafka, Flink and "
    "PostgreSQL share one clock, so cross-host clock skew is not exercised.",
    "Samples are taken by the sampler process inside the warehouse-runner container; a sample it could not take "
    "counts as missed, which the evaluator reports rather than hides.",
    "Completeness covers the producer's manifest only (every generated event is valid, so none is declared invalid).",
]


def fmt(v):
    return "" if v is None else (f"{v:.1f}" if isinstance(v, float) else str(v))


def describe(slot):
    age = "" if slot.get("age_s") is None else f", {slot['age_s']:.1f} s"
    return f"slot {slot['slot']} ({slot['scheduled_at']}, {slot['reason']}{age})"


def context(report, manifest):
    """Facts derived from the raw files, so the evidence quotes none by hand: the stream's start,
    the injected pause's interval, the bad samples and each indicator's age range."""
    generated = manifest["generated"]
    start = datetime.fromisoformat(generated["start"])
    lines = [f"- Stream: {generated['count']} events from {start.isoformat()} at 5 events/s; last emission "
             f"{manifest['final_emission_at']}."]
    if generated.get("pause"):
        p = generated["pause"]
        begin = start + timedelta(seconds=p["at"] * 0.2)
        lines.append(f"- Injected pause (declared, counted): after event {p['at']}, from {begin.isoformat()} "
                     f"to {(begin + timedelta(seconds=p['seconds'])).isoformat()}.")
    for name, r in report["freshness"].items():
        ages = [s["age_s"] for s in r["slots"] if s.get("age_s") is not None]
        bad = [describe(s) for s in r["slots"] if s.get("good") is False]
        rng = f"{min(ages):.1f} / {statistics.median(ages):.1f} / {max(ages):.1f} s" if ages else "none"
        lines.append(f"- {name.replace('_', ' ')}: age min / median / max {rng}; bad samples: {', '.join(bad) or 'none'}.")
    return lines


def render(directory, report_name="report.json"):
    d = Path(directory)
    report = json.loads((d / report_name).read_bytes())
    run = json.loads((d / "run.json").read_bytes())
    manifest = json.loads((d / "manifest.json").read_bytes())
    out = [f"# Reference run {run['run']}", "",
           f"Window `{report['window_id']}`, frozen at {report['frozen_at']} with definition SHA-256 "
           f"`{report['definition_sha256']}`; every sample was taken after the freeze: "
           f"{report['first_sample_after_freeze']}.", "",
           f"Stream: seed {run['seed']}, {run['count']} generated events at 5 events/s, started "
           f"{run['stream_started_at']} (epoch s), topic `{run['topic']}`, Flink job `{run['job']}`.", "",
           "Definition:", "", "```json", json.dumps(report["definition"], indent=1, sort_keys=True), "```", "",
           *([f"Freshness results recomputed from this report's samples (`{report_name}`, "
               "`quality.evaluator --recompute`); the data checks are the run's own.", ""] if report.get("recomputed") else []),
           f"**Result as observed: {'passed' if report['passed'] else 'failed'}.**", "", "## Context", "",
           *context(report, manifest), ""]
    for name, r in report["freshness"].items():
        out += [f"## {name.replace('_', ' ')}", "",
                f"Threshold {r['threshold_s']} s, objective {r['objective']}: {r['numerator']} good of "
                f"{r['denominator']} counted samples ({r['excluded']} excluded), missed {r['missed']}, "
                f"bad {r['bad']}: **{'passed' if r['passed'] else 'failed'}**.", "",
                f"Rolling alerts: {r['rolling_alerts'] or 'none'}.", "",
                "| slot | scheduled | good | reason | age (s) |", "|---|---|---|---|---|"]
        out += [f"| {s['slot']} | {s['scheduled_at']} | {s.get('good', 'excluded')} | "
                f"{fmt(s.get('reason') or s.get('excluded'))} | {fmt(s.get('age_s'))} |" for s in r["slots"]]
        out.append("")
    out += ["## Data checks", ""]
    for name, c in report["checks"].items():
        detail = {k: v for k, v in c.items() if k != "passed"}
        out.append(f"- {name.replace('_', ' ')}: **{'passed' if c['passed'] else 'failed'}**, {json.dumps(detail)}")
    out += ["", "## Raw samples", "", "| slot | scheduled | sampled | source newest | analytical newest | run | ledger rows |",
            "|---|---|---|---|---|---|---|"]
    out += [f"| {s['slot']} | {s['scheduled_at']} | {s['sampled_at']} | {fmt(s['source_newest'])} | "
            f"{fmt(s['analytical_newest'])} | {fmt(s['run_id'])} | {s['ledger_rows']} |" for s in report["samples"]]
    out += ["", "## Limitations", ""] + [f"- {x}" for x in LIMITATIONS]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    sys.stdout.write(render(*sys.argv[1:3]))
