"""Renders a live run's evidence directory (scripts/live_run.sh reference) as Markdown: the frozen
window, every raw sample, each indicator's calculation (numerator, denominator, missed samples,
the reasons of the bad ones, rolling alerts), the data checks, the result as observed, and the
limitations. Every number comes from report.json (quality.evaluator) and run.json.

Usage: python scripts/render_reference.py EVIDENCE_DIR > reference.md
"""

import json
import sys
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


def render(directory):
    d = Path(directory)
    report = json.loads((d / "report.json").read_bytes())
    run = json.loads((d / "run.json").read_bytes())
    out = [f"# Reference run {run['run']}", "",
           f"Window `{report['window_id']}`, frozen at {report['frozen_at']} with definition SHA-256 "
           f"`{report['definition_sha256']}`; every sample was taken after the freeze: "
           f"{report['first_sample_after_freeze']}.", "",
           f"Stream: seed {run['seed']}, {run['count']} generated events at 5 events/s, started "
           f"{run['stream_started_at']} (epoch s), topic `{run['topic']}`, Flink job `{run['job']}`.", "",
           "Definition:", "", "```json", json.dumps(report["definition"], indent=1, sort_keys=True), "```", "",
           f"**Result as observed: {'passed' if report['passed'] else 'failed'}.**", ""]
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
    sys.stdout.write(render(sys.argv[1]))
