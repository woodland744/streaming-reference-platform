"""Renders a query experiment's benchmark.json (scripts/benchmark_query.py) as Markdown next to it:
the dataset and its hash, the fixed parameters, the change, table and index sizes, the timing
distributions of cold (first run on a fresh connection) and warm runs per phase, the plans' node
types and buffer counts, the result checksums, the host load, and the limitations. It states what
was observed and makes no improvement claim and no cost translation.

Usage: python scripts/render_benchmark.py EVIDENCE_DIR   (writes EVIDENCE_DIR/benchmark.md)
"""

import json
import statistics
import sys
from pathlib import Path

LIMITATIONS = [
    "One host, one run of each phase: the distributions are of repeated queries within that run.",
    "\"Cold\" is the first execution on a fresh connection: PostgreSQL's shared buffers and the OS page cache "
    "are not cleared (that needs a server restart or host privileges), so a cold run may still hit cached pages. "
    "The plans and their buffer counts were measured warm, after each phase's timed runs.",
    "The planner's costs and these timings are local observations; they are not cloud prices or savings.",
    "The dataset is seeded and synthetic (the generator's 500 customers, 200 properties, three currencies).",
]


def summarize(values):
    """n, min, median, p90 and max of a timing list. p90 uses the inclusive method, so it lies
    within [min, max] for any sample size (the exclusive default extrapolates past the maximum
    for small samples)."""
    p90 = statistics.quantiles(values, n=10, method="inclusive")[-1] if len(values) >= 2 else values[0]
    return {"n": len(values), "min": min(values), "median": statistics.median(values), "p90": p90, "max": max(values)}


def nodes(plan):
    """(node type, relation, shared hit, shared read) of every plan node, depth first."""
    out = [(plan.get("Node Type"), plan.get("Relation Name") or plan.get("Index Name"),
            plan.get("Shared Hit Blocks"), plan.get("Shared Read Blocks"))]
    for child in plan.get("Plans", ()):
        out += nodes(child)
    return out


def render(directory):
    d = Path(directory)
    r = json.loads((d / "benchmark.json").read_bytes())
    ds = r["dataset"]
    out = ["# Query experiment", "",
           f"Dataset: seed {ds['seed']}, {ds['events']} events, {ds['dimensions']} dimension revisions, "
           f"{ds['fee_entries']} fee entries; SHA-256 `{ds['sha256']}`; load outcomes {ds['outcomes']}.", "",
           f"Load {r['load_s']:.0f} s, full warehouse build and publication {r['build_s']:.0f} s (run `{r['run_id']}`).", "",
           "Change (applied between the phases):", "", "```sql", r["change"].strip(), "```", "",
           "Results identical before and after the change: " + ", ".join(
               f"{q} {'yes' if same else 'NO'}" for q, same in r["identical_results"].items()) + ".", ""]
    for phase, p in r["phases"].items():
        out += [f"## {phase.capitalize()} the change", "", f"Host load average (1, 5, 15 min): {' '.join(p['loadavg'])}.", "",
                "| relation | table bytes | index bytes | rows (estimate) |", "|---|---|---|---|"]
        out += [f"| {k} | {v['table_bytes']} | {v['index_bytes']} | {v['rows']} |" for k, v in p["sizes"].items()]
        out.append("")
        for q, m in p["queries"].items():
            params = r["config"]["queries"][q]
            out += [f"### {q} (`sql/metrics/{params['sql']}.sql`)", "",
                    f"Parameters: {json.dumps({k: v for k, v in params.items() if k != 'sql'}, sort_keys=True)}; "
                    f"result checksum `{m['checksum']}`.", "",
                    "| runs | n | min ms | median ms | p90 ms | max ms |", "|---|---|---|---|---|---|"]
            out += [f"| {k} | {s['n']} | {s['min']:.2f} | {s['median']:.2f} | {s['p90']:.2f} | {s['max']:.2f} |"
                    for k, s in ((k, summarize(v)) for k, v in m["timings_ms"].items())]
            top = m["plan"][0]
            out += ["", f"Plan (EXPLAIN ANALYZE, BUFFERS, measured warm): execution {top.get('Execution Time')} ms, planning "
                        f"{top.get('Planning Time')} ms.", "", "| node | relation or index | shared hit | shared read |",
                    "|---|---|---|---|"]
            out += [f"| {n} | {rel or ''} | {hit} | {read} |" for n, rel, hit, read in nodes(top["Plan"])]
            out += ["", "Raw timings (ms): " + json.dumps({k: [round(x, 3) for x in v] for k, v in m["timings_ms"].items()}), ""]
    out += ["## Limitations", ""] + [f"- {x}" for x in LIMITATIONS]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    target = Path(sys.argv[1])
    (target / "benchmark.md").write_text(render(target), encoding="utf-8")
