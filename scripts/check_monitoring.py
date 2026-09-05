"""The operations view's live checks (U16; R36), run in the probe container of the m7 combination
while a stream runs (scripts/live_run.sh): every Prometheus target is up, and every query of every
panel of the provisioned Grafana dashboard returns a non-empty series through Grafana's own query
API (so the datasource UID, the provisioning and the PromQL are all exercised). Standard library
only; prints one JSON report and exits 1 when a check fails.

Usage: python check_monitoring.py [--prometheus URL] [--grafana URL] [--expect-jobs a,b,...]
"""

import argparse
import json
import sys
import urllib.request

JOBS = "prometheus,flink,warehouse-runner,slo-sampler"


def get(url):
    with urllib.request.urlopen(url, timeout=20) as r:
        return json.loads(r.read())


def post(url, body):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def targets(prometheus, expected):
    active = get(f"{prometheus}/api/v1/targets")["data"]["activeTargets"]
    rows = [{"job": t["labels"]["job"], "instance": t["labels"]["instance"], "health": t["health"]} for t in active]
    failures = [f"target {r['job']} {r['instance']} is {r['health']}" for r in rows if r["health"] != "up"]
    failures += [f"no target for job {j}" for j in expected if j not in {r["job"] for r in rows}]
    return rows, failures


def panels(grafana):
    board = get(f"{grafana}/api/dashboards/uid/srp-operations")["dashboard"]
    rows, failures = [], []
    for panel in board["panels"]:
        for target in panel["targets"]:
            query = {"refId": target["refId"], "datasource": target["datasource"], "expr": target["expr"],
                     "instant": True, "range": False}
            result = post(f"{grafana}/api/ds/query", {"queries": [query], "from": "now-15m", "to": "now"})
            frames = result["results"][target["refId"]].get("frames", [])
            values = sum(len(f["data"]["values"][-1]) for f in frames if f.get("data", {}).get("values"))
            rows.append({"panel": panel["title"], "expr": target["expr"], "series": len(frames), "values": values})
            if not values:
                failures.append(f"panel '{panel['title']}' query {target['refId']} returned no series")
    return rows, failures


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--prometheus", default="http://prometheus:9090")
    parser.add_argument("--grafana", default="http://grafana:3000")
    parser.add_argument("--expect-jobs", default=JOBS)
    args = parser.parse_args(argv)
    report, failures = {}, []
    report["targets"], f = targets(args.prometheus, args.expect_jobs.split(","))
    failures += f
    report["panels"], f = panels(args.grafana)
    failures += f
    report["failures"] = failures
    report["status"] = "failed" if failures else "passed"
    print(json.dumps(report, indent=1))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
