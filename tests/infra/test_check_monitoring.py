"""The monitoring check's own branches (U16), against a stub of the Prometheus and Grafana APIs: it
passes when every target is up and every panel query returns a series, and names the target or
panel otherwise. The live check runs in the m7 combination (make monitoring-check)."""

import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import check_monitoring  # noqa: E402

BOARD = json.loads((REPO / "monitoring/grafana/dashboards/operations.json").read_bytes())
JOBS = ["prometheus", "flink", "warehouse-runner", "slo-sampler"]


def stub(targets, empty_expr=None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def reply(self, body):
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/api/v1/targets":
                self.reply({"data": {"activeTargets": targets}})
            else:
                self.reply({"dashboard": BOARD})

        def do_POST(self):
            query = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["queries"][0]
            values = [] if query["expr"] == empty_expr else [[1.0]]
            frame = {"data": {"values": [[0], *values]}} if values else {"data": {"values": []}}
            self.reply({"results": {query["refId"]: {"frames": [frame]}}})

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_port}"


def target(job, health="up"):
    return {"labels": {"job": job, "instance": f"{job}:1"}, "health": health}


def check(targets, empty_expr=None):
    server, url = stub(targets, empty_expr)
    try:
        rows, t_fail = check_monitoring.targets(url, JOBS)
        panels, p_fail = check_monitoring.panels(url)
    finally:
        server.shutdown()
    return t_fail + p_fail, panels


def test_every_target_up_and_every_panel_non_empty_passes():
    failures, panels = check([target(j) for j in JOBS])
    assert failures == [] and len(panels) == sum(len(p["targets"]) for p in BOARD["panels"])


@pytest.mark.parametrize(("targets", "empty", "message"), [
    ([target(j) for j in JOBS[:3]], None, "no target for job slo-sampler"),
    ([target(j, "down" if j == "flink" else "up") for j in JOBS], None, "target flink flink:1 is down"),
    ([target(j) for j in JOBS], "srp_reconciliation_pending", "panel 'Reconciliation backlog' query A returned no series"),
], ids=["missing-job", "target-down", "empty-panel"])
def test_each_failure_is_named(targets, empty, message):
    failures, _ = check(targets, empty)
    assert failures == [message]
