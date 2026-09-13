"""Renders the Grafana operations dashboard (U16; R36, KTD12) to
monitoring/grafana/dashboards/operations.json from the panel list below, which is also the list
the monitoring check queries. Run it after editing PANELS; tests/infra/test_dashboard.py fails when
the committed JSON differs.

Usage: python scripts/render_dashboard.py [--check]
"""

import json
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
OUT = REPO / "monitoring/grafana/dashboards/operations.json"
DATASOURCE = {"type": "prometheus", "uid": "prometheus"}

# (title, unit, [(legend, PromQL)], description). Every query must return a series while the
# stack runs a stream (scripts/check_monitoring.py).
PANELS = [
    ("Consumer lag (records)", "short",
     [("pending", "sum(flink_taskmanager_job_task_operator_pendingRecords)")],
     "Records the Kafka source has not read yet, from the Flink Kafka source metrics (no Kafka exporter, KTD12)."),
    ("Checkpoint duration", "ms",
     [("last", "max(flink_jobmanager_job_lastCheckpointDuration)")],
     "Duration of the last completed checkpoint."),
    ("Checkpoints", "short",
     [("completed", "max(flink_jobmanager_job_numberOfCompletedCheckpoints)"),
      ("failed", "max(flink_jobmanager_job_numberOfFailedCheckpoints)")],
     "Completed and failed checkpoints of the running job."),
    ("Ledger sink retries and writes", "short",
     [("retries", "sum(flink_taskmanager_job_task_operator_ledgerRetries)"),
      ("writes", "sum(flink_taskmanager_job_task_operator_ledgerWrites)")],
     "Transient database errors the ledger sink retried, and the events it wrote."),
    ("Runner outcomes (15 min)", "short",
     [("{{outcome}}", "sum by (outcome) (increase(srp_runner_ticks_total[15m]))")],
     "Scheduled ticks by outcome: published, no_change, blocked_stale, skipped and the failures."),
    ("Reconciliation backlog", "short",
     [("pending", "srp_reconciliation_pending")],
     "Late-routed events in the ledger that the published run does not include yet (from SQL, per tick)."),
    ("Freshness", "s",
     [("{{indicator}}", "srp_freshness_seconds"), ("published input age", "srp_published_input_age_seconds")],
     "Age of the newest accepted event (source) and of the newest event in the published run (analytical); "
     "objectives 30 s and 120 s."),
    ("SLO status", "percentunit",
     [("{{indicator}} good ratio", "srp_slo_good_ratio"), ("{{indicator}} alerting", "srp_slo_alerting")],
     "Good over counted samples of the sampler's window (objective 29/30) and the rolling-window alert."),
]


def dashboard():
    panels = []
    for i, (title, unit, targets, description) in enumerate(PANELS):
        panels.append({
            "id": i + 1, "type": "timeseries", "title": title, "description": description, "datasource": DATASOURCE,
            "gridPos": {"x": 12 * (i % 2), "y": 8 * (i // 2), "w": 12, "h": 8},
            "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}},
            "targets": [{"refId": chr(65 + j), "datasource": DATASOURCE, "expr": expr, "legendFormat": legend}
                        for j, (legend, expr) in enumerate(targets)],
        })
    return {"uid": "srp-operations", "title": "Streaming reference platform: operations", "editable": False,
            "schemaVersion": 39, "time": {"from": "now-1h", "to": "now"}, "refresh": "30s", "tags": ["srp"],
            "panels": panels}


def render():
    return (json.dumps(dashboard(), indent=2, sort_keys=True) + "\n").encode()


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if argv == ["--check"]:
        return 0 if OUT.read_bytes() == render() else 1
    OUT.write_bytes(render())
    return 0


if __name__ == "__main__":
    sys.exit(main())
