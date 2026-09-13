"""The committed Grafana dashboard is the generator's output (U16): edit scripts/render_dashboard.py."""

import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import render_dashboard  # noqa: E402


def test_the_committed_dashboard_is_rendered_from_the_panel_list():
    assert render_dashboard.OUT.read_bytes() == render_dashboard.render(), "run: python scripts/render_dashboard.py"


def test_every_panel_queries_the_pinned_datasource():
    import json

    board = json.loads(render_dashboard.OUT.read_bytes())
    assert len(board["panels"]) == len(render_dashboard.PANELS) == 8
    for panel in board["panels"]:
        assert panel["datasource"] == {"type": "prometheus", "uid": "prometheus"} and panel["targets"]
        assert all(t["datasource"]["uid"] == "prometheus" and t["expr"] for t in panel["targets"])
