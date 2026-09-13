"""Runner fixtures: a migrated database per test (tests/conftest.py) and Runners on it as
warehouse_runner. Stage logs of every test are kept when SRP_M6_DIR is set (M6 evidence)."""

import json
import os
from pathlib import Path

import pytest

from tests.runner.support import core, dsn

EVIDENCE = os.environ.get("SRP_M6_DIR")


@pytest.fixture
def make_runner(db, tmp_path, request):
    runners = []

    def make(input_mode="fixture", **kwargs):
        r = core.Runner(dsn(db), input_mode=input_mode, work_dir=tmp_path / f"dbt-{len(runners)}", **kwargs)
        runners.append(r)
        return r

    yield make
    for r in runners:
        r.close()
    if EVIDENCE:
        with db.connect() as su:
            rows = su.execute(
                "SELECT s.run_id, s.stage, s.attempt, s.status, s.error_category, s.error_detail, "
                "s.ended_at - s.started_at AS took FROM ops.stage s ORDER BY s.stage_id").fetchall()
            run_states = su.execute("SELECT run_id, state, category, detail FROM ops.run_event ORDER BY event_id").fetchall()
            ticks = su.execute("SELECT outcome, reason, run_id FROM ops.tick ORDER BY tick_id").fetchall()
        out = Path(EVIDENCE) / "stage-logs"
        out.mkdir(parents=True, exist_ok=True)
        (out / f"{request.node.name}.json").write_text(json.dumps(
            {"stages": rows, "states": run_states, "ticks": ticks}, default=str, indent=1) + "\n")
