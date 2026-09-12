"""Runs tests/infra/test_teardown.sh (KTD76): the clean-clone teardown against a shim docker."""

import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]


def test_the_teardown_stops_one_offs_first_and_fails_on_leftovers():
    proc = subprocess.run(["bash", str(REPO / "tests/infra/test_teardown.sh")], capture_output=True, text=True)
    assert proc.returncode == 0 and proc.stdout.count("ok: ") == 2, proc.stdout + proc.stderr
