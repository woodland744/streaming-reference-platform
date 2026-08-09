"""The independent reference replay of the analytics expectations (KTD57), run here as well as in
the oracle container: it agrees with every hand-written expectation, it reports exactly the key of
each planted error, and it imports only the standard library."""

import ast
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "oracle"))

import check  # noqa: E402
import replay  # noqa: E402

check.COMMITTED = str(REPO)  # the committed layout is the repo's own


def exponents():
    currencies = replay.read(REPO / "contracts" / "currencies.json")["currencies"]
    return {code: c["exponent"] for code, c in currencies.items()}


def test_the_replay_agrees_with_every_analytics_expectation():
    result = check.replay_all(exponents())
    assert sorted(result["scenarios"]) == sorted(check.analytics_names()) and len(result["scenarios"]) == 9
    assert result["problems"] == []


def test_each_planted_error_is_reported_at_its_key():
    result = check.planted(exponents())
    assert len(result["controls"]) == len(check.PLANTED) and result["problems"] == []


@pytest.mark.parametrize("path", sorted((REPO / "oracle").glob("*.py")), ids=lambda p: p.name)
def test_the_oracle_imports_only_the_standard_library(path):
    allowed = set(sys.stdlib_module_names) | {"replay"}
    for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
        names = [a.name for a in node.names] if isinstance(node, ast.Import) else \
            [node.module] if isinstance(node, ast.ImportFrom) else []
        assert {n.split(".")[0] for n in names} <= allowed, (path.name, names)
