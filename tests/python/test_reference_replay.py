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
    assert sorted(result["scenarios"]) == sorted(check.analytics_names()) and len(result["scenarios"]) == 11
    assert result["problems"] == []


def test_the_ingestion_replay_agrees_with_every_scenario():
    result = check.replay_ingestion()
    assert len(result["scenarios"]) == 21 and result["problems"] == []
    analytics = [n for n, r in result["scenarios"].items() if "analytics_assumption" in r]
    assert len(analytics) == 11


def test_each_planted_error_is_reported_at_its_key():
    result = check.planted(exponents())
    assert len(result["controls"]) == len(check.PLANTED) + len(check.PLANTED_INGESTION) and result["problems"] == []


def test_an_analytics_scenario_with_a_rejection_breaks_the_assumption(tmp_path, monkeypatch):
    """Item 5's assertion can fail: an analytics scenario that declares a rejection is reported."""
    import shutil
    (tmp_path / "scenarios").mkdir()
    for f in (REPO / "scenarios").glob("*.json"):
        shutil.copy(f, tmp_path / "scenarios")
    s = replay.read(tmp_path / "scenarios" / "fee-reversal.json")
    s["expected"]["rejected"] = [{"ref": "e1", "reason": "invalid_contract"}]
    (tmp_path / "scenarios" / "fee-reversal.json").write_text(__import__("json").dumps(s), "utf-8")
    monkeypatch.setattr(check, "COMMITTED", str(tmp_path))
    problems = check.replay_ingestion()["problems"]
    assert "fee-reversal: an analytics scenario must accept every emission once" in problems


@pytest.mark.parametrize("path", sorted((REPO / "oracle").glob("*.py")), ids=lambda p: p.name)
def test_the_oracle_imports_only_the_standard_library(path):
    allowed = set(sys.stdlib_module_names) | {"replay"}
    for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
        names = [a.name for a in node.names] if isinstance(node, ast.Import) else \
            [node.module] if isinstance(node, ast.ImportFrom) else []
        assert {n.split(".")[0] for n in names} <= allowed, (path.name, names)
