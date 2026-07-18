"""scripts/evidence.py, driven through its command line inside dev."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
EVIDENCE = REPO / "scripts" / "evidence.py"


def run(*args, env=None):
    return subprocess.run(
        [sys.executable, str(EVIDENCE), *args],
        capture_output=True,
        text=True,
        env={**os.environ, **(env or {})},
    )


def write_facts(tmp_path):
    facts = tmp_path / "facts"
    facts.mkdir()
    host = {"uid": 1000, "gid": 1000, "repo_root": "/repo", "collected_at": "2026-10-12T00:00:00Z",
            "git_commit": "abc123", "git_dirty": False}
    (facts / "host.json").write_text(json.dumps(host), "utf-8")
    (facts / "containers.json").write_text("[]", "utf-8")
    (facts / "processes.jsonl").write_text("", "utf-8")
    (facts / "images.json").write_text("[]", "utf-8")
    return facts


def test_env_check_activates_both_installed_locales():
    result = run("env-check")
    assert result.returncode == 0, result.stdout + result.stderr
    report = json.loads(result.stdout)
    assert report["tz"] == {"TZ": "UTC", "tzname": ["UTC", "UTC"], "utc_offset_seconds": 0}
    by_name = {entry["requested"]: entry for entry in report["locales"]}
    assert by_name["en_US.UTF-8"]["active"] == "en_US.UTF-8"
    assert by_name["tr_TR.UTF-8"]["active"] == "tr_TR.UTF-8"
    # 2026-10-12 is a Monday; the weekday name proves the locale's data was used.
    assert by_name["en_US.UTF-8"]["weekday"] == "Monday"
    assert by_name["tr_TR.UTF-8"]["weekday"] == "Pazartesi"


@pytest.mark.parametrize("locale_name", ["de_DE.UTF-8", "xx_XX.UTF-8"])
def test_env_check_fails_when_lc_all_names_an_uninstalled_locale(locale_name):
    result = run("env-check", env={"LC_ALL": locale_name})
    assert result.returncode == 1
    assert f"cannot activate LC_ALL={locale_name}" in result.stderr


def test_env_check_fails_when_a_requested_locale_is_not_installed():
    result = run("env-check", "--locale", "en_US.UTF-8", "--locale", "de_DE.UTF-8")
    assert result.returncode == 1
    assert "cannot activate LC_ALL=de_DE.UTF-8" in result.stderr


def test_env_check_fails_outside_utc():
    result = run("env-check", env={"TZ": "Europe/Istanbul"})
    assert result.returncode == 1
    assert "time zone is not UTC" in result.stderr


@pytest.mark.parametrize("status", ["passed", "failed", "unavailable", "pending: no cloud account"])
def test_header_accepts_the_four_status_forms(tmp_path, status):
    out = tmp_path / "header.json"
    result = run("header", "--facts", str(write_facts(tmp_path)), "--out", str(out),
                 "--check", f"compose={status}")
    assert result.returncode == 0, result.stdout + result.stderr
    header = json.loads(out.read_text("utf-8"))
    assert header["checks"] == {"compose": status}
    assert header["git"] == {"commit": "abc123", "dirty": False}
    assert header["environment"]["tz"]["TZ"] == "UTC"


@pytest.mark.parametrize("status", ["ok", "PASSED", "passed!", "pending", "pending: ", "pending:x", ""])
def test_header_rejects_any_other_status(tmp_path, status):
    out = tmp_path / "header.json"
    result = run("header", "--facts", str(write_facts(tmp_path)), "--out", str(out),
                 "--check", f"compose={status}")
    assert result.returncode == 2
    assert "status must be passed, failed, unavailable or 'pending: <reason>'" in result.stderr
    assert not out.exists()
