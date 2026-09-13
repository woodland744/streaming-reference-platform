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


def test_env_check_reports_postgres_in_utc():
    result = run("env-check", "--postgres")
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["postgres"]["TimeZone"] == "UTC"


def test_env_check_fails_when_the_postgres_session_is_not_utc():
    # libpq's PGTZ sets the session time zone, so SHOW TimeZone reports it.
    result = run("env-check", "--postgres", env={"PGTZ": "Europe/Istanbul"})
    assert result.returncode == 1
    assert "PostgreSQL TimeZone is Europe/Istanbul, not UTC" in result.stderr


def test_header_reports_each_running_container(tmp_path):
    facts = write_facts(tmp_path)
    containers = [{
        "Id": "c1", "Name": "/dc-streaming-reference-platform-postgres-1", "Image": "sha256:img",
        "Config": {"Image": "postgres:18.6", "User": "postgres",
                   "Labels": {"com.docker.compose.service": "postgres"}},
        "HostConfig": {"NanoCpus": 500000000, "Memory": 384 * 1024**2, "MemorySwap": 384 * 1024**2},
        "State": {"Health": {"Status": "healthy"}},
    }]
    procs = {"service": "postgres", "container_id": "c1", "memory_current": 25 * 1024**2,
             "memory_events": {"max": 0, "oom": 0, "oom_kill": 0},
             "procs": [{"pid": 1, "name": "postgres", "uid": 999, "rss_kb": 2048},
                       {"pid": 2, "name": "postgres", "uid": 999, "rss_kb": 1024}]}
    (facts / "containers.json").write_text(json.dumps(containers), "utf-8")
    (facts / "processes.jsonl").write_text(json.dumps(procs) + "\n", "utf-8")
    (facts / "images.json").write_text(json.dumps([{"Id": "sha256:img", "RepoDigests": ["postgres@sha256:x"]}]), "utf-8")
    out = tmp_path / "header.json"
    result = run("header", "--facts", str(facts), "--out", str(out))
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(out.read_text("utf-8"))["services"]["dc-streaming-reference-platform-postgres-1"] == {
        "service": "postgres", "image": "postgres:18.6", "image_id": "sha256:img",
        "repo_digests": ["postgres@sha256:x"], "user": "postgres", "process_uids": [999],
        "cpus": 0.5, "memory_limit_mib": 384.0, "swap_limit_mib": 384.0,
        "cgroup_memory_current_mib": 25.0, "memory_events": {"max": 0, "oom": 0, "oom_kill": 0},
        "rss_mib": 3.0, "health": "healthy",
    }

