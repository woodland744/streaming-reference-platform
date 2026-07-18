"""Evidence helpers that run inside dev (KTD14).

  env-check   assert, inside this run, that the process is in UTC and that each requested
              locale really activates; print what the runtime reports as JSON
  header      combine host-collected Docker facts (scripts/docker_facts.sh) with git state,
              fixture hashes, in-run environment checks and check statuses into one JSON
              header that evidence markdown embeds

A check status is exactly `passed`, `failed`, `unavailable` or `pending: <reason>`.
"""

import argparse
import hashlib
import json
import locale
import os
import re
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
LOCALES = ["en_US.UTF-8", "tr_TR.UTF-8"]
STATUS = re.compile(r"(passed|failed|unavailable|pending: \S.*)\Z")
FIXTURE_DIRS = ["contracts", "scenarios", "booking-analytics/fixtures"]

# Run in a child per locale: setlocale(LC_ALL, "") raises when the locale is not installed,
# and the weekday name shows the locale's data is in use (2026-10-12 is a Monday).
LOCALE_CHILD = """
import json, locale, time
active = locale.setlocale(locale.LC_ALL, "")
weekday = time.strftime("%A", time.struct_time((2026, 10, 12, 0, 0, 0, 0, 285, 0)))
print(json.dumps({"active": active, "collate": locale.setlocale(locale.LC_COLLATE), "weekday": weekday}))
"""


class CheckFailed(Exception):
    pass


def check_tz():
    tz = {"TZ": os.environ.get("TZ"), "tzname": list(time.tzname),
          "utc_offset_seconds": -time.timezone}
    if tz["TZ"] != "UTC" or time.tzname != ("UTC", "UTC") or time.timezone != 0:
        raise CheckFailed(f"time zone is not UTC: {tz}")
    return tz


def check_locale(name):
    env = {**os.environ, "LC_ALL": name, "LANG": name}
    child = subprocess.run([sys.executable, "-c", LOCALE_CHILD], capture_output=True, text=True, env=env)
    if child.returncode != 0:
        raise CheckFailed(f"cannot activate LC_ALL={name}: {child.stderr.strip().splitlines()[-1:]}")
    report = json.loads(child.stdout)
    if report["active"] != name:
        raise CheckFailed(f"cannot activate LC_ALL={name}: the C library reports {report['active']}")
    return {"requested": name, **report}


def check_own_locale():
    """This process's own LC_ALL must activate too, or every later check runs under C."""
    wanted = os.environ.get("LC_ALL")
    try:
        active = locale.setlocale(locale.LC_ALL, "")
    except locale.Error as exc:
        raise CheckFailed(f"cannot activate LC_ALL={wanted}: {exc}") from None
    if wanted and active != wanted:
        raise CheckFailed(f"cannot activate LC_ALL={wanted}: the C library reports {active}")
    return active


def check_postgres():
    import psycopg  # only dev talks to PostgreSQL

    with psycopg.connect(connect_timeout=10) as conn:
        zone = conn.execute("SHOW TimeZone").fetchone()[0]
        version = conn.execute("SHOW server_version").fetchone()[0]
    if zone != "UTC":
        raise CheckFailed(f"PostgreSQL TimeZone is {zone}, not UTC")
    return {"TimeZone": zone, "server_version": version}


def environment(locales, postgres):
    env = {"tz": check_tz(), "process_locale": check_own_locale(),
           "locales": [check_locale(name) for name in locales],
           "python": sys.version.split()[0]}
    if postgres:
        env["postgres"] = check_postgres()
    return env


def fixture_hashes():
    hashes = {}
    for top in FIXTURE_DIRS:
        for path in sorted((REPO / top).rglob("*")) if (REPO / top).is_dir() else []:
            if path.is_file():
                hashes[path.relative_to(REPO).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return hashes


def read_json(path):
    return json.loads(path.read_bytes())


def services(facts):
    """Per running service: limits, configured user, process uids, RSS and image digest."""
    images = {img["Id"]: img for img in read_json(facts / "images.json")}
    procs = {}
    for line in (facts / "processes.jsonl").read_bytes().split(b"\n"):
        if line.strip():
            entry = json.loads(line)
            procs[entry["service"]] = entry
    result = {}
    for c in read_json(facts / "containers.json"):
        name = c["Config"]["Labels"].get("com.docker.compose.service", c["Name"])
        image = images.get(c["Image"], {})
        proc = procs.get(name, {})
        result[name] = {
            "image": c["Config"]["Image"],
            "image_id": c["Image"],
            "repo_digests": image.get("RepoDigests", []),
            "user": c["Config"]["User"],
            "process_uids": sorted({p["uid"] for p in proc.get("procs", [])}),
            "cpus": c["HostConfig"]["NanoCpus"] / 1e9,
            "memory_limit_mib": c["HostConfig"]["Memory"] / 1024**2,
            "swap_limit_mib": c["HostConfig"]["MemorySwap"] / 1024**2,
            "cgroup_memory_current_mib": round(int(proc.get("memory_current", 0)) / 1024**2, 1),
            "rss_mib": round(sum(p["rss_kb"] for p in proc.get("procs", [])) / 1024, 1),
            "health": (c["State"].get("Health") or {}).get("Status"),
        }
    return result


def parse_check(text):
    name, sep, status = text.partition("=")
    if not sep or not name or not STATUS.match(status):
        raise argparse.ArgumentTypeError(
            f"{text!r}: status must be passed, failed, unavailable or 'pending: <reason>'")
    return name, status


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    env_p = sub.add_parser("env-check")
    header_p = sub.add_parser("header")
    for p in (env_p, header_p):
        p.add_argument("--locale", action="append", dest="locales", help="default: en_US.UTF-8, tr_TR.UTF-8")
        p.add_argument("--postgres", action="store_true", help="also check PostgreSQL's TimeZone")
    header_p.add_argument("--facts", type=Path, required=True)
    header_p.add_argument("--out", type=Path, required=True)
    header_p.add_argument("--check", action="append", type=parse_check, default=[], metavar="NAME=STATUS")
    args = parser.parse_args(argv)

    try:
        env = environment(args.locales or LOCALES, args.postgres)
    except CheckFailed as exc:
        print(f"env-check failed: {exc}", file=sys.stderr)
        return 1
    if args.command == "env-check":
        print(json.dumps(env, indent=2, ensure_ascii=False))
        return 0

    host = read_json(args.facts / "host.json")
    header = {
        "collected_at": host["collected_at"],
        "git": {"commit": host["git_commit"], "dirty": host["git_dirty"]},
        "host": {k: host.get(k) for k in ("uid", "gid", "docker_version", "compose_version")},
        "environment": env,
        "services": services(args.facts),
        "fixture_hashes": fixture_hashes(),
        "checks": dict(args.check),
    }
    args.out.write_text(json.dumps(header, indent=2, ensure_ascii=False) + "\n", "utf-8")
    print(f"evidence header: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
