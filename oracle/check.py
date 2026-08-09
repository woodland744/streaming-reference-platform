"""The oracle check (KTD57), run in the `oracle` compose service: python -I /oracle/bin/check.py.

1. Filesystem walk: the container holds no implementation. No directory named producer, loader,
   database, flink, dbt, warehouse-runner or workspace exists anywhere, no third-party package is
   installed (the only *.dist-info allowed is pip's), and /oracle holds only the mounts below.
2. Regeneration: every authoring helper runs (under the audit hook, the second layer) into a
   scratch directory, and the output must equal the committed fixtures byte for byte.
3. Reference replay: oracle/replay.py derives every analytics expectation from the inputs; it
   must agree with the hand-written expectation on every key of every phase.
4. Planted errors: the replay must report exactly the keys of errors planted in copies of the
   expectations, so step 3 can fail.
Prints one JSON report and exits 0 only if every step holds.
"""

import json
import os
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import replay  # noqa: E402

ROOT = "/oracle"
COMMITTED = os.path.join(ROOT, "committed")
AUTHORING = os.path.join(ROOT, "authoring")
AUDIT = os.path.join(ROOT, "audit", "authoring_audit.py")
GENERATED = ("contracts/vectors", "scenarios", "booking-analytics/fixtures")
EXPECTED_MOUNTS = {"bin", "authoring", "audit", "committed"}
FORBIDDEN_DIRS = {"producer", "loader", "database", "flink", "dbt", "warehouse-runner", "workspace",
                  "rfc8785", "jsonschema", "psycopg", "confluent_kafka"}
ALLOWED_DIST_INFO = {"pip"}
SKIP = ("/proc", "/sys", "/dev")


def walk():
    found, dist_info, entries = [], [], 0
    for top, dirs, files in os.walk("/", followlinks=False):
        if top.startswith(SKIP):
            dirs[:] = []
            continue
        entries += len(dirs) + len(files)
        for d in dirs:
            if d in FORBIDDEN_DIRS:
                found.append(os.path.join(top, d))
            if d.endswith(".dist-info"):
                dist_info.append(d)
    packages = sorted({d.split("-")[0].lower() for d in dist_info})
    mounts = sorted(os.listdir(ROOT))
    problems = [f"forbidden directory {p}" for p in found]
    problems += [f"third-party package {p}" for p in packages if p not in ALLOWED_DIST_INFO]
    if set(mounts) != EXPECTED_MOUNTS:
        problems.append(f"/oracle holds {mounts}")
    return {"entries_walked": entries, "skipped": list(SKIP), "dist_info": sorted(dist_info),
            "oracle_mounts": mounts, "committed": sorted(os.listdir(COMMITTED)), "problems": problems}


def files_under(root):
    out = {}
    for top in GENERATED:
        for base, _, files in os.walk(os.path.join(root, top)):
            for name in files:
                path = os.path.join(base, name)
                with open(path, "rb") as f:
                    out[os.path.relpath(path, root)] = f.read()
    return out


def regenerate():
    with tempfile.TemporaryDirectory() as out:
        os.makedirs(os.path.join(out, "contracts", "vectors"))
        helpers = sorted(f for f in os.listdir(AUTHORING) if f.endswith(".py"))
        problems = []
        for helper in helpers:
            result = subprocess.run([sys.executable, "-I", AUDIT, os.path.join(AUTHORING, helper), out],
                                    capture_output=True, text=True)
            if result.returncode != 0:
                problems.append(f"{helper} exited {result.returncode}")
        produced, committed = files_under(out), files_under(COMMITTED)
        problems += [f"only generated: {p}" for p in sorted(set(produced) - set(committed))]
        problems += [f"only committed: {p}" for p in sorted(set(committed) - set(produced))]
        problems += [f"differs: {p}" for p in sorted(set(produced) & set(committed)) if produced[p] != committed[p]]
        return {"helpers": helpers, "files_compared": len(committed), "problems": problems}


def scenario_inputs(name):
    load = lambda *p: replay.read(os.path.join(COMMITTED, *p))  # noqa: E731
    return (load("scenarios", f"{name}.json"),
            load("booking-analytics", "fixtures", "dimensions", f"{name}.json"),
            load("booking-analytics", "fixtures", "fees", f"{name}.json"),
            load("booking-analytics", "fixtures", "expected", f"{name}.json"))


def analytics_names():
    names = sorted(f[:-5] for f in os.listdir(os.path.join(COMMITTED, "scenarios")) if f.endswith(".json"))
    return [n for n in names if replay.read(os.path.join(COMMITTED, "scenarios", f"{n}.json"))["analytics"]]


def replay_all(exponents):
    report, problems = {}, []
    for name in analytics_names():
        scenario, dims, fees, expected = scenario_inputs(name)
        found = replay.differences(expected, replay.replay(scenario, dims, fees, expected, exponents))
        report[name] = {"phases": len(expected["phases"]), "keys_per_phase": len(expected["phases"][0]) - 1,
                        "differences": found}
        problems += [f"{name} phase {p}: {k}" for p, k in found]
    return {"scenarios": report, "problems": problems}


# (scenario, phase index, key, how the copy is changed)
PLANTED = [
    ("fee-reversal", 0, "mart_fee_daily", lambda rows: rows[0].update(net_fee_minor=rows[0]["net_fee_minor"] + 1)),
    ("dimension-conflict", 0, "dimension_conflicts", lambda rows: rows[0].update(entry_index=4)),
    ("reversal-attribution", 0, "fee_rejections", lambda rows: rows[1].update(reason="over_reversal")),
    ("scd-boundary", 0, "fct_booking", lambda rows: rows[0].update(property_region="east")),
    ("retro-correction", 1, "dim_property_history", lambda rows: rows[0].update(valid_to="2026-01-02T00:00:00.000000Z")),
    ("missing-parent", 1, "unresolved", lambda rows: rows.pop()),
]


def planted(exponents):
    results, problems = [], []
    for name, index, key, change in PLANTED:
        scenario, dims, fees, expected = scenario_inputs(name)
        copy = json.loads(json.dumps(expected))
        change(copy["phases"][index][key])
        found = replay.differences(copy, replay.replay(scenario, dims, fees, copy, exponents))
        want = [(copy["phases"][index]["phase"], key)]
        results.append({"scenario": name, "planted_in": key, "reported": found})
        if found != want:
            problems.append(f"planted error in {name} {key} reported as {found}")
    return {"controls": results, "problems": problems}


def main():
    currencies = replay.read(os.path.join(COMMITTED, "contracts", "currencies.json"))["currencies"]
    exponents = {code: c["exponent"] for code, c in currencies.items()}
    report = {"walk": walk(), "regeneration": regenerate(), "replay": replay_all(exponents),
              "planted_errors": planted(exponents)}
    report["status"] = "passed" if not any(part["problems"] for part in report.values()) else "failed"
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
