"""The oracle check (KTD57), run in the `oracle` compose service: python -I /oracle/bin/check.py.

1. Filesystem walk, by content: every file outside /oracle must be one of the image's own (its
   path and SHA-256 in the manifest the image build wrote), except the few files Docker itself
   puts into every container. Under /oracle, every file must be a Python file importing only the
   standard library, a JSON file, or the helpers' README; committed files must also lie in the
   regenerated directories (checked byte for byte in step 2) or be currencies.json. A mount
   cannot pass by being renamed. As a second layer, no directory named producer, loader,
   database, flink, dbt, warehouse-runner or workspace may exist, no third-party package may be
   installed (only pip's *.dist-info), and /oracle must hold exactly its four mounts.
2. Regeneration: every authoring helper runs (under the audit hook, the second layer) into a
   scratch directory, and the output must equal the committed fixtures byte for byte.
3. Reference replay: oracle/replay.py derives every analytics expectation from the inputs (every
   key of every phase), and every scenario's ingestion expectation (accepted, rejected with
   reason and collision, retries, final bookings); both must agree with the hand-written ones.
   For each analytics scenario it also asserts the analytics replay's assumption: nothing is
   rejected and nothing is retried.
4. Planted errors: the replay must report exactly the key of each error planted in a copy of an
   expectation, analytics and ingestion alike, so step 3 can fail.
Prints one JSON report and exits 0 only if every step holds.
"""

import ast
import hashlib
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
MANIFEST = "/opt/oracle-image.sha256"
# Files Docker writes into every container at run time (and docker-init, for init: true).
DOCKER_MANAGED = {"/etc/hosts", "/etc/hostname", "/etc/resolv.conf", "/sbin/docker-init", "/usr/sbin/docker-init",
                  "/.dockerenv"}
STDLIB = set(sys.stdlib_module_names) | {"replay"}


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def image_manifest():
    with open(MANIFEST, "rb") as f:
        rows = [line.split(b"  ", 1) for line in f.read().split(b"\n") if line]
    return {os.fsdecode(path): digest.decode() for digest, path in rows}


# Every file /oracle may hold, by place and kind: the two oracle scripts, the authoring helpers
# and their README, the audit hook, and JSON in the committed generated trees plus currencies.json.
ORACLE_SCRIPTS = {"bin/check.py", "bin/replay.py", "audit/authoring_audit.py"}


def stdlib_only(data, path):
    try:
        tree = ast.parse(data, filename=path)
    except SyntaxError:
        return "unparsable Python"
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".")[0])
    return f"imports {sorted(imported - STDLIB)}" if imported - STDLIB else None


def oracle_file_problem(path):
    """None if a file under /oracle is one of the expected files by place and content, else why not."""
    rel = os.path.relpath(path, ROOT)
    with open(path, "rb") as f:
        data = f.read()
    helper = rel.startswith("authoring/author_") and rel.endswith(".py") and rel.count("/") == 1
    if rel in ORACLE_SCRIPTS or helper:
        return stdlib_only(data, path)
    if rel == "authoring/README.md":
        return None if data.isascii() and b"\0" not in data and len(data) < 65536 else "not the helpers' README"
    if rel.startswith("committed/"):
        inner = rel[len("committed/"):]
        if not (inner == "contracts/currencies.json" or inner.startswith(tuple(g + "/" for g in GENERATED))):
            return "committed file outside the regenerated directories"
        if not inner.endswith(".json"):
            return "committed file that is not JSON"
        try:
            json.loads(data.decode("utf-8"))
        except ValueError:
            return "committed file that is not JSON"
        return None
    return "not an expected oracle file"


def walk():
    manifest = image_manifest()
    found, dist_info, entries, files_checked, unreadable = [], [], 0, 0, 0
    problems = []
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
        for name in files:
            path = os.path.join(top, name)
            if os.path.islink(path) or not os.path.isfile(path) or path == MANIFEST or path in DOCKER_MANAGED:
                continue
            files_checked += 1
            if path.startswith(ROOT + os.sep):
                why = oracle_file_problem(path)
                if why:
                    problems.append(f"{path}: {why}")
            elif not os.access(path, os.R_OK):
                # Root-only image files (apt locks, shadow) cannot be hashed, and are as unreadable
                # to the helpers as to this check; they must still be image paths.
                unreadable += 1
                if path not in manifest:
                    problems.append(f"{path}: not one of the image's files (unreadable)")
            elif manifest.get(path) != sha256(path):
                problems.append(f"{path}: not one of the image's files")
    packages = sorted({d.split("-")[0].lower() for d in dist_info})
    mounts = sorted(os.listdir(ROOT))
    problems += [f"forbidden directory {p}" for p in found]
    problems += [f"third-party package {p}" for p in packages if p not in ALLOWED_DIST_INFO]
    if set(mounts) != EXPECTED_MOUNTS:
        problems.append(f"/oracle holds {mounts}")
    return {"entries_walked": entries, "files_checked_by_content": files_checked - unreadable,
            "unreadable_image_paths": unreadable, "image_manifest_files": len(manifest),
            "skipped": list(SKIP), "dist_info": sorted(dist_info), "oracle_mounts": mounts,
            "committed": sorted(os.listdir(COMMITTED)), "problems": problems}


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


def scenario_names():
    return sorted(f[:-5] for f in os.listdir(os.path.join(COMMITTED, "scenarios")) if f.endswith(".json"))


def replay_ingestion():
    report, problems = {}, []
    for name in scenario_names():
        scenario = replay.read(os.path.join(COMMITTED, "scenarios", f"{name}.json"))
        found = replay.ingestion_differences(scenario)
        report[name] = {"emissions": len(scenario["emissions"]), "differences": found}
        problems += [f"{name} ingestion: {k}" for k in found]
        if scenario["analytics"]:
            # the analytics replay takes every emission as accepted, once
            expected = scenario["expected"]
            report[name]["analytics_assumption"] = {"rejected": len(expected["rejected"]),
                                                    "retries": len(expected["retries"])}
            if expected["rejected"] or expected["retries"] \
                    or len(expected["accepted"]) != len(scenario["emissions"]):
                problems.append(f"{name}: an analytics scenario must accept every emission once")
    return {"scenarios": report, "problems": problems}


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


# (scenario, ingestion key, how the copy is changed)
PLANTED_INGESTION = [
    ("conflict", "rejected", lambda rows: rows[1].update(reason="revision_duplicate")),
    ("tombstone", "bookings", lambda rows: rows[0].update(status="confirmed")),
    ("contract-rejections", "retries", lambda rows: rows[0].update(of="ok")),
    ("uncancel", "accepted", lambda rows: rows.pop()),
    ("late", "rejected", lambda rows: rows[0].update(collides_with="e4")),
]


def planted(exponents):
    results, problems = [], []
    for name, key, change in PLANTED_INGESTION:
        scenario = replay.read(os.path.join(COMMITTED, "scenarios", f"{name}.json"))
        copy = json.loads(json.dumps(scenario))
        change(copy["expected"][key])
        found = replay.ingestion_differences(copy)
        results.append({"scenario": name, "planted_in": f"ingestion {key}", "reported": found})
        if found != [key]:
            problems.append(f"planted ingestion error in {name} {key} reported as {found}")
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
              "ingestion_replay": replay_ingestion(), "planted_errors": planted(exponents)}
    report["status"] = "passed" if not any(part["problems"] for part in report.values()) else "failed"
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    sys.exit(main())
