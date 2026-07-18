"""Check the compose stack against the workspace rules and the KTD2 budget.

Reads a facts directory written on the host by scripts/docker_facts.sh:
  compose.json      `docker compose --profile '*' config --format json`
  host.json         host uid, gid and repo path
  containers.json   `docker inspect` of this repo's running containers ([] when none)
  processes.jsonl   per container: uid and RSS of every process in its cgroup
  negative/*.json   rendered negative controls, each named after the reason it must fail with

Prints one `FAIL <reason>: <detail>` line per violation and exits 1 if any rule fails or
any negative control is not rejected for its reason.
"""

import argparse
import json
import re
import sys
from pathlib import Path

PROJECT = "dc-streaming-reference-platform"
LABELS = {"jobs.team": "dc", "jobs.repo": "streaming-reference-platform"}

# KTD2: service -> (profile, user). "host" is the host uid:gid.
POLICY = {
    "kafka": ("core", "host"),
    "flink-jobmanager": ("core", "flink"),
    "flink-taskmanager": ("core", "flink"),
    "postgres": ("core", "postgres"),
    "warehouse-runner": ("analytics", "host"),
    "dashboard": ("analytics", "host"),
    "prometheus": ("ops", "nobody"),
    "grafana": ("ops", "host"),
    "producer": ("tools", "host"),
    "probe": ("tools", "host"),
    "dev": ("tools", "host"),
}
# Process uids of the image users, as the official images define them.
IMAGE_UIDS = {"flink": 9999, "postgres": 999, "nobody": 65534}

CORE = ["kafka", "flink-jobmanager", "flink-taskmanager", "postgres"]
COMBINATIONS = {
    "demo": CORE + ["warehouse-runner", "dashboard", "prometheus", "grafana", "producer"],
    "test": CORE + ["producer", "dev"],
    "m7": CORE + ["warehouse-runner", "prometheus", "grafana", "producer", "probe"],
}
BUDGET_CPUS = 3.0
BUDGET_MIB = 5 * 1024

FROM_LINE = re.compile(r"^FROM\s+(?:--\S+\s+)*(\S+)(?:\s+AS\s+(\S+))?", re.IGNORECASE | re.MULTILINE)


def is_socket(path):
    return "docker.sock" in (path or "")


def inside(path, root):
    return path == root or path.startswith(root.rstrip("/") + "/")


def check_mount(fail, where, kind, source, target, repo_root):
    if is_socket(source) or is_socket(target):
        fail("docker_socket", f"{where} mounts {source}")
    elif kind == "bind" and not inside(source, repo_root):
        fail("bind_outside_repo", f"{where} binds {source}")


def dockerfile_unpinned(repo, dockerfile):
    stages, unpinned = set(), []
    for image, alias in FROM_LINE.findall((repo / dockerfile).read_text("utf-8")):
        if image not in stages and "@sha256:" not in image:
            unpinned.append(image)
        if alias:
            stages.add(alias)
    return unpinned


def check_config(config, host, repo):
    violations = []

    def fail(reason, detail):
        violations.append((reason, detail))

    if config.get("name") != PROJECT:
        fail("project_name", f"project is {config.get('name')!r}")

    services = config.get("services", {})
    for name in sorted(set(POLICY) - set(services)):
        fail("missing_service", name)

    for kind in ("volumes", "networks"):
        for name, spec in (config.get(kind) or {}).items():
            if not LABELS.items() <= (spec.get("labels") or {}).items():
                fail("unlabelled", f"{kind[:-1]} {name}")

    expected_users = {"host": f"{host['uid']}:{host['gid']}", **{u: u for u in IMAGE_UIDS}}
    for name, svc in sorted(services.items()):
        if name not in POLICY:
            fail("unknown_service", name)
            continue
        profile, user = POLICY[name]
        if not LABELS.items() <= (svc.get("labels") or {}).items():
            fail("unlabelled", f"service {name}")
        if svc.get("profiles") != [profile]:
            fail("profile_mismatch", f"{name} profiles {svc.get('profiles')}, expected [{profile!r}]")
        if not svc.get("cpus") or not svc.get("mem_limit"):
            fail("missing_limit", f"{name} needs cpus and mem_limit")
        elif svc.get("memswap_limit") != svc["mem_limit"]:
            fail("swap_not_capped", f"{name} memswap_limit {svc.get('memswap_limit')} != mem_limit {svc['mem_limit']}")
        if svc.get("user") != expected_users[user]:
            fail("user_mismatch", f"{name} runs as {svc.get('user')!r}, expected {expected_users[user]!r}")
        if svc.get("privileged"):
            fail("privileged", name)
        if svc.get("network_mode") == "host":
            fail("host_network", name)
        for ns in ("pid", "ipc"):
            if svc.get(ns) == "host":
                fail("host_namespace", f"{name} {ns}: host")
        if svc.get("cap_add"):
            fail("cap_add", f"{name} adds {svc['cap_add']}")
        for mount in svc.get("volumes") or []:
            check_mount(fail, name, mount.get("type"), mount.get("source"), mount.get("target"),
                        host["repo_root"])
        if "build" in svc:
            for image in dockerfile_unpinned(repo, svc["build"].get("dockerfile", "Dockerfile")):
                fail("unpinned_image", f"{name} builds FROM {image}")
        elif "@sha256:" not in svc.get("image", ""):
            fail("unpinned_image", f"{name} uses {svc.get('image')}")

    totals = {}
    for combo, members in COMBINATIONS.items():
        present = [services[m] for m in members if m in services]
        cpus = sum(float(s.get("cpus") or 0) for s in present)
        mib = sum(int(s.get("mem_limit") or 0) for s in present) / 1024**2
        totals[combo] = (cpus, mib)
        if cpus > BUDGET_CPUS + 1e-9 or mib > BUDGET_MIB:
            fail("over_budget", f"{combo} needs {cpus:.2f} CPUs and {mib:.0f} MiB "
                                f"(budget {BUDGET_CPUS:.2f} CPUs, {BUDGET_MIB} MiB)")
    return violations, totals


def check_containers(config, host, containers, processes):
    violations = []

    def fail(reason, detail):
        violations.append((reason, detail))

    services = config.get("services", {})
    for c in containers:
        labels = c["Config"].get("Labels") or {}
        name = c["Name"].lstrip("/")
        service = labels.get("com.docker.compose.service")
        if not LABELS.items() <= labels.items():
            fail("unlabelled", f"container {name}")
        if labels.get("com.docker.compose.project") != PROJECT or service not in POLICY:
            fail("unknown_container", name)
            continue
        hc = c["HostConfig"]
        svc = services.get(service, {})
        cpus, mem = hc.get("NanoCpus") / 1e9, hc.get("Memory")
        if abs(cpus - float(svc.get("cpus") or 0)) > 1e-9 or mem != int(svc.get("mem_limit") or 0):
            fail("container_limit_mismatch",
                 f"{name} runs with {cpus} CPUs / {mem} bytes, compose says "
                 f"{svc.get('cpus')} / {svc.get('mem_limit')}")
        if hc.get("MemorySwap") != mem:
            fail("swap_not_capped", f"{name} swap limit {hc.get('MemorySwap')} != memory limit {mem}")
        if hc.get("Privileged"):
            fail("privileged", f"container {name}")
        if hc.get("NetworkMode") == "host":
            fail("host_network", f"container {name}")
        if hc.get("CapAdd"):
            fail("cap_add", f"container {name} adds {hc['CapAdd']}")
        for mount in c.get("Mounts") or []:
            check_mount(fail, f"container {name}", mount.get("Type"), mount.get("Source"),
                        mount.get("Destination"), host["repo_root"])
        user = POLICY[service][1]
        want_uid = host["uid"] if user == "host" else IMAGE_UIDS[user]
        procs = processes.get(service)
        if not procs:
            fail("container_user_mismatch", f"{name} has no process facts")
        for proc in procs or []:
            if proc["uid"] != want_uid:
                fail("container_user_mismatch",
                     f"{name} pid {proc['pid']} ({proc['name']}) runs as uid {proc['uid']}, "
                     f"expected {want_uid}")
    return violations


def read_json(path):
    return json.loads(path.read_bytes())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--facts", type=Path, required=True)
    parser.add_argument("--repo", type=Path, default=Path("."), help="repo checkout to read Dockerfiles from")
    args = parser.parse_args(argv)

    try:
        host = read_json(args.facts / "host.json")
        config = read_json(args.facts / "compose.json")
        containers = read_json(args.facts / "containers.json")
        processes = {}
        for line in (args.facts / "processes.jsonl").read_bytes().split(b"\n"):
            if line.strip():
                entry = json.loads(line)
                processes[entry["service"]] = entry["procs"]
    except (OSError, ValueError, KeyError) as exc:
        print(f"ERROR reading facts: {exc}", file=sys.stderr)
        return 2

    violations, totals = check_config(config, host, args.repo)
    violations += check_containers(config, host, containers, processes)
    for combo, (cpus, mib) in totals.items():
        print(f"{combo}: {cpus:.2f} CPUs, {mib:.0f} MiB")
    print(f"containers: {len(containers)} checked")
    for reason, detail in violations:
        print(f"FAIL {reason}: {detail}")
    ok = not violations

    negative_dir = args.facts / "negative"
    for path in sorted(negative_dir.glob("*.json")) if negative_dir.is_dir() else []:
        reason = path.stem
        found = check_config(read_json(path), host, args.repo)[0]
        details = [d for r, d in found if r == reason]
        if details:
            print(f"negative {reason}: failed as expected ({details[0]})")
        else:
            got = sorted({r for r, _ in found}) or ["nothing"]
            print(f"negative {reason}: NOT rejected for {reason} (got {', '.join(got)})")
            ok = False

    print("check_compose: " + ("passed" if ok else "failed"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
