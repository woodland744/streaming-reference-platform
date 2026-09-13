"""Check the compose stack against the workspace rules and the KTD2 budget.

Reads a facts directory written on the host by scripts/docker_facts.sh:
  compose.json      `docker compose --profile '*' config --format json`
  host.json         host uid, gid and repo path
  containers.json   `docker inspect` of every running jobs.team=dc container ([] when none)
  processes.jsonl   per container: memory.events and the uid and RSS of every process
  negative/*.json   rendered negative controls, each named after the reason it must fail with
  baseline.txt      container identities recorded by make up (optional; KTD45)

Prints one `FAIL <reason>: <detail>` line per violation and exits 1 if any rule fails or
any required negative control is missing or not rejected for its reason.
"""

import argparse
import re
import sys
from pathlib import Path

from facts import read_json, read_processes

PROJECT = "dc-streaming-reference-platform"
# The interactive project, or a run project from scripts/run_project.sh (KTD56).
PROJECT_NAME = re.compile(r"dc-streaming-reference-platform(-run-[a-z0-9]+-[0-9]{8}t[0-9]{6}z-[0-9a-f]{6})?(?![\s\S])")
# The one external volume: the Maven cache every project shares and no teardown removes (KTD56).
EXTERNAL_VOLUMES = {"m2-cache": "dc-streaming-reference-platform_m2-cache"}
LABELS = {"jobs.team": "dc", "jobs.repo": "streaming-reference-platform"}

# KTD2: service -> (profile, user). "host" is the host uid:gid; other users are the image's own.
POLICY = {
    "kafka": ("core", "appuser"),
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
    "flink-client": ("tools", "flink"),
    "oracle": ("tools", "host"),
}
# Process uids of the image users, as the official images define them.
IMAGE_UIDS = {"appuser": 1000, "flink": 9999, "postgres": 999, "nobody": 65534}

CORE = ["kafka", "flink-jobmanager", "flink-taskmanager", "postgres"]
COMBINATIONS = {
    "demo": CORE + ["warehouse-runner", "dashboard", "prometheus", "grafana", "producer"],
    "test": CORE + ["producer", "dev"],
    "m7": CORE + ["warehouse-runner", "prometheus", "grafana", "producer", "probe"],
    "submit": CORE + ["flink-client"],
    "oracle": CORE + ["oracle"],
}
BUDGET_CPUS = 3.0
BUDGET_MIB = 5 * 1024

# KTD58: only dev mounts the repo. A runtime service holds at most its own role's password, and
# the superuser password only reaches postgres (POSTGRES_PASSWORD) and dev (PGPASSWORD).
REPO_MOUNT_SERVICES = {"dev"}
OWN_ROLE = {"producer": "observer", "warehouse-runner": "warehouse_runner", "dashboard": "dashboard_reader"}
SUPERUSER_SECRETS = {"POSTGRES_PASSWORD": {"postgres"}, "PGPASSWORD": {"dev"}}
SECRET_FILES = ("compose.yaml", "Makefile", ".env", "database")
# KTD57: the oracle's mounts, exactly (repo-relative source, target), all read-only.
ORACLE_MOUNTS = {("oracle", "/oracle/bin"),
                 *{(f"scripts/authoring/{h}", f"/oracle/authoring/{h}")
                   for h in ("author_cases.py", "author_fixtures.py", "author_vectors.py")},
                 ("tests/python/authoring_audit.py", "/oracle/audit/authoring_audit.py"),
                 ("scenarios", "/oracle/committed/scenarios"),
                 ("booking-analytics/fixtures", "/oracle/committed/booking-analytics/fixtures"),
                 ("contracts/vectors", "/oracle/committed/contracts/vectors"),
                 ("contracts/currencies.json", "/oracle/committed/contracts/currencies.json")}

# Every negative control a passing run must have rejected (tests/infra/negative/<reason>.yaml).
REQUIRED_NEGATIVES = {"bind_outside_repo", "cap_add", "docker_socket", "foreign_secret", "host_network",
                      "oracle_mounts", "over_budget", "privileged", "repo_mount", "swap_not_capped", "unlabelled",
                      "user_mismatch"}

# Service keys this stack uses. Anything else is rejected, so a new isolation-relevant key
# cannot pass unnoticed; the keys below it get their own named reasons.
ALLOWED_KEYS = {"build", "command", "cpus", "depends_on", "entrypoint", "environment", "healthcheck",
                "image", "init", "labels", "mem_limit", "memswap_limit", "networks", "ports", "profiles",
                "restart", "user", "volumes", "working_dir"}
NAMESPACE_KEYS = ("network_mode", "pid", "ipc", "uts", "userns_mode", "cgroup")
NAMED_KEYS = {"privileged": "privileged", "cap_add": "cap_add", "security_opt": "security_opt",
              "devices": "devices", "device_cgroup_rules": "devices", "sysctls": "sysctls",
              "cgroup_parent": "cgroup_parent"}
# Running-container equivalents in `docker inspect` HostConfig.
NAMESPACE_MODES = ("NetworkMode", "PidMode", "IpcMode", "UTSMode", "UsernsMode", "CgroupnsMode")
PRIVATE_MODES = {"", "private", "shareable", "default", "bridge"}
NAMED_HOST_CONFIG = {"CapAdd": "cap_add", "SecurityOpt": "security_opt", "Devices": "devices",
                     "DeviceCgroupRules": "devices", "Sysctls": "sysctls", "CgroupParent": "cgroup_parent"}
MEMORY_EVENTS = ("max", "oom", "oom_kill")
# Build keys this stack uses; build.privileged and build.network get named reasons.
ALLOWED_BUILD_KEYS = {"context", "dockerfile", "target", "args", "labels"}
LOCALHOST = "127.0.0.1"  # every published port binds here (KTD22)

FROM_LINE = re.compile(r"^FROM\s+(?:--\S+\s+)*(\S+)(?:\s+AS\s+(\S+))?", re.IGNORECASE | re.MULTILINE)


def labelled(labels):
    return LABELS.items() <= (labels or {}).items()


def is_socket(path):
    return "docker.sock" in (path or "")


def inside(path, root):
    return path == root or path.startswith(root.rstrip("/") + "/")


def check_host_path(fail, where, source, target, repo_root):
    """A mount of a host path: only the repo, never the Docker socket."""
    if is_socket(source) or is_socket(target):
        fail("docker_socket", f"{where} mounts {source}")
    elif not inside(source or "", repo_root):
        fail("bind_outside_repo", f"{where} binds {source}")


def namespace_reason(value):
    """None for a private namespace, else the reason a shared one fails with."""
    if value == "host":
        return "host_namespace"
    if value.startswith(("container:", "service:")):
        return "shared_namespace"
    return None


def dockerfile_unpinned(repo, dockerfile):
    stages, unpinned = set(), []
    for image, alias in FROM_LINE.findall((repo / dockerfile).read_text("utf-8")):
        if image not in stages and "@sha256:" not in image:
            unpinned.append(image)
        if alias:
            stages.add(alias)
    return unpinned


def check_top_level(fail, config, repo_root):
    for kind in ("volumes", "networks"):
        for name, spec in (config.get(kind) or {}).items():
            if spec.get("external"):
                if kind != "volumes" or EXTERNAL_VOLUMES.get(name) != spec.get("name"):
                    fail("external_resource", f"{kind[:-1]} {name} is external")
            elif not labelled(spec.get("labels")):
                fail("unlabelled", f"{kind[:-1]} {name}")
    # A local volume with a device option, or o=bind, mounts that host path.
    for name, spec in (config.get("volumes") or {}).items():
        opts = spec.get("driver_opts") or {}
        if "device" in opts or "bind" in str(opts.get("o", "")).split(","):
            check_host_path(fail, f"volume {name}", opts.get("device"), None, repo_root)
    for kind in ("secrets", "configs"):
        for name, spec in (config.get(kind) or {}).items():
            if "file" in spec:
                check_host_path(fail, f"{kind[:-1]} {name}", spec["file"], None, repo_root)


def check_service_isolation(fail, name, svc, repo_root):
    for key in sorted(set(svc) - ALLOWED_KEYS):
        value = svc[key]
        if key in NAMESPACE_KEYS:
            reason = "host_network" if key == "network_mode" and value == "host" else namespace_reason(value)
            fail(reason or "disallowed_key", f"{name} {key}: {value}")
        elif key in NAMED_KEYS:
            if value:
                fail(NAMED_KEYS[key], f"{name} {key}: {value}")
        else:
            fail("disallowed_key", f"{name} sets {key}")
    for mount in svc.get("volumes") or []:
        if mount.get("type") == "bind" or is_socket(mount.get("source")):
            check_host_path(fail, name, mount.get("source"), mount.get("target"), repo_root)
    for key, value in sorted((svc.get("build") or {}).items()):
        if key == "privileged":
            if value:
                fail("privileged", f"{name} build.privileged")
        elif key == "network":
            fail("host_network" if value == "host" else "disallowed_key", f"{name} build.network: {value}")
        elif key not in ALLOWED_BUILD_KEYS:
            fail("disallowed_key", f"{name} sets build.{key}")
    for port in svc.get("ports") or []:
        if port.get("host_ip") != LOCALHOST:
            fail("port_not_localhost", f"{name} publishes {port.get('published')} on {port.get('host_ip') or 'all interfaces'}")


def check_secrets(fail, name, svc, repo_root):
    """KTD58: no repo mount and no mount of a credential-bearing file outside dev; no password in
    a service's environment but its own role's (and the superuser's only where it belongs)."""
    for mount in svc.get("volumes") or []:
        if mount.get("type") != "bind" or name in REPO_MOUNT_SERVICES:
            continue
        source = (mount.get("source") or "").rstrip("/")
        if source == repo_root.rstrip("/") or inside(repo_root, source):
            fail("repo_mount", f"{name} mounts the repo root")
        elif inside(source, repo_root):
            rel = source[len(repo_root.rstrip("/")) + 1:]
            if rel in SECRET_FILES or any(rel.startswith(f + "/") for f in SECRET_FILES):
                fail("secret_mount", f"{name} mounts {rel}")
    for key in sorted(svc.get("environment") or {}):
        if "PASSWORD" not in key or (name in REPO_MOUNT_SERVICES and key != "POSTGRES_PASSWORD"):
            continue
        if key in SUPERUSER_SECRETS:
            if name not in SUPERUSER_SECRETS[key]:
                fail("foreign_secret", f"{name} holds {key}")
        elif key != f"SRP_{(OWN_ROLE.get(name) or '-').upper()}_PASSWORD":
            fail("foreign_secret", f"{name} holds {key}")


def check_oracle_mounts(fail, svc, repo_root):
    """KTD57: the oracle mounts exactly ORACLE_MOUNTS, every one read-only."""
    mounts = svc.get("volumes") or []
    pinned = {(m.get("source", "")[len(repo_root.rstrip("/")) + 1:] if inside(m.get("source", ""), repo_root) else
               m.get("source"), m.get("target")) for m in mounts}
    if pinned != ORACLE_MOUNTS or not all(m.get("type") == "bind" and m.get("read_only") for m in mounts):
        fail("oracle_mounts", "the oracle's mounts differ from the pinned set or are not all read-only")


def check_config(config, host, repo):
    violations = []

    def fail(reason, detail):
        violations.append((reason, detail))

    if not PROJECT_NAME.match(str(config.get("name"))):
        fail("project_name", "project name is neither the interactive nor a run project")

    services = config.get("services", {})
    for name in sorted(set(POLICY) - set(services)):
        fail("missing_service", name)
    check_top_level(fail, config, host["repo_root"])

    expected_users = {"host": f"{host['uid']}:{host['gid']}", **{u: u for u in IMAGE_UIDS}}
    for name, svc in sorted(services.items()):
        if name not in POLICY:
            fail("unknown_service", name)
            continue
        profile, user = POLICY[name]
        if not labelled(svc.get("labels")):
            fail("unlabelled", f"service {name}")
        if svc.get("profiles") != [profile]:
            fail("profile_mismatch", f"{name} profiles {svc.get('profiles')}, expected [{profile!r}]")
        if not svc.get("cpus") or not svc.get("mem_limit"):
            fail("missing_limit", f"{name} needs cpus and mem_limit")
        elif svc.get("memswap_limit") != svc["mem_limit"]:
            fail("swap_not_capped", f"{name} memswap_limit {svc.get('memswap_limit')} != mem_limit {svc['mem_limit']}")
        if svc.get("user") != expected_users[user]:
            fail("user_mismatch", f"{name} runs as {svc.get('user')!r}, expected {expected_users[user]!r}")
        check_service_isolation(fail, name, svc, host["repo_root"])
        check_secrets(fail, name, svc, host["repo_root"])
        if name == "oracle":
            check_oracle_mounts(fail, svc, host["repo_root"])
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


def check_container_isolation(fail, name, hc, mounts, repo_root):
    if hc.get("Privileged"):
        fail("privileged", f"container {name}")
    for mode in NAMESPACE_MODES:
        value = hc.get(mode) or ""
        if mode == "NetworkMode" and value == "host":
            fail("host_network", f"container {name}")
        elif value not in PRIVATE_MODES and not (mode == "NetworkMode" and value.startswith(PROJECT)):
            fail(namespace_reason(value) or "shared_namespace", f"container {name} {mode}: {value}")
    for field, reason in NAMED_HOST_CONFIG.items():
        if hc.get(field):
            fail(reason, f"container {name} {field}: {hc[field]}")
    for port, bindings in sorted((hc.get("PortBindings") or {}).items()):
        for binding in bindings or []:
            if binding.get("HostIp") != LOCALHOST:
                fail("port_not_localhost", f"container {name} publishes {port} on {binding.get('HostIp') or 'all interfaces'}")
    for mount in mounts:
        if mount.get("Type") == "bind" or is_socket(mount.get("Source")):
            check_host_path(fail, f"container {name}", mount.get("Source"), mount.get("Destination"), repo_root)


def read_baseline(facts):
    """{service: (id, started_at, restart_count)} from baseline.txt, or None without one."""
    path = facts / "baseline.txt"
    if not path.exists():
        return None
    baseline = {}
    for line in path.read_bytes().split(b"\n"):
        if line.strip():
            service, cid, started, restarts = line.decode("utf-8").split()
            baseline[service] = (cid, started, int(restarts))
    return baseline


def check_containers(config, host, containers, processes, baseline=None):
    """Our containers against their compose service; every dc container against the budget."""
    violations = []

    def fail(reason, detail):
        violations.append((reason, detail))

    services = config.get("services", {})
    total_cpus = total_mib = 0.0
    ours = 0
    for c in containers:
        hc = c["HostConfig"]
        cpus, mem = (hc.get("NanoCpus") or 0) / 1e9, hc.get("Memory") or 0
        total_cpus += cpus
        total_mib += mem / 1024**2
        labels = c["Config"].get("Labels") or {}
        if not cpus or not mem:
            fail("uncapped_running", f"{c['Name'].lstrip('/')} runs without a CPU or memory limit")
        if labels.get("com.docker.compose.project") != config.get("name"):
            continue  # another dc repo or project: it counts toward the track budget only
        ours += 1
        name = c["Name"].lstrip("/")
        service = labels.get("com.docker.compose.service")
        if not labelled(labels):
            fail("unlabelled", f"container {name}")
        if service not in POLICY:
            fail("unknown_container", name)
            continue
        svc = services.get(service, {})
        if abs(cpus - float(svc.get("cpus") or 0)) > 1e-9 or mem != int(svc.get("mem_limit") or 0):
            fail("container_limit_mismatch",
                 f"{name} runs with {cpus} CPUs / {mem} bytes, compose says "
                 f"{svc.get('cpus')} / {svc.get('mem_limit')}")
        identity = (c["Id"], (c.get("State") or {}).get("StartedAt"), c.get("RestartCount") or 0)
        if baseline is not None and service in baseline:
            # A restart or recreation replaces the container's cgroup, so its memory.events start
            # again from zero; only make up and accepted scenario restarts may change it (KTD45).
            if identity != baseline[service]:
                fail("container_replaced", f"{name} is {identity}, but make up recorded {baseline[service]}; "
                                           "memory.events may have been reset")
        elif c.get("RestartCount"):
            fail("container_restarted", f"{name} restarted {c['RestartCount']} time(s); memory.events were reset")
        if hc.get("MemorySwap") != mem:
            fail("swap_not_capped", f"{name} swap limit {hc.get('MemorySwap')} != memory limit {mem}")
        check_container_isolation(fail, name, hc, c.get("Mounts") or [], host["repo_root"])

        entry = processes.get(c["Id"])
        if not entry:
            fail("container_user_mismatch", f"{name} has no process facts")
            continue
        user = POLICY[service][1]
        want_uid = host["uid"] if user == "host" else IMAGE_UIDS[user]
        for proc in entry["procs"]:
            if proc["uid"] != want_uid:
                fail("container_user_mismatch",
                     f"{name} pid {proc['pid']} ({proc['name']}) runs as uid {proc['uid']}, "
                     f"expected {want_uid}")
        events = entry.get("memory_events")
        if not events:
            fail("memory_limit_hit", f"{name} has no memory.events")
        for counter in MEMORY_EVENTS:
            if events and events.get(counter):
                fail("memory_limit_hit", f"{name} memory.events {counter}={events[counter]}")

    if total_cpus > BUDGET_CPUS + 1e-9 or total_mib > BUDGET_MIB:
        fail("over_budget_running", f"dc containers hold {total_cpus:.2f} CPUs and {total_mib:.0f} MiB "
                                    f"(budget {BUDGET_CPUS:.2f} CPUs, {BUDGET_MIB} MiB)")
    return violations, ours, (total_cpus, total_mib)


def check_negatives(facts, host, repo):
    """Each required negative control must exist and fail for the reason it is named after."""
    ok = True
    negative_dir = facts / "negative"
    found_files = {p.stem: p for p in negative_dir.glob("*.json")} if negative_dir.is_dir() else {}
    for reason in sorted(REQUIRED_NEGATIVES - set(found_files)):
        print(f"FAIL negative_missing: {reason}")
        ok = False
    for reason, path in sorted(found_files.items()):
        found = check_config(read_json(path), host, repo)[0]
        details = [d for r, d in found if r == reason]
        if details:
            print(f"negative {reason}: failed as expected ({details[0]})")
        else:
            got = sorted({r for r, _ in found}) or ["nothing"]
            print(f"negative {reason}: NOT rejected for {reason} (got {', '.join(got)})")
            ok = False
    return ok


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--facts", type=Path, required=True)
    parser.add_argument("--repo", type=Path, default=Path("."), help="repo checkout to read Dockerfiles from")
    args = parser.parse_args(argv)

    try:
        host = read_json(args.facts / "host.json")
        config = read_json(args.facts / "compose.json")
        containers = read_json(args.facts / "containers.json")
        processes = read_processes(args.facts)
        baseline = read_baseline(args.facts)
    except (OSError, ValueError, KeyError) as exc:
        print(f"ERROR reading facts: {exc}", file=sys.stderr)
        return 2

    violations, totals = check_config(config, host, args.repo)
    running, ours, (cpus, mib) = check_containers(config, host, containers, processes, baseline)
    violations += running
    for combo, (combo_cpus, combo_mib) in totals.items():
        print(f"{combo}: {combo_cpus:.2f} CPUs, {combo_mib:.0f} MiB")
    print(f"containers: {ours} checked")
    print(f"running dc total: {cpus:.2f} CPUs, {mib:.0f} MiB")
    for reason, detail in violations:
        print(f"FAIL {reason}: {detail}")
    ok = check_negatives(args.facts, host, args.repo) and not violations

    print("check_compose: " + ("passed" if ok else "failed"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
