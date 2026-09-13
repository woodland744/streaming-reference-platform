"""scripts/check_compose.py, driven through its command line on facts directories.

The valid configuration is the live `docker compose config` of this checkout, rendered on
the host by scripts/docker_facts.sh just before the run (`make test-py` passes the facts
directory in SRP_FACTS), so the tests cannot drift from compose.yaml. Each test mutates a
copy and checks the reason the checker reports.
"""

import copy
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
CHECKER = REPO / "scripts" / "check_compose.py"
sys.path.insert(0, str(REPO / "scripts"))
import check_compose  # noqa: E402

if not os.environ.get("SRP_FACTS"):
    pytest.fail("SRP_FACTS is not set; run these tests through `make test-py`", pytrace=False)
FACTS = REPO / os.environ["SRP_FACTS"]
VALID = json.loads((FACTS / "compose.json").read_bytes())
HOST = json.loads((FACTS / "host.json").read_bytes())
HOST_USER = f"{HOST['uid']}:{HOST['gid']}"
ROOT = HOST["repo_root"]

# Process uids the KTD2 users resolve to inside the official images.
UIDS = {"flink": 9999, "postgres": 999, "nobody": 65534, "appuser": 1000}
NEGATIVES = ["bind_outside_repo", "cap_add", "docker_socket", "foreign_secret", "host_network", "oracle_mounts",
             "over_budget", "privileged", "repo_mount", "swap_not_capped", "unlabelled", "user_mismatch"]
CORE = ["kafka", "postgres", "flink-jobmanager", "flink-taskmanager"]
DEMO = CORE + ["warehouse-runner", "dashboard", "prometheus", "grafana"]


# The live project: the interactive one, or this run's project (KTD56).
LIVE = VALID["name"]


def container(service, n=1, project=LIVE, repo="streaming-reference-platform"):
    svc = VALID["services"].get(service, VALID["services"]["probe"])
    mem = int(svc["mem_limit"])
    return {
        "Id": f"{service}-{n}-id",
        "Name": f"/{project}-{service}-{n}",
        "Config": {
            "User": svc["user"],
            "Labels": {
                "com.docker.compose.project": project,
                "com.docker.compose.service": service,
                "jobs.team": "dc",
                "jobs.repo": repo,
            },
        },
        "HostConfig": {
            "NanoCpus": int(float(svc["cpus"]) * 1e9),
            "Memory": mem,
            "MemorySwap": mem,
            "Privileged": False,
            "CapAdd": None,
            "NetworkMode": f"{project}_default",
            "PidMode": "",
            "IpcMode": "private",
            "UTSMode": "",
            "UsernsMode": "",
            "CgroupnsMode": "private",
            "SecurityOpt": None,
            "Devices": None,
            "DeviceCgroupRules": None,
            "Sysctls": None,
            "CgroupParent": "",
        },
        "Mounts": [],
        "State": {"StartedAt": "2026-10-12T07:00:00.000000000Z"},
        "RestartCount": 0,
    }


def process_entry(c, uid=None, events=None):
    service = c["Config"]["Labels"]["com.docker.compose.service"]
    user = VALID["services"].get(service, {}).get("user", HOST_USER)
    return {
        "service": service,
        "container_id": c["Id"],
        "memory_events": events or {"max": 0, "oom": 0, "oom_kill": 0},
        "procs": [{"pid": 10, "name": "main", "uid": uid if uid is not None else UIDS.get(user, HOST["uid"]),
                   "rss_kb": 1}],
    }


def running(services):
    containers = [container(s) for s in services]
    return containers, [process_entry(c) for c in containers]


REQUIRED = object()  # write the full set of negative controls


def write_facts(tmp_path, config, containers=(), procs=(), negatives=REQUIRED, baseline=None):
    facts = tmp_path / "facts"
    facts.mkdir()
    (facts / "compose.json").write_text(json.dumps(config), "utf-8")
    (facts / "host.json").write_text(json.dumps(HOST), "utf-8")
    (facts / "containers.json").write_text(json.dumps(list(containers)), "utf-8")
    (facts / "processes.jsonl").write_text("".join(json.dumps(p) + "\n" for p in procs), "utf-8")
    if baseline is not None:
        (facts / "baseline.txt").write_text("".join(f"{s} {i} {t} {r}\n" for s, (i, t, r) in baseline.items()),
                                            "utf-8")
    if negatives is REQUIRED:
        negatives = no_negatives()
    if negatives is not None:
        (facts / "negative").mkdir()
        for reason, cfg in negatives.items():
            (facts / "negative" / f"{reason}.json").write_text(json.dumps(cfg), "utf-8")
    return facts


def run(facts, repo=REPO):
    return subprocess.run(
        [sys.executable, str(CHECKER), "--facts", str(facts), "--repo", str(repo)],
        capture_output=True,
        text=True,
    )


def mutated(change):
    cfg = copy.deepcopy(VALID)
    change(cfg)
    return cfg


def svc(name, **changes):
    def change(cfg):
        cfg["services"][name].update(changes)

    return change


def add_volume(service, source, target="/x", kind="bind"):
    def change(cfg):
        cfg["services"][service]["volumes"].append({"type": kind, "source": source, "target": target})

    return change


def top_level(kind, name, spec):
    def change(cfg):
        cfg.setdefault(kind, {})[name] = {"labels": {"jobs.team": "dc", "jobs.repo": "streaming-reference-platform"},
                                          **spec}

    return change


def drop_labels(cfg):
    del cfg["services"]["postgres"]["labels"]


def unlabel_volume(cfg):
    del cfg["volumes"]["postgres-data"]["labels"]


def unpinned(cfg):
    cfg["services"]["kafka"]["image"] = "apache/kafka:4.3.1"


def extra_service(cfg):
    cfg["services"]["redis"] = copy.deepcopy(cfg["services"]["probe"])


def no_negatives():
    """The negative controls a passing run needs, each failing for its own reason."""
    return {
        "bind_outside_repo": mutated(add_volume("dev", "/home")),
        "cap_add": mutated(svc("kafka", cap_add=["NET_ADMIN"])),
        "docker_socket": mutated(add_volume("dev", "/var/run/docker.sock", "/var/run/docker.sock")),
        "host_network": mutated(svc("kafka", network_mode="host")),
        "over_budget": mutated(svc("dev", mem_limit=str(3 * 1024**3), memswap_limit=str(3 * 1024**3))),
        "privileged": mutated(svc("postgres", privileged=True)),
        "swap_not_capped": mutated(svc("kafka", memswap_limit=str(2 * 768 * 1024**2))),
        "unlabelled": mutated(drop_labels),
        "user_mismatch": mutated(svc("postgres", user="0:0")),
        "repo_mount": mutated(add_volume("producer", ROOT, "/repo")),
        "foreign_secret": mutated(lambda cfg: cfg["services"]["producer"]["environment"].update(PGPASSWORD="x")),
        "oracle_mounts": mutated(add_volume("oracle", f"{ROOT}/producer", "/oracle/committed/renamed")),
    }


def test_live_config_passes(tmp_path):
    result = run(write_facts(tmp_path, VALID, negatives=no_negatives()))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "demo: 2.90 CPUs, 5056 MiB" in result.stdout
    assert "test: 3.00 CPUs, 4800 MiB" in result.stdout
    for reason in NEGATIVES:
        assert f"negative {reason}: failed as expected" in result.stdout


@pytest.mark.parametrize(
    ("reason", "change"),
    [
        ("unlabelled", drop_labels),
        ("unlabelled", unlabel_volume),
        ("privileged", svc("postgres", privileged=True)),
        ("docker_socket", add_volume("dev", "/var/run/docker.sock", "/var/run/docker.sock")),
        ("over_budget", svc("dev", mem_limit=str(3 * 1024**3), memswap_limit=str(3 * 1024**3))),
        ("over_budget", svc("kafka", cpus=1.5)),
        ("missing_limit", lambda cfg: cfg["services"]["grafana"].pop("mem_limit")),
        ("swap_not_capped", lambda cfg: cfg["services"]["grafana"].pop("memswap_limit")),
        ("swap_not_capped", svc("kafka", memswap_limit=str(2 * 768 * 1024**2))),
        ("user_mismatch", svc("postgres", user="0:0")),
        ("user_mismatch", svc("kafka", user="0:0")),
        ("user_mismatch", lambda cfg: cfg["services"]["dashboard"].pop("user")),
        ("host_network", svc("kafka", network_mode="host")),
        ("shared_namespace", svc("dev", network_mode="service:kafka")),
        ("shared_namespace", svc("dev", network_mode="container:abc")),
        ("host_namespace", svc("dev", pid="host")),
        ("host_namespace", svc("dev", ipc="host")),
        ("host_namespace", svc("dev", uts="host")),
        ("host_namespace", svc("dev", userns_mode="host")),
        ("host_namespace", svc("dev", cgroup="host")),
        ("shared_namespace", svc("dev", pid="container:abc")),
        ("cap_add", svc("kafka", cap_add=["NET_ADMIN"])),
        ("security_opt", svc("dev", security_opt=["seccomp:unconfined"])),
        ("security_opt", svc("dev", security_opt=["apparmor:unconfined"])),
        ("devices", svc("dev", devices=[{"source": "/dev/sda", "target": "/dev/sda", "permissions": "rwm"}])),
        ("devices", svc("dev", device_cgroup_rules=["b 8:* rmw"])),
        ("sysctls", svc("dev", sysctls={"net.ipv4.ip_forward": "1"})),
        ("cgroup_parent", svc("dev", cgroup_parent="/system.slice")),
        ("disallowed_key", svc("dev", oom_kill_disable=True)),
        ("bind_outside_repo", add_volume("dev", "/home")),
        ("bind_outside_repo", top_level("volumes", "etc", {"driver": "local",
                                                           "driver_opts": {"type": "none", "o": "bind",
                                                                           "device": "/etc"}})),
        ("bind_outside_repo", top_level("volumes", "disk", {"driver": "local",
                                                            "driver_opts": {"type": "ext4", "device": "/dev/sda1"}})),
        ("bind_outside_repo", top_level("secrets", "shadow", {"file": "/etc/shadow"})),
        ("bind_outside_repo", top_level("configs", "passwd", {"file": "/etc/passwd"})),
        ("docker_socket", top_level("volumes", "sock", {"driver": "local",
                                                        "driver_opts": {"o": "bind",
                                                                        "device": "/var/run/docker.sock"}})),
        ("privileged", lambda cfg: cfg["services"]["dev"]["build"].update(privileged=True)),
        ("host_network", lambda cfg: cfg["services"]["dev"]["build"].update(network="host")),
        ("disallowed_key", lambda cfg: cfg["services"]["dev"]["build"].update(ssh=["default"])),
        ("port_not_localhost", lambda cfg: cfg["services"]["grafana"]["ports"][0].update(host_ip="0.0.0.0")),
        ("port_not_localhost", lambda cfg: cfg["services"]["grafana"]["ports"][0].pop("host_ip")),
        ("unpinned_image", unpinned),
        ("unknown_service", extra_service),
        ("missing_service", lambda cfg: cfg["services"].pop("probe")),
        ("profile_mismatch", svc("probe", profiles=["analytics"])),
        ("project_name", lambda cfg: cfg.update(name="other")),
        ("project_name", lambda cfg: cfg.update(name="dc-streaming-reference-platform-run-ci")),
        ("project_name", lambda cfg: cfg.update(name="dc-streaming-reference-platform-run-ci-20261012t000000z-abcdef\n")),
        ("external_resource", top_level("volumes", "shared", {"name": "someone-elses", "external": True})),
        ("external_resource", lambda cfg: cfg["volumes"]["m2-cache"].update(name="dc-other_m2-cache")),
    ],
)
def test_violation_fails_with_its_reason(tmp_path, reason, change):
    result = run(write_facts(tmp_path, mutated(change)))
    assert result.returncode == 1
    assert f"FAIL {reason}:" in result.stdout


def test_bind_and_secret_inside_repo_pass(tmp_path):
    def change(cfg):
        add_volume("dev", f"{ROOT}/docs")(cfg)
        top_level("secrets", "local", {"file": f"{ROOT}/README.md"})(cfg)

    result = run(write_facts(tmp_path, mutated(change)))
    assert result.returncode == 0, result.stdout


@pytest.mark.parametrize(
    ("dockerfile", "unpinned"),
    [
        ("FROM python:3.12-slim AS base\n", "python:3.12-slim"),
        ("FROM --platform=linux/amd64 python:3.12-slim\n", "python:3.12-slim"),
        ("from python@sha256:" + "a" * 64 + " as base\nFROM base AS dev\nFROM base2\n", "base2"),
    ],
)
def test_unpinned_dockerfile_base_fails(tmp_path, dockerfile, unpinned):
    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "Dockerfile").write_text(dockerfile, "utf-8")
    result = run(write_facts(tmp_path, VALID), repo=repo)
    assert result.returncode == 1
    assert f"FAIL unpinned_image: dev builds FROM {unpinned}" in result.stdout


def test_pinned_multistage_dockerfile_passes(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    pin = "@sha256:" + "b" * 64
    (repo / "Dockerfile").write_text(
        f"FROM maven{pin} AS maven\nFROM --platform=linux/amd64 python{pin} AS runtime\nFROM runtime AS dev\n",
        "utf-8")
    result = run(write_facts(tmp_path, VALID), repo=repo)
    assert result.returncode == 0, result.stdout


def test_running_demo_stack_passes(tmp_path):
    containers, procs = running(DEMO)
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "containers: 8 checked" in result.stdout
    assert "running dc total: 2.70 CPUs, 4800 MiB" in result.stdout


def test_dev_beside_the_demo_stack_is_over_budget(tmp_path):
    containers, procs = running(DEMO + ["dev"])
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL over_budget_running: dc containers hold 3.70 CPUs and 6080 MiB" in result.stdout


def test_other_dc_repo_containers_count_toward_the_budget(tmp_path):
    containers, procs = running(DEMO)
    other = container("probe", project="dc-other-repo", repo="other-repo")
    other["HostConfig"]["NanoCpus"] = int(0.5e9)
    containers.append(other)
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL over_budget_running:" in result.stdout
    assert "unknown_container" not in result.stdout


def test_uncapped_container_of_another_dc_repo_fails(tmp_path):
    containers, procs = running(CORE)
    other = container("probe", project="dc-other-repo", repo="other-repo")
    other["HostConfig"].update(NanoCpus=0, Memory=0, MemorySwap=0)
    result = run(write_facts(tmp_path, VALID, containers + [other], procs))
    assert result.returncode == 1
    assert "FAIL uncapped_running: dc-other-repo-probe-1 runs without a CPU or memory limit" in result.stdout


def test_localhost_port_bindings_pass(tmp_path):
    containers, procs = running(CORE)
    containers[2]["HostConfig"]["PortBindings"] = {"8081/tcp": [{"HostIp": "127.0.0.1", "HostPort": "18081"}]}
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 0, result.stdout


def test_two_containers_of_one_service_are_each_checked(tmp_path):
    first, second = container("producer", 1), container("producer", 2)
    procs = [process_entry(first, uid=0), process_entry(second)]
    result = run(write_facts(tmp_path, VALID, [first, second], procs))
    assert result.returncode == 1
    assert f"FAIL container_user_mismatch: {LIVE}-producer-1 pid 10" in result.stdout


@pytest.mark.parametrize("counter", ["max", "oom", "oom_kill"])
def test_memory_limit_hit_fails(tmp_path, counter):
    containers, procs = running(CORE)
    procs[0]["memory_events"][counter] = 3
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert f"FAIL memory_limit_hit: {LIVE}-kafka-1 memory.events {counter}=3" in result.stdout


def test_missing_memory_events_fails(tmp_path):
    containers, procs = running(CORE)
    del procs[0]["memory_events"]
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert f"FAIL memory_limit_hit: {LIVE}-kafka-1 has no memory.events" in result.stdout


def host_config(**changes):
    def change(c):
        c["HostConfig"].update(changes)

    return change


@pytest.mark.parametrize(
    ("reason", "change"),
    [
        ("container_limit_mismatch", host_config(Memory=2 * 1024**3, MemorySwap=2 * 1024**3)),
        ("swap_not_capped", host_config(MemorySwap=-1)),
        ("privileged", host_config(Privileged=True)),
        ("host_network", host_config(NetworkMode="host")),
        ("shared_namespace", host_config(NetworkMode="container:abc")),
        ("cap_add", host_config(CapAdd=["SYS_ADMIN"])),
        ("host_namespace", host_config(PidMode="host")),
        ("host_namespace", host_config(IpcMode="host")),
        ("host_namespace", host_config(UTSMode="host")),
        ("host_namespace", host_config(UsernsMode="host")),
        ("host_namespace", host_config(CgroupnsMode="host")),
        ("shared_namespace", host_config(PidMode="container:abc")),
        ("security_opt", host_config(SecurityOpt=["seccomp=unconfined"])),
        ("devices", host_config(Devices=[{"PathOnHost": "/dev/sda", "PathInContainer": "/dev/sda"}])),
        ("devices", host_config(DeviceCgroupRules=["b 8:* rmw"])),
        ("sysctls", host_config(Sysctls={"net.ipv4.ip_forward": "1"})),
        ("cgroup_parent", host_config(CgroupParent="/system.slice")),
        ("docker_socket", lambda c: c["Mounts"].append(
            {"Type": "bind", "Source": "/var/run/docker.sock", "Destination": "/var/run/docker.sock"})),
        ("bind_outside_repo", lambda c: c["Mounts"].append({"Type": "bind", "Source": "/home", "Destination": "/h"})),
        ("port_not_localhost", host_config(PortBindings={"8081/tcp": [{"HostIp": "0.0.0.0", "HostPort": "18081"}]})),
        ("port_not_localhost", host_config(PortBindings={"8081/tcp": [{"HostIp": "", "HostPort": "18081"}]})),
        ("container_restarted", lambda c: c.update(RestartCount=1)),
        ("uncapped_running", host_config(NanoCpus=0)),
        ("uncapped_running", host_config(Memory=0, MemorySwap=0)),
        ("unlabelled", lambda c: c["Config"]["Labels"].pop("jobs.team")),
        ("unknown_container", lambda c: c["Config"]["Labels"].update({"com.docker.compose.service": "redis"})),
    ],
)
def test_running_container_violation_fails(tmp_path, reason, change):
    containers, procs = running(CORE)
    change(containers[2])
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert f"FAIL {reason}:" in result.stdout


def test_process_running_as_another_uid_fails(tmp_path):
    containers, procs = running(CORE)
    procs[1]["procs"][0]["uid"] = 0
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL container_user_mismatch:" in result.stdout


def test_container_without_process_facts_fails(tmp_path):
    containers, procs = running(CORE)
    result = run(write_facts(tmp_path, VALID, containers, procs[1:]))
    assert result.returncode == 1
    assert f"FAIL container_user_mismatch: {LIVE}-kafka-1 has no process facts" in result.stdout


def test_missing_negative_control_fails(tmp_path):
    negatives = no_negatives()
    del negatives["privileged"]
    result = run(write_facts(tmp_path, VALID, negatives=negatives))
    assert result.returncode == 1
    assert "FAIL negative_missing: privileged" in result.stdout


def test_no_negative_directory_fails(tmp_path):
    result = run(write_facts(tmp_path, VALID, negatives=None))
    assert result.returncode == 1
    assert "FAIL negative_missing:" in result.stdout


def test_negative_control_that_passes_fails_the_check(tmp_path):
    negatives = {**no_negatives(), "privileged": VALID}
    result = run(write_facts(tmp_path, VALID, negatives=negatives))
    assert result.returncode == 1
    assert "negative privileged: NOT rejected" in result.stdout


def test_negative_control_failing_for_another_reason_fails_the_check(tmp_path):
    negatives = {**no_negatives(), "privileged": mutated(add_volume("dev", "/var/run/docker.sock"))}
    result = run(write_facts(tmp_path, VALID, negatives=negatives))
    assert result.returncode == 1
    assert "negative privileged: NOT rejected" in result.stdout


def baseline_of(containers):
    return {c["Config"]["Labels"]["com.docker.compose.service"]:
            (c["Id"], c["State"]["StartedAt"], c["RestartCount"]) for c in containers}


def test_containers_matching_the_baseline_pass_including_an_accepted_restart(tmp_path):
    containers, procs = running(CORE)
    containers[3]["RestartCount"] = 1  # a crash scenario restarted it and accepted the new identity
    result = run(write_facts(tmp_path, VALID, containers, procs, baseline=baseline_of(containers)))
    assert result.returncode == 0, result.stdout


@pytest.mark.parametrize("change", [
    lambda c: c.update(Id="recreated-id"),
    lambda c: c["State"].update(StartedAt="2026-10-12T08:00:00.000000000Z"),
    lambda c: c.update(RestartCount=1),
], ids=["recreated", "restarted-by-hand", "restart-policy"])
def test_a_container_changed_since_make_up_fails(tmp_path, change):
    containers, procs = running(CORE)
    baseline = baseline_of(containers)
    change(containers[3])
    procs = [process_entry(c) for c in containers]
    result = run(write_facts(tmp_path, VALID, containers, procs, baseline=baseline))
    assert result.returncode == 1
    assert f"FAIL container_replaced: {LIVE}-flink-taskmanager-1" in result.stdout


@pytest.mark.parametrize("name", ["dc-streaming-reference-platform",
                                  "dc-streaming-reference-platform-run-ci-20261012t134129z-0a1b2c"])
def test_interactive_and_run_project_names_pass(tmp_path, name):
    """KTD56: the checker accepts the interactive project and any run project."""
    config = copy.deepcopy(VALID)
    config["name"] = name
    result = run(write_facts(tmp_path, config))
    assert result.returncode == 0, result.stdout


def test_containers_of_another_project_of_this_repo_count_only_toward_the_budget(tmp_path):
    """A second project of this repo (the interactive stack beside a run) is not judged as this
    run's, but its limits still count."""
    containers, procs = running(CORE)
    other = container("postgres", project="dc-streaming-reference-platform-run-negctl-20261012t000000z-abcdef")
    result = run(write_facts(tmp_path, VALID, containers + [other], procs))
    assert "unknown_container" not in result.stdout and "container_user_mismatch" not in result.stdout
    assert result.returncode == 0, result.stdout


def test_the_oracle_mounts_only_fixtures_and_oracle_scripts_read_only():
    """KTD57: no repo mount, nothing of producer/, flink/, database/ or the dbt models, and every
    mount read-only; the image is built from the bare Python base (oracle target)."""
    oracle = VALID["services"]["oracle"]
    mounts = {(os.path.relpath(m["source"], ROOT), m["target"]) for m in oracle["volumes"]}
    assert mounts == check_compose.ORACLE_MOUNTS
    assert oracle["build"]["target"] == "oracle"
    dockerfile = (REPO / "Dockerfile").read_text("utf-8")
    stage = dockerfile.split(" AS oracle\n", 1)[1].split("\nFROM ", 1)[0]
    assert "pip install" not in stage and "COPY" not in stage


def runtime_env(service, key, value):
    def change(cfg):
        cfg["services"][service].setdefault("environment", {})[key] = value
    return change


@pytest.mark.parametrize(("reason", "change"), [
    ("repo_mount", add_volume("dashboard", ROOT, "/repo")),
    ("secret_mount", add_volume("producer", f"{ROOT}/compose.yaml", "/x/compose.yaml")),
    ("secret_mount", add_volume("warehouse-runner", f"{ROOT}/database", "/x/database")),
    ("foreign_secret", runtime_env("producer", "SRP_LOADER_PASSWORD", "x")),
    ("foreign_secret", runtime_env("dashboard", "POSTGRES_PASSWORD", "x")),
    ("foreign_secret", runtime_env("probe", "SRP_OBSERVER_PASSWORD", "x")),
    ("foreign_secret", runtime_env("dev", "POSTGRES_PASSWORD", "x")),
    ("oracle_mounts", add_volume("oracle", f"{ROOT}/producer", "/oracle/committed/renamed")),
    ("oracle_mounts", lambda cfg: cfg["services"]["oracle"]["volumes"][0].update(read_only=False)),
], ids=["repo-root", "compose-yaml", "database-dir", "other-role", "superuser-in-dashboard", "probe-password",
        "dev-postgres-password", "oracle-extra-mount", "oracle-writable"])
def test_runtime_secrets_and_oracle_mounts_fail_with_their_reason(tmp_path, reason, change):
    """KTD57, KTD58: each rule fails on its own case; the live config passes them (above)."""
    result = run(write_facts(tmp_path, mutated(change)))
    assert result.returncode == 1 and f"FAIL {reason}:" in result.stdout, result.stdout
