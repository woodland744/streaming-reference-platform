"""scripts/check_compose.py, driven through its command line on facts directories.

compose-valid.json is `docker compose --profile '*' config --format json` of the real
compose.yaml with the repo path replaced by /repo. `make check-compose` checks the live
rendering and the real-compose negative controls; these tests pin each rule.
"""

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
CHECKER = REPO / "scripts" / "check_compose.py"
VALID = json.loads((Path(__file__).parent / "fixtures" / "compose-valid.json").read_text("utf-8"))
HOST = {"uid": 1000, "gid": 1000, "repo_root": "/repo"}

# Process uids the KTD2 users resolve to inside the official images.
UIDS = {"flink": 9999, "postgres": 999, "nobody": 65534}


def container(service, cpus, mem, user="1000:1000"):
    return {
        "Name": f"/dc-streaming-reference-platform-{service}-1",
        "Config": {
            "User": user,
            "Labels": {
                "com.docker.compose.project": "dc-streaming-reference-platform",
                "com.docker.compose.service": service,
                "jobs.team": "dc",
                "jobs.repo": "streaming-reference-platform",
            },
        },
        "HostConfig": {
            "NanoCpus": int(cpus * 1e9),
            "Memory": mem,
            "MemorySwap": mem,
            "Privileged": False,
            "CapAdd": None,
            "NetworkMode": "dc-streaming-reference-platform_default",
        },
        "Mounts": [],
    }


def running_core():
    containers, procs = [], []
    for name in ("kafka", "postgres", "flink-jobmanager", "flink-taskmanager"):
        svc = VALID["services"][name]
        containers.append(container(name, float(svc["cpus"]), int(svc["mem_limit"]), svc["user"]))
        uid = UIDS.get(svc["user"], 1000)
        procs.append({"service": name, "procs": [{"pid": 10, "name": "java", "uid": uid, "rss_kb": 1}]})
    return containers, procs


def write_facts(tmp_path, config, containers=(), procs=(), negatives=None):
    facts = tmp_path / "facts"
    facts.mkdir()
    (facts / "compose.json").write_text(json.dumps(config), "utf-8")
    (facts / "host.json").write_text(json.dumps(HOST), "utf-8")
    (facts / "containers.json").write_text(json.dumps(list(containers)), "utf-8")
    (facts / "processes.jsonl").write_text("".join(json.dumps(p) + "\n" for p in procs), "utf-8")
    if negatives is not None:
        (facts / "negative").mkdir()
        for reason, cfg in negatives.items():
            (facts / "negative" / f"{reason}.json").write_text(json.dumps(cfg), "utf-8")
    return facts


def run(facts):
    return subprocess.run(
        [sys.executable, str(CHECKER), "--facts", str(facts), "--repo", str(REPO)],
        capture_output=True,
        text=True,
    )


def mutated(change):
    cfg = copy.deepcopy(VALID)
    change(cfg)
    return cfg


def test_real_config_passes(tmp_path):
    result = run(write_facts(tmp_path, VALID))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "demo: 2.90 CPUs, 5056 MiB" in result.stdout
    assert "test: 3.00 CPUs, 4800 MiB" in result.stdout


def svc(name, **changes):
    def change(cfg):
        cfg["services"][name].update(changes)

    return change


def drop_labels(cfg):
    del cfg["services"]["postgres"]["labels"]


def mount_socket(cfg):
    cfg["services"]["dev"]["volumes"].append(
        {"type": "bind", "source": "/var/run/docker.sock", "target": "/var/run/docker.sock"}
    )


def bind_home(cfg):
    cfg["services"]["dev"]["volumes"].append({"type": "bind", "source": "/home", "target": "/h"})


def unlabel_volume(cfg):
    del cfg["volumes"]["postgres-data"]["labels"]


def unpinned(cfg):
    cfg["services"]["kafka"]["image"] = "apache/kafka:4.3.1"


def extra_service(cfg):
    cfg["services"]["redis"] = copy.deepcopy(cfg["services"]["probe"])


@pytest.mark.parametrize(
    ("reason", "change"),
    [
        ("unlabelled", drop_labels),
        ("unlabelled", unlabel_volume),
        ("privileged", svc("postgres", privileged=True)),
        ("docker_socket", mount_socket),
        ("over_budget", svc("dev", mem_limit=str(3 * 1024**3))),
        ("over_budget", svc("kafka", cpus=1.5)),
        ("missing_limit", lambda cfg: cfg["services"]["grafana"].pop("mem_limit")),
        ("swap_not_capped", lambda cfg: cfg["services"]["grafana"].pop("memswap_limit")),
        ("swap_not_capped", svc("kafka", memswap_limit=str(2 * 768 * 1024**2))),
        ("user_mismatch", svc("postgres", user="0:0")),
        ("user_mismatch", lambda cfg: cfg["services"]["dashboard"].pop("user")),
        ("host_network", svc("kafka", network_mode="host")),
        ("cap_add", svc("kafka", cap_add=["NET_ADMIN"])),
        ("bind_outside_repo", bind_home),
        ("unpinned_image", unpinned),
        ("unknown_service", extra_service),
        ("profile_mismatch", svc("probe", profiles=["analytics"])),
    ],
)
def test_violation_fails_with_its_reason(tmp_path, reason, change):
    result = run(write_facts(tmp_path, mutated(change)))
    assert result.returncode == 1
    assert f"FAIL {reason}:" in result.stdout


def test_running_containers_match_config(tmp_path):
    containers, procs = running_core()
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "containers: 4 checked" in result.stdout


def test_container_limit_differing_from_config_fails(tmp_path):
    containers, procs = running_core()
    containers[0]["HostConfig"]["Memory"] = 2 * 1024**3
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL container_limit_mismatch:" in result.stdout


def test_container_with_uncapped_swap_fails(tmp_path):
    containers, procs = running_core()
    containers[1]["HostConfig"]["MemorySwap"] = -1
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL swap_not_capped:" in result.stdout


def test_process_running_as_another_uid_fails(tmp_path):
    containers, procs = running_core()
    procs[1]["procs"][0]["uid"] = 0
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL container_user_mismatch:" in result.stdout


def test_privileged_container_fails(tmp_path):
    containers, procs = running_core()
    containers[2]["HostConfig"]["Privileged"] = True
    result = run(write_facts(tmp_path, VALID, containers, procs))
    assert result.returncode == 1
    assert "FAIL privileged:" in result.stdout


def test_negative_controls_must_fail_for_their_reason(tmp_path):
    negatives = {
        "privileged": mutated(svc("postgres", privileged=True)),
        "docker_socket": mutated(mount_socket),
    }
    result = run(write_facts(tmp_path, VALID, negatives=negatives))
    assert result.returncode == 0, result.stdout + result.stderr
    assert "negative privileged: failed as expected" in result.stdout
    assert "negative docker_socket: failed as expected" in result.stdout


def test_negative_control_that_passes_fails_the_check(tmp_path):
    result = run(write_facts(tmp_path, VALID, negatives={"privileged": VALID}))
    assert result.returncode == 1
    assert "negative privileged: NOT rejected" in result.stdout


def test_negative_control_failing_for_another_reason_fails_the_check(tmp_path):
    negatives = {"privileged": mutated(mount_socket)}
    result = run(write_facts(tmp_path, VALID, negatives=negatives))
    assert result.returncode == 1
    assert "negative privileged: NOT rejected" in result.stdout
