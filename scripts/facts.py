"""Readers for the facts directory written by scripts/docker_facts.sh."""

import json


def read_json(path):
    return json.loads(path.read_bytes())


def read_processes(facts):
    """processes.jsonl as {container_id: entry}; split on b"\\n" only, never splitlines()."""
    entries = {}
    for line in (facts / "processes.jsonl").read_bytes().split(b"\n"):
        if line.strip():
            entry = json.loads(line)
            entries[entry["container_id"]] = entry
    return entries
