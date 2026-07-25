"""The committed vectors and fixtures are exactly what scripts/fixtures-gen/ writes."""

import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
GENERATORS = sorted((REPO / "scripts/fixtures-gen").glob("*.py"))
GENERATED = ("contracts/vectors", "scenarios", "booking-analytics/fixtures")


def test_generators_are_ascii_only():
    assert len(GENERATORS) == 3
    for path in GENERATORS:
        data = path.read_bytes()
        assert data.isascii(), f"{path.name} contains non-ASCII bytes"


@pytest.fixture(scope="module")
def regenerated(tmp_path_factory):
    root = tmp_path_factory.mktemp("regenerated")
    for sub in ("contracts/vectors",):
        (root / sub).mkdir(parents=True)
    for path in GENERATORS:
        subprocess.run([sys.executable, str(path), str(root)], check=True, capture_output=True)
    return root


def files_under(root):
    return {p.relative_to(root).as_posix(): p.read_bytes()
            for top in GENERATED for p in (root / top).rglob("*") if p.is_file()}


def test_regeneration_matches_the_committed_files(regenerated):
    produced, committed = files_under(regenerated), files_under(REPO)
    assert sorted(produced) == sorted(committed), "generated and committed file sets differ"
    for name, data in produced.items():
        assert data == committed[name], f"{name} differs from its generator's output"
