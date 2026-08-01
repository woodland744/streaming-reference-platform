"""The committed vectors and fixtures are exactly what scripts/authoring/ writes, and the
authoring helpers stay independent of the code under test (KTD43)."""

import ast
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
HELPERS = sorted((REPO / "scripts/authoring").glob("*.py"))
GENERATED = ("contracts/vectors", "scenarios", "booking-analytics/fixtures")
FORBIDDEN = {"producer", "loader", "database", "rfc8785", "jsonschema", "psycopg"}


def test_the_three_helpers_are_present_and_ascii_only():
    assert [p.name for p in HELPERS] == ["author_cases.py", "author_fixtures.py", "author_vectors.py"]
    for path in HELPERS:
        assert path.read_bytes().isascii(), f"{path.name} contains non-ASCII bytes"


@pytest.mark.parametrize("path", HELPERS, ids=lambda p: p.name)
def test_helpers_import_only_the_standard_library(path):
    modules = set()
    for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
        if isinstance(node, ast.Import):
            modules |= {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f"{path.name} uses a relative import"
            modules.add(node.module.split(".")[0])
    assert modules, f"{path.name} imports nothing?"
    assert not modules & FORBIDDEN, f"{path.name} imports {sorted(modules & FORBIDDEN)}"
    assert modules <= sys.stdlib_module_names, f"{path.name} imports {sorted(modules - sys.stdlib_module_names)}"


@pytest.fixture(scope="module")
def regenerated(tmp_path_factory):
    root = tmp_path_factory.mktemp("regenerated")
    (root / "contracts/vectors").mkdir(parents=True)
    for path in HELPERS:
        subprocess.run([sys.executable, str(path), str(root)], check=True, capture_output=True)
    return root


def files_under(root):
    return {p.relative_to(root).as_posix(): p.read_bytes()
            for top in GENERATED for p in (root / top).rglob("*") if p.is_file()}


def test_regeneration_matches_the_committed_files(regenerated):
    produced, committed = files_under(regenerated), files_under(REPO)
    assert sorted(produced) == sorted(committed), "generated and committed file sets differ"
    for name, data in produced.items():
        assert data == committed[name], f"{name} differs from its helper's output"
