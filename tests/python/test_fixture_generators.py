"""The committed vectors and fixtures are exactly what scripts/authoring/ writes, and the
authoring helpers stay independent of the code under test (KTD43)."""

import ast
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
HELPERS = sorted((REPO / "scripts/authoring").glob("*.py"))
AUDIT = Path(__file__).with_name("authoring_audit.py")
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
    # Each helper runs isolated (-I) under the audit hook, so the drift test also proves at run
    # time that it imported only the standard library and started no process or other code.
    for path in HELPERS:
        result = subprocess.run([sys.executable, "-I", str(AUDIT), str(path), str(root)], capture_output=True, text=True)
        assert result.returncode == 0, f"{path.name}: {result.stderr}"
    return root


def files_under(root):
    return {p.relative_to(root).as_posix(): p.read_bytes()
            for top in GENERATED for p in (root / top).rglob("*") if p.is_file()}


def test_regeneration_matches_the_committed_files(regenerated):
    produced, committed = files_under(regenerated), files_under(REPO)
    assert sorted(produced) == sorted(committed), "generated and committed file sets differ"
    for name, data in produced.items():
        assert data == committed[name], f"{name} differs from its helper's output"


@pytest.mark.parametrize(("body", "message"), [
    ("__import__('rfc8785')", "import of 'rfc8785'"),
    # import_module raises no import event for the package itself; its code running from
    # site-packages is what stops it
    ("import importlib; importlib.import_module('jsonschema')", "site-packages/jsonschema"),
    ("import sys; sys.path.insert(0, '/workspace'); import producer", "import of 'producer'"),
    ("exec('x = 1')", "of '<string>' called from"),
    ("import runpy; runpy.run_path(__file__ + '.other.py')", "not allowed"),
    ("import subprocess; subprocess.run(['true'])", "subprocess.Popen is not allowed"),
    ("import os; os.system('true')", "os.system is not allowed"),
    ("import runpy, glob; runpy.run_path(sorted(glob.glob('/usr/local/lib/python3.12/site-packages/rfc8785/*.py'))[0])",
     "site-packages"),
    ("import marshal; marshal.loads(MARSHALLED)", "marshal.loads called from"),
    (f"open({str(REPO / 'producer' / 'canonical.py')!r}).read()", "producer/canonical.py' is not allowed"),
    (f"open({str(REPO / 'database' / 'migrations')!r} + '/0002_ingest.sql', 'rb').read()", "is not allowed"),
    ("import importlib.machinery, sysconfig; importlib.machinery.SourcelessFileLoader("
     "'m', sysconfig.get_paths()['purelib'] + '/rfc8785/__init__.py').get_code('m')", "site-packages/rfc8785"),
], ids=["__import__", "import_module", "sys.path", "exec", "runpy", "subprocess", "os.system", "runpy-site-packages",
        "marshal", "open-producer", "open-database", "sourceless-loader"])
def test_the_audit_hook_stops_dynamic_escapes(tmp_path, body, message):
    helper = tmp_path / "author_escape.py"
    marshalled = repr(__import__("marshal").dumps(compile("x = 1", "<payload>", "exec")))
    helper.write_text("import json\nMARSHALLED = " + marshalled + "\n" + body + "\nprint('escaped')\n", "utf-8")
    (tmp_path / "author_escape.py.other.py").write_text("x = 1\n", "utf-8")
    result = subprocess.run([sys.executable, "-I", str(AUDIT), str(helper), str(tmp_path)],
                            capture_output=True, text=True)
    assert result.returncode == 3, (result.returncode, result.stdout, result.stderr)
    assert message in result.stderr, result.stderr
    assert "escaped" not in result.stdout
