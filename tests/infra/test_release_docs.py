"""The release documents (U19): the checklist covers every requirement, requirement-doc step and
test-matrix row with one of the four statuses and existing evidence; the decisions index and the
operations dashboard are their generators' output."""

import re
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
CHECKLIST = REPO / "docs/evidence/release-checklist.md"
STATUS = re.compile(r"(passed|failed|unavailable|pending: \S.*)\Z")
LINK = re.compile(r"\[[^\]]+\]\(([^)]+)\)")
sys.path.insert(0, str(REPO / "scripts"))

import render_decisions  # noqa: E402


def rows(text):
    """{id: (status, [links])} of the checklist tables (rows whose first cell is an ID)."""
    out = {}
    for line in text.split("\n"):
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) == 4 and re.fullmatch(r"[RSTX]\d+", cells[0]):
            assert cells[0] not in out, f"{cells[0]} appears twice"
            out[cells[0]] = (cells[2], LINK.findall(cells[3]))
    return out


EXPECTED = ([f"R{i}" for i in range(1, 43)] + [f"S{i}" for i in range(1, 9)] + [f"T{i}" for i in range(1, 16)]
            + [f"X{i}" for i in range(1, 6)])
# Rows that cannot pass locally and must say so (DC/BLOCKERS.md 1-3, the budget), and the one release
# item that must have passed.
PENDING = {"S8", "X2", "X3", "X4", "X5"}
PASSED = {"X1"}


def problems(text, base):
    found, out = rows(text), []
    out += [f"{i} is missing" for i in EXPECTED if i not in found]
    out += [f"{i} is not a checklist item" for i in found if i not in EXPECTED]
    out += [f"{i} must stay pending" for i in sorted(PENDING) if i in found and not found[i][0].startswith("pending: ")]
    out += [f"{i} must have passed" for i in sorted(PASSED) if i in found and found[i][0] != "passed"]
    for i, (status, links) in found.items():
        if not STATUS.match(status):
            out.append(f"{i} has status '{status}'")
        if not status.startswith("pending") and not links:
            out.append(f"{i} has no evidence link")
        out += [f"{i} links {link}, which does not exist" for link in links if not (base / link).is_file()]
    return out


def test_the_checklist_covers_every_item_with_a_valid_status_and_existing_evidence():
    assert problems(CHECKLIST.read_bytes().decode("utf-8"), CHECKLIST.parent) == []


@pytest.mark.parametrize(("change", "message"), [
    (lambda t: t.replace("| R17 |", "| R99 |"), "R17 is missing"),
    (lambda t: t.replace("| R3 | Ledger keeps payload, canonical hash and accepted time | passed |",
                         "| R3 | Ledger keeps payload, canonical hash and accepted time | done |"), "R3 has status 'done'"),
    (lambda t: t.replace("| T2 | Reordered revisions | passed | [m2.md](m2.md) |", "| T2 | Reordered revisions | passed | |"),
     "T2 has no evidence link"),
    (lambda t: t.replace("| S1 | Envelope, source rules and fixture oracle | passed | [m1.md](m1.md) |",
                         "| S1 | Envelope, source rules and fixture oracle | passed | [m9.md](m9.md) |"),
     "S1 links m9.md, which does not exist"),
    (lambda t: t.replace("| R17 |", "| R99 |"), "R99 is not a checklist item"),
    (lambda t: t.replace("| X3 | BigQuery warehouse adapter | pending: needs a GCP project and cost limit (DC/BLOCKERS.md 1) | |",
                         "| X3 | BigQuery warehouse adapter | passed | [m7.md](m7.md) |"), "X3 must stay pending"),
    (lambda t: t.replace("| X5 |", "| X9 |"), "X5 is missing"),
    (lambda t: t.replace("| X1 | `make demo` and `make verify` from a clean clone | passed |",
                         "| X1 | `make demo` and `make verify` from a clean clone | unavailable |"), "X1 must have passed"),
], ids=["missing", "status", "no-link", "dead-link", "extra", "pending-passed", "x-missing", "x1-not-passed"])
def test_the_check_rejects_each_broken_row(change, message):
    text = CHECKLIST.read_bytes().decode("utf-8")
    assert message in problems(change(text), CHECKLIST.parent)


def test_the_decisions_index_is_rendered_from_the_plan():
    assert render_decisions.OUT.read_bytes() == render_decisions.render(), "run: python scripts/render_decisions.py"
    ids = [k for k, _, _ in render_decisions.rows()]
    assert sorted(ids, key=lambda k: int(k[3:])) == [f"KTD{i}" for i in range(1, 78)], ids


def test_every_test_module_has_a_unique_basename():
    """The test directories are not packages, so pytest's full run refuses two test files with one
    basename (an M7 clean-clone run caught tests/runner/test_metrics.py next to
    tests/analytics/test_metrics.py)."""
    names = [p.name for p in (REPO / "tests").rglob("test_*.py")]
    assert sorted({n for n in names if names.count(n) > 1}) == []
