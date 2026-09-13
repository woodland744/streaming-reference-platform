"""The booking contract under the data contracts toolkit (v0.1.1, KTD77).

The toolkit comes from the vendored wheel, installed into dev by its SHA-256 (requirements-contracts.lock).
These tests check the installation, the contract against the schema it wraps, and the CI step
(scripts/contract_gate.sh): the contract and the compatible example pass, the breaking example blocks.
"""

import hashlib
import importlib.metadata
import json
import re
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from data_contracts import parser

REPO = Path(__file__).resolve().parents[2]
WHEEL = REPO / "vendor" / "data_contracts_toolkit-0.1.0-py3-none-any.whl"
LOCK = REPO / "requirements-contracts.lock"
CONTRACT = REPO / "contracts" / "booking-event.contract.yaml"
BASELINE = REPO / "contracts" / "booking-event.baseline.contract.yaml"
INDICATORS = REPO / "contracts" / "quality-indicators.yaml"
SAMPLES = REPO / "contracts" / "contract-samples"
EXAMPLES = REPO / "contracts" / "examples"


def locked_hash():
    """The SHA-256 requirements-contracts.lock pins the vendored wheel to."""
    text = LOCK.read_bytes().decode("ascii")
    found = re.findall(r"^\./vendor/(\S+) \\\n    --hash=sha256:([0-9a-f]{64})$", text, re.M)
    assert len(found) == 1, found
    assert found[0][0] == WHEEL.name
    return found[0][1]


def test_the_lock_pins_the_vendored_wheel_by_its_hash():
    assert locked_hash() == hashlib.sha256(WHEEL.read_bytes()).hexdigest()


def test_the_installed_toolkit_is_the_vendored_wheel():
    import data_contracts
    assert importlib.metadata.version("data-contracts-toolkit") == data_contracts.__version__ == "0.1.0"
    assert not Path(data_contracts.__file__).is_relative_to(REPO)
    with zipfile.ZipFile(WHEEL) as wheel:
        record = wheel.read("data_contracts_toolkit-0.1.0.dist-info/RECORD").decode("ascii")
    in_wheel = {(path, digest) for path, digest, _ in (line.split(",") for line in record.split("\n") if line)
                if path.startswith("data_contracts/")}
    installed = {(str(f), f"{f.hash.mode}={f.hash.value}")
                 for f in importlib.metadata.distribution("data-contracts-toolkit").files
                 if str(f).startswith("data_contracts/") and f.hash is not None}
    assert len(in_wheel) == 16 and installed == in_wheel  # every module and schema, byte for byte


@pytest.mark.parametrize(("change", "expected"), [(False, 0), (True, 1)], ids=["the-wheel", "a-changed-wheel"])
def test_installation_by_hash_accepts_only_the_vendored_wheel(tmp_path, change, expected):
    copy = tmp_path / "wheels" / WHEEL.name
    copy.parent.mkdir()
    shutil.copyfile(WHEEL, copy)
    if change:
        data = bytearray(copy.read_bytes())
        data[len(data) // 2] ^= 0x01
        copy.write_bytes(bytes(data))
    requirement = tmp_path / "requirement.txt"
    requirement.write_bytes(f"{copy} --hash=sha256:{locked_hash()}\n".encode())
    done = subprocess.run([sys.executable, "-m", "pip", "install", "--no-deps", "--no-index", "--no-cache-dir",
                           "--require-hashes", "--target", str(tmp_path / "target"), "-r", str(requirement)],
                          capture_output=True, timeout=300)
    assert min(done.returncode, 1) == expected, done.stderr
    if change:
        assert b"DO NOT MATCH THE HASHES" in done.stderr


def test_the_contract_wraps_the_v1_schema_value_for_value():
    schema = parser.load(REPO / "contracts" / "booking-envelope" / "v1.schema.json")[0]
    assert parser.load(CONTRACT)[0]["schema"] == schema
    assert parser.load(BASELINE)[0] == parser.load(CONTRACT)[0]  # the release state of v0.1.1


def gate(*args):
    done = subprocess.run(["bash", str(REPO / "scripts" / "contract_gate.sh"), "--indicators", str(INDICATORS),
                           *map(str, args)], capture_output=True, timeout=600)
    return done.returncode, done.stdout.decode(), done.stderr.decode()


def test_the_contract_and_its_samples_pass_the_ci_step():
    code, out, err = gate(BASELINE, CONTRACT, SAMPLES)
    assert code == 0, out + err
    assert [line for line in out.split("\n") if line.startswith("contract-gate:")] == [
        "contract-gate: validate: pass", "contract-gate: check-samples: pass", "contract-gate: compatibility: pass",
        "contract-gate: pass: all 3 steps"]


def test_the_compatible_example_passes():
    code, out, err = gate(BASELINE, EXAMPLES / "compatible" / "booking-event.contract.yaml", SAMPLES)
    assert code == 0, out + err


def test_the_breaking_example_blocks_with_required_added(tmp_path):
    breaking = EXAMPLES / "breaking" / "booking-event.contract.yaml"
    code, out, err = gate(BASELINE, breaking, SAMPLES)
    assert code == 1 and "contract-gate: compatibility: FAIL (data-contract exit 1, gate exit 1)" in err
    # the samples (old payloads) lack the newly required field, so check-samples fails as well
    assert "contract-gate: validate: pass" in out and "contract-gate: check-samples: FAIL" in err
    result = tmp_path / "result.json"
    done = subprocess.run(["data-contract", "compatibility", str(BASELINE), str(breaking), "--indicators",
                           str(INDICATORS), "--format", "json", "--output", str(result)], capture_output=True,
                          timeout=300)
    value = json.loads(result.read_bytes())
    assert (done.returncode, value["decision"]) == (1, "incompatible")
    assert [(f["path"], f["code"]) for f in value["findings"] if f["severity"] == "incompatible"] == [
        ("/channel", "required_added")]
