#!/usr/bin/env bash
# The booking contract's CI step (v0.1.1, KTD77), from data-contracts-toolkit's examples/ci-consumer/
# contract-gate.sh as of the 0.1.0 wheel vendored here (the toolkit's KTD39, KTD40, KTD41): check a proposed
# contract change and fail closed.
# `make contract-check` runs it in dev, where the vendored wheel provides data-contract and data-contract-gate.
#
#   contract_gate.sh [--indicators MANIFEST] OLD_CONTRACT NEW_CONTRACT [SAMPLES_DIRECTORY]
#
# Runs `data-contract validate` on NEW, `check-samples` on NEW (when samples are given) and `compatibility`
# OLD -> NEW, each with --format json --output into a fresh private directory. Each step passes only when
# the command exits 0 AND `data-contract-gate` passes the result it wrote, cross-checked against that exit
# code, the step's operation and the hashes of the step's contract files (so a result of another step or of
# other files cannot pass). Every step runs (so the log shows them all); the script exits 0 only if every
# step passed.
#
# Fail-closed rules (the workspace CLAUDE.md, "Shell errexit traps"): each step runs as
# `set +e; ( set -e; ... ); rc=$?; set -e`, never inside `if`/`&&`/`||`/`!` (which turn errexit off), and no
# command substitution is used as an argument. A missing, stale or partial result cannot pass: the output
# directory is new for this run and the CLI writes atomically. The toolkit's tests/cli/test_ci_gate.py fails
# each call in turn with a shim and requires a nonzero exit every time; tests/python/test_data_contract.py
# runs this copy on the contract and the examples.
set -euo pipefail
shopt -s inherit_errexit

indicators=()
gate_indicators=()
if [ "${1:-}" = --indicators ] && [ $# -ge 2 ]; then
  indicators=(--indicators "$2")
  gate_indicators=("indicators=$2")
  shift 2
fi
if [ $# -lt 2 ] || [ $# -gt 3 ]; then
  echo "usage: contract_gate.sh [--indicators MANIFEST] OLD_CONTRACT NEW_CONTRACT [SAMPLES_DIRECTORY]" >&2
  exit 2
fi
old=$1
new=$2
samples=${3:-}

work=$(mktemp -d "${TMPDIR:-/tmp}/contract-gate.XXXXXX")
trap 'rm -rf -- "$work"' EXIT   # only the directory this run created
failed=0
steps=0

step() {  # step NAME ROLE=FILE... -- OPERATION ARGS...: run data-contract, then gate its result
  local name=$1 rc gate_rc inputs=()
  shift
  while [ "$1" != -- ]; do
    inputs+=(--input "$1")
    shift
  done
  shift
  steps=$((steps + 1))
  set +e
  ( set -e; data-contract "$@" --format json --output "$work/$name.json" > "$work/$name.stdout" )
  rc=$?
  set -e
  set +e
  ( set -e; data-contract-gate "$work/$name.json" --exit-code "$rc" --operation "$1" "${inputs[@]}" )
  gate_rc=$?
  set -e
  if [ "$rc" -eq 0 ] && [ "$gate_rc" -eq 0 ]; then
    echo "contract-gate: $name: pass"
  else
    echo "contract-gate: $name: FAIL (data-contract exit $rc, gate exit $gate_rc)" >&2
    failed=$((failed + 1))
  fi
}

step validate "contract=$new" "${gate_indicators[@]}" -- validate "$new" "${indicators[@]}"
if [ -n "$samples" ]; then
  step check-samples "contract=$new" "${gate_indicators[@]}" -- check-samples "$new" "$samples" "${indicators[@]}"
fi
step compatibility "old=$old" "new=$new" "${gate_indicators[@]}" -- \
  compatibility "$old" "$new" --direction old-producer-to-new-consumer "${indicators[@]}"

expected=2
if [ -n "$samples" ]; then
  expected=3
fi
if [ "$steps" -ne "$expected" ]; then
  echo "contract-gate: FAIL: $steps of $expected steps ran" >&2
  exit 1
fi
if [ "$failed" -ne 0 ]; then
  echo "contract-gate: FAIL: $failed of $steps steps did not pass" >&2
  exit 1
fi
echo "contract-gate: pass: all $steps steps"
