#!/usr/bin/env bash
# v0.1.1 mutation controls (KTD77, the data contracts toolkit): each mutation must make its guarding test
# fail at the assertion under test (scripts/controls.sh). Run it through `make v011-controls`.
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."
# shellcheck source=scripts/controls.sh
source scripts/controls.sh
controls_setup v011-controls
T=tests/python/test_data_contract.py

control lock-pins-another-hash requirements-contracts.lock \
  '    --hash=sha256:9abb3144b0a1e5036a147f633fbfebc5e21d432353ef32811c5da03e2bc102e8' \
  '    --hash=sha256:0abb3144b0a1e5036a147f633fbfebc5e21d432353ef32811c5da03e2bc102e8' \
  "$T::test_the_lock_pins_the_vendored_wheel_by_its_hash" \
  'assert locked_hash() == hashlib.sha256(WHEEL.read_bytes()).hexdigest()'

control contract-drifts-from-the-schema contracts/booking-event.contract.yaml \
  '    amount_minor: {type: integer, minimum: 0, maximum: 9007199254740991}' \
  '    amount_minor: {type: integer, minimum: 1, maximum: 9007199254740991}' \
  "$T::test_the_contract_wraps_the_v1_schema_value_for_value" \
  'assert parser.load(CONTRACT)[0]["schema"] == schema'

control ci-step-ignores-failed-steps scripts/contract_gate.sh \
  'if [ "$failed" -ne 0 ]; then' \
  'if false; then' \
  "$T::test_the_breaking_example_blocks_with_required_added" \
  'assert code == 1 and "contract-gate: compatibility: FAIL (data-contract exit 1, gate exit 1)" in err'

control breaking-example-not-breaking contracts/examples/breaking/booking-event.contract.yaml \
  '             customer_id, property_id, status, amount_minor, currency, channel]' \
  '             customer_id, property_id, status, amount_minor, currency]' \
  "$T::test_the_breaking_example_blocks_with_required_added" \
  'assert code == 1 and "contract-gate: compatibility: FAIL (data-contract exit 1, gate exit 1)" in err'

[ "$failures" -eq 0 ] || { echo "v011_controls: $failures control(s) did not fail as required" >&2; exit 1; }
echo "v011_controls: passed (every mutation failed its guarding test at the assertion under test)"
