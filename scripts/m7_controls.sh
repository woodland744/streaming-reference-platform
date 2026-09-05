#!/usr/bin/env bash
# M7 mutation controls (KTD70 onward): each mutation must make its guarding test fail at the
# assertion under test (scripts/controls.sh). Needs the core stack (run it through
# `make m7-controls`).
set -euo pipefail
shopt -s inherit_errexit
cd "$(dirname "$0")/.."
# shellcheck source=scripts/controls.sh
source scripts/controls.sh
controls_setup m7-controls

# KTD70: required dimension attributes
control loader-accepts-missing-attribute loader/load.py \
  '        if missing_attribute(d):' \
  '        if False:' \
  tests/db/test_dimension_attributes.py::test_a_revision_without_a_required_attribute_is_rejected_at_load \
  'assert load.append_source(conn, good + bad, []) == ['

control loader-accepts-empty-attribute loader/load.py \
  '    return any(not isinstance(attributes.get(a), str) or attributes.get(a) == ""' \
  '    return any(not isinstance(attributes.get(a), str)' \
  tests/db/test_dimension_attributes.py::test_a_revision_without_a_required_attribute_is_rejected_at_load \
  'assert load.append_source(conn, good + bad, []) == ['

control database-accepts-missing-region database/migrations/0015_dimension_attributes.sql \
  "    WHEN 'property' THEN jsonb_typeof(attributes -> 'region') = 'string' AND attributes ->> 'region' <> ''" \
  "    WHEN 'property' THEN true" \
  "tests/db/test_dimension_attributes.py::test_the_database_refuses_a_direct_insert_without_the_attribute[property-attributes0]" \
  'with pytest.raises(psycopg.errors.CheckViolation):'

[ "$failures" -eq 0 ] || { echo "m7_controls: $failures control(s) did not fail as required" >&2; exit 1; }
echo "m7_controls: passed ($out)"
