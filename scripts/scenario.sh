#!/usr/bin/env bash
# Host-side scenario driver (KTD13). Container lifecycle steps (stopping the JobManager,
# PostgreSQL or the live job) run here; each phase's assertions run in dev through
# scripts/run_exclusive.sh. Scenarios are added from M2 on.
# Usage: bash scripts/scenario.sh SCENARIO
set -euo pipefail

scenario=${1:?usage: scenario.sh SCENARIO}

case "$scenario" in
  *)
    echo "scenario $scenario: not yet implemented" >&2
    exit 2
    ;;
esac
