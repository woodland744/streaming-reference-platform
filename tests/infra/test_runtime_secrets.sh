#!/usr/bin/env bash
# Live credential policy (KTD58): inside each runtime container, the only secret readable anywhere
# (environment or any file) is that service's own role password; never the superuser password,
# another role's password, or the migrator's per-role default pattern. Control: the same scan in
# dev, which mounts the repo, finds the superuser password, other roles and the pattern, so the
# scan can find what it looks for. Secrets go to the scan on stdin only.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
umask 077

config=$(docker compose --profile '*' config --format json)
superuser=$(printf '%s\n' "$config" | sed -n 's/^ *"POSTGRES_PASSWORD": "\(.*\)",\{0,1\}$/\1/p' | sed -n 1p)
[ -n "$superuser" ] || { echo "FAIL: no POSTGRES_PASSWORD in the rendered config" >&2; exit 1; }
{
  printf 'superuser\t%s\n' "$superuser"
  for role in ingest_writer loader warehouse_runner dashboard_reader observer; do
    var="SRP_${role^^}_PASSWORD"
    printf '%s\t%s\n' "$role" "${!var:-$role-local}"
  done
  printf 'role-default-pattern\t%s\n' '{role}-local'
} > "$work/secrets"
scan=$(cat tests/infra/secret_scan.py)

check() {  # check SERVICE EXPECTED_LABELS...: the labels the scan finds must be exactly these
  local service=$1
  shift
  local want got
  want=""
  [ $# -eq 0 ] || want=$(printf '%s\n' "$@" | sort | tr '\n' ' ')
  bash scripts/run_exclusive.sh --starts "$service" "secret-scan-$service" -- \
    docker compose run --rm --no-deps -T "$service" python -I -c "$scan" < "$work/secrets" > "$work/$service.out" 2>&1
  report=$(ls -t docs/evidence/raw/secret-scan-"$service"-*.log | sed -n 1p)
  got=$(sed -n 's/^\({.*}\)$/\1/p' "$report" | sed -n 1p | { grep -o '"[a-z_-]*": \[' || true; } \
        | tr -d '":[ ' | sort | tr '\n' ' ')
  if [ "$got" = "$want" ]; then pass "$service holds exactly: ${want:-nothing}"
  else fail "$service holds '$got', expected '$want' (report $report)"; fi
}

check producer observer
check warehouse-runner warehouse_runner
check dashboard dashboard_reader
check probe
# control: the producer as it was before KTD58 (the repo mounted read-only) fails the policy
bash scripts/run_exclusive.sh --starts producer "secret-scan-repomount-producer" -- \
  docker compose run --rm --no-deps -T -v "$repo:/repo:ro" producer python -I -c "$scan" < "$work/secrets" \
  > "$work/producer-repo.out" 2>&1
report=$(ls -t docs/evidence/raw/secret-scan-repomount-producer-*.log | sed -n 1p)
line=$(sed -n 's/^\({.*}\)$/\1/p' "$report" | sed -n 1p)
[[ "$line" == *'"superuser": ['* && "$line" == *'"role-default-pattern": ['* ]] \
  && pass "control: the producer with the repo mounted holds the superuser password and the role defaults" \
  || fail "control: the repo-mounted producer scan missed them: $line"
# control: dev mounts the repo, so the scan must find what the runtime services are kept from
bash scripts/run_exclusive.sh "secret-scan-dev" -- \
  docker compose run --rm --no-deps -T dev python -I -c "$scan" < "$work/secrets" > "$work/dev.out" 2>&1
report=$(ls -t docs/evidence/raw/secret-scan-dev-*.log | sed -n 1p)
line=$(sed -n 's/^\({.*}\)$/\1/p' "$report" | sed -n 1p)
for label in superuser ingest_writer warehouse_runner role-default-pattern; do
  [[ "$line" == *"\"$label\": ["* ]] && pass "control: the scan finds $label in dev" \
    || fail "control: the scan did not find $label in dev: $line"
done

[ "$failures" -eq 0 ] || { echo "test_runtime_secrets: $failures failure(s)" >&2; exit 1; }
echo "test_runtime_secrets: passed"
