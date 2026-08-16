#!/usr/bin/env bash
# Live credential policy (KTD58): inside each runtime container, the only secret readable anywhere
# (environment or any file) is that service's own role password; never the superuser password,
# another role's password, or the migrator's per-role default pattern. The Flink services (JobManager,
# TaskManager, flink-client) are scanned from their exported files, jar entries included: they may
# hold only ingest_writer's own default. Control: the same scan in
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

# The Flink services have no Python: their files (docker export, plus bind mounts and volumes)
# and environment are streamed into a scan in the oracle service, which also opens every jar.
scan_tar=$(cat tests/infra/secret_scan_tar.py)
flink_scan() {  # flink_scan NAME CONTAINER_ID EXTRA_TAR_COMMAND: writes $work/NAME.json
  local name=$1 id=$2 extra=$3
  docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$id" > "$work/$name.env"
  {
    wc -c < "$work/secrets"; cat "$work/secrets"
    wc -c < "$work/$name.env"; cat "$work/$name.env"
    docker export "$id"
    [ -z "$extra" ] || bash -c "$extra"
  } > "$work/$name.stream"
  bash scripts/run_exclusive.sh --starts oracle "secret-scan-$name" -- \
    docker compose run --rm --no-deps -T oracle python -I -c "$scan_tar" < "$work/$name.stream" > "$work/$name.out" 2>&1
  rm -f "$work/$name.stream"
  report=$(ls -t docs/evidence/raw/secret-scan-"$name"-*.log | sed -n 1p)
  sed -n 's/^\({.*}\)$/\1/p' "$report" | sed -n 1p > "$work/$name.json"
}
labels_of() { { grep -o '"[a-z_-]*": \[' "$1" || true; } | tr -d '":[ ' | { grep -vx scan_errors || true; } | sort | tr '\n' ' '; }
errors_of() { sed -n 's/.*"error_count": \([0-9]*\).*/\1/p' "$1"; }

for service in flink-jobmanager flink-taskmanager; do
  id=$(docker compose ps -q "$service")
  [ -n "$id" ] || { fail "$service is not running"; continue; }
  flink_scan "$service" "$id" "docker exec $id tar -C /opt/flink/checkpoints -cf - ."
  got=$(labels_of "$work/$service.json")
  files=$(sed -n 's/.*"scanned_files": \([0-9]*\).*/\1/p' "$work/$service.json")
  entries=$(sed -n 's/.*"scanned_zip_entries": \([0-9]*\).*/\1/p' "$work/$service.json")
  if [ "$(errors_of "$work/$service.json")" != 0 ]; then
    fail "$service: the scan could not read everything: $(cat "$work/$service.json")"
  elif [ "${files:-0}" -lt 1000 ] || [ "${entries:-0}" -lt 1000 ]; then
    fail "$service: only ${files:-0} files and ${entries:-0} jar entries were scanned"
  elif [ -z "$got" ] || [ "$got" = "ingest_writer " ]; then
    pass "$service holds at most ingest_writer's own default ('${got}'; $files files, $entries jar entries scanned)"
  else fail "$service holds '$got' ($(cat "$work/$service.json"))"; fi
done
# flink-client is a tools service: create one (it is removed below, by its Id), with the job jar
# directory it mounts appended as opt/job/.
client=$(docker compose run -d --no-deps --entrypoint sleep flink-client 300)
flink_scan flink-client "$client" "tar -C '$repo/flink/target' --transform 's,^\./,opt/job/,' -cf - ."
docker rm -f "$client" > /dev/null
got=$(labels_of "$work/flink-client.json")
if [ "$got" = "ingest_writer " ] && grep -q '\.jar!dc/srp/job/JobConfig\.class' "$work/flink-client.json" \
   && [ "$(errors_of "$work/flink-client.json")" = 0 ]; then
  pass "flink-client holds only ingest_writer's own default, found inside the job jar too"
else fail "flink-client holds '$got' ($(cat "$work/flink-client.json"))"; fi

# Controls for the archive scan, on archives built in the oracle image around a planted secret
# (stdin only): found two jars deep; a corrupt archive and nesting past the bound are errors.
planted=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
builder='import io, sys, tarfile, zipfile
secret = sys.stdin.buffer.read().strip()
def zipped(name, data):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(name, data)
    return out.getvalue()
kind = sys.argv[1]
if kind == "nested":
    member, data = "app/outer.jar", zipped("lib/inner.jar", zipped("secret.txt", b"x" + secret + b"y"))
elif kind == "corrupt":
    member, data = "app/bad.jar", b"PK\x03\x04" + b"\x00" * 64
else:
    data = b"x" + secret + b"y"
    for level in range(6):
        data = zipped(f"level{level}.jar", data)
    member = "app/deep.jar"
with tarfile.open(fileobj=sys.stdout.buffer, mode="w|") as tar:
    info = tarfile.TarInfo(member)
    info.size = len(data)
    tar.addfile(info, io.BytesIO(data))'
printf 'planted\t%s\n' "$planted" > "$work/planted-secrets"
for kind in nested corrupt deep; do
  printf '%s\n' "$planted" | docker compose run --rm --no-deps -T oracle python -I -c "$builder" "$kind" \
    > "$work/$kind.tar" 2> "$work/$kind.build.log"
  {
    wc -c < "$work/planted-secrets"; cat "$work/planted-secrets"
    echo 0
    cat "$work/$kind.tar"
  } > "$work/$kind.stream"
  set +e
  docker compose run --rm --no-deps -T oracle python -I -c "$scan_tar" < "$work/$kind.stream" > "$work/$kind.out" 2>&1
  scan_status=$?
  set -e
  sed -n 's/^\({.*}\)$/\1/p' "$work/$kind.out" | sed -n 1p > "$work/$kind.json"
done
if [ "$(errors_of "$work/nested.json")" = 0 ] && grep -q '"planted": \["/app/outer.jar!lib/inner.jar!secret.txt"' "$work/nested.json"; then
  pass "control: a secret two archives deep is found, at outer.jar!lib/inner.jar!secret.txt"
else fail "control: the nested secret was not found: $(cat "$work/nested.json")"; fi
if [ "$(errors_of "$work/corrupt.json")" != 0 ] && grep -q 'bad.jar: unreadable archive' "$work/corrupt.json"; then
  pass "control: a corrupt archive fails the scan"
else fail "control: a corrupt archive did not fail the scan: $(cat "$work/corrupt.json")"; fi
if grep -q 'archives nested deeper than 4' "$work/deep.json"; then
  pass "control: nesting past the bound fails the scan"
else fail "control: nesting past the bound was not reported: $(cat "$work/deep.json")"; fi

[ "$failures" -eq 0 ] || { echo "test_runtime_secrets: $failures failure(s)" >&2; exit 1; }
echo "test_runtime_secrets: passed"
