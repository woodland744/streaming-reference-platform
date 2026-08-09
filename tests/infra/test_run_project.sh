#!/usr/bin/env bash
# Run-scoped compose projects (KTD56). Live part: with this run's core stack up (project A), a
# second run project B starts postgres; tearing B down removes B's container, network and
# volume and leaves every A container (same Id and StartedAt, still running) and volume as it
# was. run_project.sh also refuses to tear down the interactive project or a foreign name.
# Stub part: a run whose make fails still tears down exactly its own project, and only that.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
cd "$repo"
export UID GID="${GID:-$(id -g)}"
a=${COMPOSE_PROJECT_NAME:-dc-streaming-reference-platform}
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }
work=$(mktemp -d)
b="dc-streaming-reference-platform-run-negctl-$(date -u +%Y%m%dt%H%M%Sz)-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
cleanup() {
  bash scripts/run_project.sh down "$b" > /dev/null 2>&1 || true  # only B, which this test made
  rm -rf "$work"
}
trap cleanup EXIT

state() {  # state PROJECT: sorted "id started running" of its containers, then its volumes
  local ids
  ids=$(docker ps -aq --no-trunc --filter "label=com.docker.compose.project=$1")
  if [ -n "$ids" ]; then
    # shellcheck disable=SC2086
    docker inspect -f '{{.Id}} {{.State.StartedAt}} {{.State.Running}}' $ids | sort
  fi
  docker volume ls -q --filter "label=com.docker.compose.project=$1" | sort
}

before=$(state "$a")
[ -n "$before" ] || { echo "FAIL: project $a has nothing running; run under make test-host" >&2; exit 1; }

# B: one postgres, admitted by the preflight like any start.
COMPOSE_PROJECT_NAME=$b bash scripts/run_exclusive.sh --starts postgres run-project-selftest -- \
  docker compose -p "$b" --profile core up -d --wait --wait-timeout 120 postgres > "$work/b-up.log" 2>&1 \
  || { cat "$work/b-up.log" >&2; echo "FAIL: could not start project $b" >&2; exit 1; }
b_state=$(state "$b")
grep -q "true$" <<< "$b_state" && grep -q "_postgres-data$" <<< "$b_state" \
  && pass "project $b runs postgres with its own volume" || fail "project $b did not start as expected: $b_state"

set +e
bash scripts/run_project.sh down "$b" > "$work/down-b.log" 2>&1
down_b=$?
set -e
[ "$down_b" -eq 0 ] && pass "project $b torn down" || fail "tearing down $b failed: $(cat "$work/down-b.log")"
[ -z "$(state "$b")" ] && pass "nothing of $b is left" || fail "left of $b: $(state "$b")"
after=$(state "$a")
[ "$after" = "$before" ] && pass "every container and volume of $a is unchanged" \
  || fail "$a changed: before: $before; after: $after"

# Stub part (docker is a shim that only logs, so a broken refusal could not remove anything).
mkdir -p "$work/bin"
cat > "$work/bin/docker" <<'SHIM'
#!/usr/bin/env bash
echo "docker $*" >> "$SHIM_LOG"
exit 0
SHIM
chmod +x "$work/bin/docker"
for name in dc-streaming-reference-platform some-other-project "$a-x" \
            "dc-streaming-reference-platform-run-ci-20260101t000000z-abcdef extra"; do
  : > "$work/refuse.log"
  set +e
  SHIM_LOG="$work/refuse.log" PATH="$work/bin:$PATH" bash scripts/run_project.sh down "$name" > /dev/null 2>&1
  refused=$?
  set -e
  if [ "$refused" -eq 2 ] && [ ! -s "$work/refuse.log" ]; then pass "down refuses '$name' before any docker call"
  else fail "down did not refuse '$name' (exit $refused): $(cat "$work/refuse.log")"; fi
done
# Stub part: make fails inside the run; the teardown still runs, for its own project only.
set +e
SHIM_LOG="$work/shim.log" PATH="$work/bin:$PATH" bash scripts/run_project.sh stub no-such-target > "$work/stub.log" 2>&1
stub_status=$?
set -e
project=$(sed -n 's/^run_project: \(dc-[a-z0-9-]*\)$/\1/p' "$work/stub.log")
downs=$(grep -c " down " "$work/shim.log" || true)
if [ "$stub_status" -ne 0 ] && [[ "$project" =~ ^dc-streaming-reference-platform-run-stub- ]] && [ "$downs" -eq 1 ] \
   && grep -q -- "-p $project --profile \* down -v" "$work/shim.log"; then
  pass "a failing run still tears down exactly its own project ($project)"
else
  fail "stub run: exit $stub_status, project '$project', downs $downs: $(cat "$work/shim.log")"
fi

[ "$failures" -eq 0 ] || { echo "test_run_project: $failures failure(s)" >&2; exit 1; }
echo "test_run_project: passed"
