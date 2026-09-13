#!/usr/bin/env bash
# Mutation checks for the errexit trap (KTD55): a failing inner command must fail its step, at
# that step, instead of being swallowed. bash ignores set -e inside a function called from if,
# &&, || or !, and never checks a command substitution used as an argument. Each case runs a
# copy of the script in a temporary directory with docker (and git) replaced by a shim that
# fails one chosen call and logs every call; no container is touched.
#   ERREXIT_SOURCE=DIR takes the scripts and Makefile from DIR instead of the repo, so the same
#   checks can be shown to fail on an unfixed copy.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
src=${ERREXIT_SOURCE:-$repo}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }

# The shim: logs "docker ARGS" or "git ARGS", exits 1 when the call matches SHIM_FAIL (an ERE),
# fakes a JobID for flink run, a hash for git rev-parse and a jar line for docker run.
mkdir -p "$work/bin"
cat > "$work/bin/shim" <<'EOF'
#!/usr/bin/env bash
tool=$(basename "$0")
echo "$tool $*" >> "$SHIM_LOG"
if [[ "$tool $*" =~ $SHIM_FAIL ]]; then exit 1; fi
case "$tool $*" in
  *"flink run"*) echo "Job has been submitted with JobID 0123456789abcdef0123456789abcdef" ;;
  "git rev-parse"*|*" rev-parse HEAD") echo 0123456789abcdef0123456789abcdef01234567 ;;
  "docker run"*) echo "0000  a.jar" ;;
esac
exit 0
EOF
chmod +x "$work/bin/shim"
ln -s shim "$work/bin/docker"
ln -s shim "$work/bin/git"

# run CASE FAIL_PATTERN CMD...: runs CMD under the shim; sets status, log and output.
run() {
  local name=$1 pattern=$2
  shift 2
  log="$work/$name.calls"
  : > "$log"
  set +e
  output=$(SHIM_LOG="$log" SHIM_FAIL="$pattern" PATH="$work/bin:$PATH" "$@" 2>&1)
  status=$?
  set -e
}

copy() {  # copy CASE FILE...: a scratch repo holding these files from the source
  local root="$work/$1" f
  shift
  for f in "$@"; do
    mkdir -p "$root/$(dirname "$f")"
    cp "$src/$f" "$root/$f"
  done
  echo "$root"
}

# 1. scenario.sh: a failing job-args step stops the run before any job is submitted.
root=$(copy scenario scripts/scenario.sh scenarios/config/default.json)
run scenario 'recovery_steps\.py job-args' bash "$root/scripts/scenario.sh" duplicate
if [ "$status" -ne 0 ] && ! grep -q "flink run" "$log"; then pass "scenario.sh stops at a failing job-args step"
else fail "scenario.sh went on after job-args failed (exit $status): $(grep -c 'flink run' "$log") submit(s)"; fi
run scenario-control 'never-matches' bash "$root/scripts/scenario.sh" duplicate
if grep -q "flink run" "$log"; then pass "control: scenario.sh submits when job-args succeeds"
else fail "control: scenario.sh never submitted: $output"; fi

# 2. stack_baseline.sh: a failing docker ps fails pre-action at that call, not as "not running".
root=$(copy baseline scripts/stack_baseline.sh)
mkdir -p "$root/docs/evidence/raw"
run baseline '^docker ps' bash "$root/scripts/stack_baseline.sh" pre-action kafka "$work/pre.txt"
if [ "$status" -ne 0 ] && [[ "$output" != *"is not running"* ]]; then pass "stack_baseline.sh fails at a failing docker ps"
else fail "stack_baseline.sh hid a failing docker ps (exit $status): $output"; fi

# 3. docker_facts.sh: a failing git status fails the facts instead of recording a clean tree.
root=$(copy facts scripts/docker_facts.sh)
run facts '^git .*status' bash "$root/scripts/docker_facts.sh" "$work/facts-out"
if [ "$status" -ne 0 ] && [ ! -s "$work/facts-out/host.json" ]; then pass "docker_facts.sh fails on a failing git status"
else fail "docker_facts.sh recorded facts after git status failed (exit $status)"; fi
rm -rf "$work/facts-out"
run facts-control 'never-matches' bash "$root/scripts/docker_facts.sh" "$work/facts-out"
if [ "$status" -eq 0 ] && grep -q '"git_dirty": false' "$work/facts-out/host.json"; then pass "control: docker_facts.sh succeeds"
else fail "control: docker_facts.sh failed (exit $status): $output"; fi

# 4. check_job_lib.sh: a failing hash of the base image fails at that call, not as "differs".
root=$(copy joblib scripts/check_job_lib.sh Dockerfile)
mkdir -p "$root/flink/target/lib"
: > "$root/flink/target/lib/a.jar"
run joblib '^docker run .* flink:' bash "$root/scripts/check_job_lib.sh"
if [ "$status" -ne 0 ] && [[ "$output" != *differs* ]]; then pass "check_job_lib.sh fails at a failing base-image hash"
else fail "check_job_lib.sh hid a failing base-image hash (exit $status): $output"; fi

# 5. Makefile: a failing service listing stops the recipe before run_exclusive or stop runs.
mkdir -p "$work/make"
run make-up 'config --services' make -s -C "$work/make" -f "$src/Makefile" up-core EXCLUSIVE='echo EXCLUSIVE-RAN'
if [ "$status" -ne 0 ] && [[ "$output" != *EXCLUSIVE-RAN* ]]; then pass "make up-core stops at a failing service listing"
else fail "make up-core went on after the service listing failed (exit $status): $output"; fi
run make-stop 'config --services' make -s -C "$work/make" -f "$src/Makefile" stop-extras
if [ "$status" -ne 0 ] && ! grep -q ' stop' "$log"; then pass "make stop-extras stops at a failing service listing"
else fail "make stop-extras ran stop after the service listing failed (exit $status)"; fi
run make-control 'never-matches' make -s -C "$work/make" -f "$src/Makefile" up-core EXCLUSIVE='echo EXCLUSIVE-RAN'
if [ "$status" -eq 0 ] && [[ "$output" == *EXCLUSIVE-RAN* ]]; then pass "control: make up-core runs when the listing succeeds"
else fail "control: make up-core failed (exit $status): $output"; fi

[ "$failures" -eq 0 ] || { echo "test_errexit: $failures failure(s)" >&2; exit 1; }
echo "test_errexit: passed"
