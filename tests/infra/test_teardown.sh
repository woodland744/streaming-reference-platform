#!/usr/bin/env bash
# scripts/lib_teardown.sh against a shim `docker` (KTD76): a running one-off of the project is
# stopped before `down -v --remove-orphans`, and anything still labelled with the project after
# down fails the teardown. No container is touched.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }

mkdir "$work/bin"
cat > "$work/bin/docker" <<'SHIM'
#!/usr/bin/env bash
# Records each call; `ps` answers $SHIM_PS before down and nothing after, `network ls` answers
# $SHIM_NET after down.
echo "$*" >> "$SHIM_CALLS"
case "$1 $2" in
  "ps -aq") if grep -q "^compose " "$SHIM_CALLS"; then :; else printf '%s' "${SHIM_PS:-}"; fi ;;
  "network ls") if grep -q "^compose " "$SHIM_CALLS"; then printf '%s' "${SHIM_NET:-}"; fi ;;
esac
exit 0
SHIM
chmod +x "$work/bin/docker"

run_case() {  # run_case NAME PS NET: prints the teardown's status
  export SHIM_CALLS="$work/$1.calls" SHIM_PS="$2" SHIM_NET="$3"
  : > "$SHIM_CALLS"
  set +e
  ( set -e; PATH="$work/bin:$PATH"; source "$repo/scripts/lib_teardown.sh"
    teardown_project proj-x "$work/compose.yaml" "$work/$1.log" )
  echo $?
  set -e
}

status=$(run_case one-off "oneoff1" "")
stop_line=$(grep -n "^stop -t 10 oneoff1$" "$work/one-off.calls" | cut -d: -f1)
down_line=$(grep -n "^compose -f $work/compose.yaml --profile \* down -v --remove-orphans$" "$work/one-off.calls" | cut -d: -f1)
if [ "$status" = 0 ] && [ -n "$stop_line" ] && [ -n "$down_line" ] && [ "$stop_line" -lt "$down_line" ]; then
  pass "a running one-off is stopped before down, and a clean project passes"
else
  fail "one-off: status $status, stop at '${stop_line}', down at '${down_line}' ($(tr '\n' ';' < "$work/one-off.calls"))"
fi

status=$(run_case leftover "" "net1")
if [ "$status" = 1 ] && grep -q "still has containers, networks or volumes" "$work/leftover.log"; then
  pass "a network left after down fails the teardown"
else
  fail "leftover: status $status"
fi

[ "$failures" = 0 ] || exit 1
