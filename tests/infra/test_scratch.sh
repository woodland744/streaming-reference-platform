#!/usr/bin/env bash
# scripts/scratch.sh: reclaim removes only marked scratch directories whose lock is free; an
# unmarked directory and a marked one whose run still holds the lock are kept; scratch_release
# leaves nothing. Works in a mktemp root under docs/evidence/raw, on the repo's own (NTFS) mount,
# where a file still open is removed late.
set -euo pipefail
shopt -s inherit_errexit

repo=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$repo/docs/evidence/raw"   # gitignored: absent in a fresh clone
root=$(mktemp -d "$repo/docs/evidence/raw/scratch-test.XXXXXX")
holder=""
# the lock holder must be gone (and its file closed) before the removal, on NTFS
# shellcheck source=scripts/scratch.sh
source "$repo/scripts/scratch.sh"
trap '[ -z "$holder" ] || { kill "$holder" 2> /dev/null; wait "$holder" 2> /dev/null || true; }; scratch_remove "$root"' EXIT
failures=0
fail() { echo "FAIL: $*" >&2; failures=$((failures + 1)); }
pass() { echo "ok: $*"; }

mkdir "$root/scratch.unmarked" "$root/scratch.dead" "$root/scratch.alive" "$root/other"
echo "scratch of pid 1" > "$root/scratch.dead/.srp-scratch"
: > "$root/scratch.dead/.srp-scratch.lock"
echo "scratch of pid 2" > "$root/scratch.alive/.srp-scratch"
# one process holds the lock and the open file, so killing it releases both
bash -c 'exec 6> "$1"; flock 6; exec sleep 60' _ "$root/scratch.alive/.srp-scratch.lock" &
holder=$!
for _ in $(seq 50); do flock -n "$root/scratch.alive/.srp-scratch.lock" true || break; sleep 0.1; done
out=$(bash "$repo/scripts/scratch.sh" reclaim "$root")
[ ! -e "$root/scratch.dead" ] && pass "a marked scratch with a free lock is reclaimed" || fail "dead scratch kept: $out"
[ -d "$root/scratch.alive" ] && pass "a marked scratch whose run holds the lock is kept" || fail "live scratch removed"
[ -d "$root/scratch.unmarked" ] && [ -d "$root/other" ] && pass "unmarked directories are kept" || fail "unmarked removed"

# scratch_create marks and locks its directory for the caller's lifetime
created=$(bash -c "source '$repo/scripts/scratch.sh'; scratch_create '$root'; echo \"\$scratch\"; flock -n \"\$scratch/.srp-scratch.lock\" true && echo unlocked || echo locked")
dir=$(sed -n 1p <<< "$created")
[ "$(sed -n 2p <<< "$created")" = locked ] && [ -f "$dir/.srp-scratch" ] && pass "scratch_create marks and locks its directory" \
  || fail "scratch_create: $created"

# A reclaim while scratch_create is between its lock and its marker (held open by the test pause)
# must keep the directory: lock first, marker second leaves no marked-and-unlocked moment.
racing="$root/race"
mkdir "$racing"
SRP_SCRATCH_TEST_PAUSE=3 bash -c "source '$repo/scripts/scratch.sh'; scratch_create '$racing'; sleep 3" &
creator=$!
for _ in $(seq 50); do [ -n "$(ls -d "$racing"/scratch.* 2> /dev/null)" ] && break; sleep 0.1; done
sleep 1
bash "$repo/scripts/scratch.sh" reclaim "$racing" > /dev/null
mid=$(ls -d "$racing"/scratch.* 2> /dev/null | wc -l)
sleep 3   # the marker is written now, with the lock still held
bash "$repo/scripts/scratch.sh" reclaim "$racing" > /dev/null
after=$(ls -d "$racing"/scratch.* 2> /dev/null | wc -l)
wait "$creator" || true
[ "$mid" -eq 1 ] && [ "$after" -eq 1 ] && pass "a reclaim during scratch_create keeps the directory" \
  || fail "a reclaim during scratch_create removed it (during the window: $mid, after the marker: $after)"

# scratch_release closes the lock and removes the directory, leaving nothing behind
released=$(bash -c "source '$repo/scripts/scratch.sh'; scratch_create '$root'; echo \"\$scratch\"; scratch_release")
[ -n "$released" ] && [ ! -e "$released" ] && pass "scratch_release removes its scratch" || fail "scratch_release left $released"

[ "$failures" -eq 0 ] || { echo "test_scratch: $failures failure(s)" >&2; exit 1; }
echo "test_scratch: passed"
