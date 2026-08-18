#!/usr/bin/env bash
# Scratch directories under docs/evidence/raw that a run can prove it made (CLAUDE.md: delete only
# what you provably created). `create` makes one with mktemp, writes a marker into it and holds a
# flock on the marker through the caller's fd 5 for as long as the caller lives. `reclaim` removes
# only directories named scratch.* that carry the marker and whose lock nobody holds (a run that
# died without its EXIT trap); unmarked or locked directories are left alone and listed.
#   source scripts/scratch.sh; scratch_create ROOT   -> sets $scratch, holds fd 5
#   scratch_release                                  -> closes fd 5, removes $scratch
#   bash scripts/scratch.sh reclaim ROOT
set -euo pipefail
shopt -s inherit_errexit

SCRATCH_MARKER=.srp-scratch

scratch_create() {  # scratch_create ROOT: sets scratch; the caller keeps fd 5 open
  scratch=$(mktemp -d "$1/scratch.XXXXXX")
  echo "scratch of pid $$" > "$scratch/$SCRATCH_MARKER"
  exec 5< "$scratch/$SCRATCH_MARKER"
  flock -n 5
}

scratch_release() {  # scratch_release: close fd 5, then remove this run's scratch
  # The marker must be closed first: on the NTFS workspace a file still open is removed late, and
  # the directory would not be empty yet.
  exec 5<&-
  rm -rf -- "$scratch"
}

scratch_reclaim() {  # scratch_reclaim ROOT: remove marked, unlocked leftovers
  local dir
  for dir in "$1"/scratch.*; do
    [ -d "$dir" ] || continue
    if [ ! -f "$dir/$SCRATCH_MARKER" ]; then
      echo "scratch: kept $dir (no marker: not ours)"
      continue
    fi
    if flock -n "$dir/$SCRATCH_MARKER" true; then
      rm -rf -- "$dir"
      echo "scratch: reclaimed $dir"
    else
      echo "scratch: kept $dir (its run still holds the lock)"
    fi
  done
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  case "${1:-}" in
    reclaim) scratch_reclaim "${2:?usage: scratch.sh reclaim ROOT}" ;;
    *) echo "usage: scratch.sh reclaim ROOT (or source it for scratch_create)" >&2; exit 2 ;;
  esac
fi
