---
title: On the NTFS workspace mount, rm -rf of a directory just written can fail with "Directory not empty"
date: 2026-10-12
category: runtime-errors
module: scripts/scratch.sh
problem_type: runtime_error
component: development_workflow
symptoms:
  - "Removing a run's scratch directory failed once with: Directory not empty"
  - "The directory held the run's marker file, still open as the flock descriptor (fd 5), and files deleted moments earlier"
root_cause: async_timing
resolution_type: code_fix
severity: low
tags: [ntfs, filesystem, rm-rf, flock, scratch-directories, cleanup, workspace-mount]
---

# On the NTFS workspace mount, rm -rf of a directory just written can fail with "Directory not empty"

## Problem

`scripts/scratch.sh` creates per-run scratch directories under the repo. Each holds a marker file, and the run keeps the marker `flock`-ed on fd 5 for its lifetime, so a reclaimer can tell live directories from leftovers (KTD60, following the workspace rule "Delete only what you provably created"). During the M5 review round, removing a scratch directory at the end of a run failed once with `Directory not empty` (`docs/evidence/m5.md`, "Should-fix items", item 8). The workspace lives on an NTFS mount. There, a file that is still open, or was only just unlinked, can disappear later than POSIX semantics promise, so `rm -rf` reaches the parent `rmdir` while an entry is still listed.

## Symptoms

- An intermittent `rm: cannot remove '…/scratch.XXXX': Directory not empty` at the end of an otherwise successful run.
- The same code passes on ext4 and in pytest's `tmp_path`, which is not on the NTFS mount (workspace `CLAUDE.md`, "NTFS mount").

## What Didn't Work

- **Removing while still holding the lock.** The marker was open on fd 5 when `rm -rf` ran. On this mount the open file was not gone by the time the directory was removed.
- **Closing the lock first, on its own** (commit `0428668`). It fixed the open-file case, but files unlinked a moment earlier could still be pending when `rm -rf` reached the directory.

## Solution

`scripts/scratch.sh` (commit `4cc643e`):
- `scratch_release` closes the lock descriptor first (`exec 5<&-`), then removes the directory through `scratch_remove`.
- `scratch_remove DIR` runs `rm -rf` with a bounded retry: up to 20 tries, 0.5 s apart, about 10 s in total. The last attempt runs without suppressing errors, so a directory that really cannot be removed still fails loudly.
- `scratch_reclaim` uses the same `scratch_remove` for marked, unlocked leftovers.
- `tests/infra/test_scratch.sh` runs on the repo's own mount, not in `tmp_path`, and waits for its lock-holder process to exit before checking removal.

## Why This Works

The failure is a short delay between unlink and the directory entry going away, not a permanent condition. Closing the file removes the open-file case. A short, bounded retry absorbs the delay without hiding a real failure, because the final attempt reports its error. Running the test on the mount where the scripts run is the only way the test sees the behaviour at all.

## Prevention

- On this workspace, any cleanup of a directory just written (scratch dirs, staging dirs, evidence temp dirs) should:
  - close every descriptor into the directory first;
  - retry `rm -rf` for a bounded time;
  - fail loudly on the last try.
- Never retry without a bound, and never treat a failed removal as success. A leftover directory has to stay visible to the marker-based reclaimer.
- Tests of filesystem behaviour belong under the repo, on the mount, as `CLAUDE.md` already says for the exec bit.
- A candidate addition to the workspace `CLAUDE.md` "NTFS mount" rule: unlinks and closes can settle late, so close descriptors before removing a directory, and retry its removal briefly.

## Related Issues

- Workspace `CLAUDE.md`, "NTFS mount" and "Delete only what you provably created".
- `KW/agentic-code-reviewer/docs/solutions/build-errors/ntfs-mount-hides-missing-exec-bit.md` (workspace path): the other NTFS mount behaviour seen here.
