---
title: An oracle isolation walk that looks for forbidden directory names is defeated by mounting the code under another name
date: 2026-10-12
category: security-issues
module: oracle/check.py and the oracle compose service
problem_type: security_issue
component: testing_framework
symptoms:
  - "The first oracle walk passed if no directory was named producer, loader, database, flink, dbt, warehouse-runner or workspace"
  - "producer/ mounted at /oracle/committed/fixtures-extra or database/ mounted at /usr/local/share/misc-data would have passed it"
  - "producer/ mounted inside a generated fixture tree passed a rule that only checked which top-level mounts /oracle held"
root_cause: missing_validation
resolution_type: code_fix
severity: high
tags: [oracle, test-isolation, docker-mounts, filesystem-walk, content-hash, allowlist, negative-controls]
---

# An oracle isolation walk that looks for forbidden directory names is defeated by mounting the code under another name

## Problem

The workspace rule says an oracle generator must run where the implementation is not present, proven by a filesystem walk (`CLAUDE.md`, "Generators and evidence scripts live in the repo"). DC's first version (KTD57, commit `3cf6284`) ran `oracle/check.py` in its own `oracle` image and walked the filesystem. It passed when three things held: no directory had a forbidden name, no third-party package was installed, and `/oracle` held exactly its four expected mounts. Each of those is a property of names. The implementation is code, and code can be mounted under any name.

## Symptoms

The controls added in the next two rounds show the gaps (`docs/evidence/m4.md`; `tests/infra/test_oracle_isolation.sh`):
- `producer/` mounted at `/oracle/committed/fixtures-extra` is not named `producer`, so a name rule does not see it.
- `database/` mounted at `/usr/local/share/misc-data` is outside `/oracle` and innocently named.
- `producer/` mounted at `/oracle/committed/scenarios/lib` sits inside an expected mount, so a top-level mount count does not see it.

## What Didn't Work

- **Denying names.** It catches the obvious mount and nothing else, the same denylist failure the compose-checks learning describes for service keys.
- **Counting mounts.** A nested mount inside an allowed one leaves the top-level set unchanged.
- **The audit hook alone.** The helpers also run under the import and exec audit hook (KTD49), but `CLAUDE.md` records that both audit hooks and AST checks have been bypassed. The walk is the first layer, not the hook.

## Solution

`oracle/check.py` (`walk`, `oracle_file_problem`, `image_manifest`) now judges every file by content (KTD57):
- **Outside `/oracle`:** every file must match the image's own manifest by path and SHA-256. The image build writes that manifest to `/opt/oracle-image.sha256`. Docker's runtime files (hosts, hostname, resolv.conf, docker-init, .dockerenv) are the only exceptions, and the 14 root-only image files are checked by path.
- **Under `/oracle`:** every file must be one of the expected kinds, in its expected place:
  - the two oracle scripts and the audit hook, standard library only;
  - `author_*.py` and the helpers' README;
  - JSON in the committed generated trees, plus `currencies.json`.
  Anything else fails, so a `.py` in a fixture tree fails with "committed file that is not JSON".
- The name and package rules stay as a second layer.
- A `check_compose` rule (`oracle_mounts`) pins the service's mounts exactly, read-only included. A rendered negative control mounts `producer/` under an innocent name.

The CI walk at `08cdd61` checked 4,459 files by content with no problems (`docs/evidence/m4.md`, "rev-dc rules-round findings").

## Why This Works

What the oracle must not see is the implementation's bytes, so the check has to be about bytes. A manifest written at image build time describes everything the oracle image legitimately contains. Any other file, under any name or path, is either a known runtime file or a failure. Inside `/oracle` the allowlist is narrow enough to state by kind and location, so nothing executable can arrive disguised as a fixture.

## Prevention

- An isolation proof must allowlist content: the image manifest plus an exact set of expected files. Forbidden names are a secondary check only.
- Every way of getting code into the container needs its own control: a renamed mount, a mount outside the checked root, and a mount nested inside an allowed one. Pin the compose mounts as well, so the rendered config and the running walk agree.
- Residual risk (KTD57): the same author wrote the hand-typed expectations and the independent replay's rules, so a rule misread the same way in both is not caught. Only review against the requirement covers that.
- The workspace `CLAUDE.md` rule now requires the walk to allowlist files by content and the compose check to pin the oracle's mounts. This doc records the DC specifics: the image manifest, the `/oracle` kind-and-place allowlist, and the three placement controls.

## Related Issues

- `docs/solutions/design-patterns/static-import-guard-needs-a-runtime-audit-hook.md`: the audit-hook layer, now explicitly second.
- `docs/solutions/workflow-issues/compose-checks-must-judge-the-running-stack-in-total.md`: allowlist, not denylist, for compose keys.
- Plan KTD57.
