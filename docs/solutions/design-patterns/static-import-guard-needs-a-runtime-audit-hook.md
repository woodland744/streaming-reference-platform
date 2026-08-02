---
title: A static import guard cannot prove an oracle is independent; run it under a runtime audit hook too
date: 2026-10-12
category: design-patterns
module: scripts/authoring and tests/python
problem_type: design_pattern
component: testing_framework
applies_when:
  - "A test claims some code imports only an allowed set of modules, such as an oracle that must not use the implementation under test"
  - "The guard is an AST or text scan of import statements"
  - "The workspace rule to copy KW's AST guard test is being applied to a new independence or isolation claim"
symptoms:
  - "The AST import check passed for helpers that could still reach producer/, rfc8785 or jsonschema without an import statement"
root_cause: missing_validation
resolution_type: test_fix
tags: [python, audit-hook, sys-addaudithook, ast, import-guard, test-oracle, independence, negative-controls]
---

# A static import guard cannot prove an oracle is independent; run it under a runtime audit hook too

## Context

The fixture and vector authoring helpers in `scripts/authoring/` write the hand-written oracle. Their value depends on not computing anything with the code they check, so they may import only the Python standard library: not `producer/`, not `flink/`, not `rfc8785` or `jsonschema` (plan KTD43). The first guard was an AST scan of their `import` statements against `sys.stdlib_module_names` (`test_helpers_import_only_the_standard_library` in `tests/python/test_fixture_generators.py`), following the workspace habit of copying KW's AST guard tests (`CLAUDE.md`, "Line splitting").

The M2 fix-round review pointed out that the claim and the check did not match (plan KTD49). An AST scan sees import statements. It does not see:
- `__import__('rfc8785')` or `importlib.import_module('jsonschema')`;
- `sys.path.insert(...)` followed by an import that looks local;
- `exec`, `compile` or `runpy.run_path` of other code;
- a subprocess that runs the implementation and returns its answer.

Any of these would make the oracle depend on the implementation while the guard stayed green.

## Guidance

Keep the static check as the fast first pass, and prove the claim at runtime: run each helper under an audit hook that stops the process on anything outside the claim.

- `tests/python/authoring_audit.py` runs a helper under `python -I`, so there is no `PYTHONPATH`, user site or script directory on `sys.path`. It installs `sys.addaudithook` before compiling and executing the helper. The hook calls `os._exit(3)`, so a helper cannot catch the failure, on:
  - an `import` event whose top-level module is not in `sys.stdlib_module_names` or `sys.builtin_module_names`;
  - process events: `subprocess.Popen`, `os.system`, `os.exec`, `os.spawn`, `os.posix_spawn`, `os.fork`, `os.forkpty`;
  - `exec` or `compile` events, except two cases. The wrapper's own single compile and exec of the helper are allowed. So is standard-library or frozen code running standard-library, frozen or anonymous `<string>` code, which is how the import system and `namedtuple` work.
- The drift test regenerates every committed fixture through this wrapper, so the byte-equality check and the independence check run on the same execution.
- `test_the_audit_hook_stops_dynamic_escapes` plants seven escapes and requires each to be stopped with its own message: `__import__('rfc8785')`, `importlib.import_module('jsonschema')`, a `sys.path` insert then `import producer`, `exec('x = 1')`, `runpy.run_path`, `subprocess.run`, and `os.system`.

## Why This Matters

An independence check that can pass while the dependency exists is a vacuous test, the failure family the KW isolation-canary learning describes. Here it would mean an oracle quietly computing expected values with the code under test, so a bug in the implementation would also be in the expectation and every comparison would pass. Import events are raised by the interpreter for every import mechanism, which is why the hook catches what a source scan cannot. The negative controls show that each bypass is actually caught, rather than assuming it.

The hook is a guard against accidental or convenient dependence, not a sandbox. Python's audit hooks are documented as unsuitable for containing hostile code. The helpers are our own code, and this is enough to keep them honest. Copying logic by hand into a helper is still possible, which is why every expected value is typed literally and reviewed (KTD43).

## When to Apply

- Any test in this workspace that asserts what code may import or call: oracle independence, a module that must not touch the network or filesystem, a helper that must not shell out.
- Wherever the workspace rule says to copy KW's AST guard: copy it, and add a runtime audit wrapper with negative controls for the dynamic forms.
- Not for production sandboxing of untrusted code. That needs process isolation (containers, seccomp), not audit hooks.

## Examples

Checked on 2026-10-12 with the host's Python. Before (static only): a helper with `jsonschema = __import__("json" + "schema")` passed `test_helpers_import_only_the_standard_library`, because the AST holds no `import jsonschema` statement.

After: the same helper, run through `python -I tests/python/authoring_audit.py HELPER ROOT`, exits 3 with `authoring_audit: import of 'jsonschema' outside the standard library`, and the drift test fails.

## Related

- `KW/agentic-code-reviewer/docs/solutions/security-issues/eslint-isolation-canary-test-was-vacuous.md` (workspace path): isolation tests that could not fail, and negative controls.
- Workspace `CLAUDE.md`: "Line splitting" (copy KW's AST guard test) and "Generators and evidence scripts live in the repo".
- Plan KTD43 and KTD49.
