"""Run one authoring helper under an audit hook (KTD43): python -I authoring_audit.py HELPER ROOT.

The static AST check in test_fixture_generators.py misses dynamic imports and code execution
(`__import__`, `importlib.import_module`, `exec`, `runpy`, subprocesses, sys.path tricks). This
wrapper runs the helper with -I (no PYTHONPATH, user site or script directory on sys.path) and an
audit hook that stops the process at once, exit 3, on:
- an import of any module outside the standard library (sys.stdlib_module_names) and the
  built-in modules;
- subprocess.Popen, os.system, os.exec*, os.spawn*, os.posix_spawn or os.fork;
- `exec` or `compile`, except the one compile and exec of the helper itself and standard-library
  or frozen code running standard-library, frozen or anonymous `<string>` code (the import
  system loading a module, namedtuple building a class). runpy running another file names that
  file, so it is stopped; so is a helper's own exec of a string.
"""

import os
import sys
import sysconfig

ALLOWED = set(sys.stdlib_module_names) | set(sys.builtin_module_names)
PROCESS_EVENTS = {"subprocess.Popen", "os.system", "os.exec", "os.spawn", "os.posix_spawn", "os.fork",
                  "os.forkpty"}
STDLIB_DIRS = tuple({sysconfig.get_paths()[k] for k in ("stdlib", "platstdlib")})
state = {"helper": None, "own": {"exec": 1, "compile": 1}}


def code_filename(event, args):
    if event == "exec":
        return getattr(args[0], "co_filename", None)
    return str(args[1]) if len(args) > 1 else None  # compile(source, filename)


def violation(message):
    sys.stderr.write(f"authoring_audit: {message}\n")
    sys.stderr.flush()
    os._exit(3)


def hook(event, args):
    if event == "import":
        top = str(args[0]).split(".")[0]
        if top not in ALLOWED:
            violation(f"import of {args[0]!r} outside the standard library")
    elif event in PROCESS_EVENTS:
        violation(f"{event} is not allowed")
    elif event in ("exec", "compile"):
        caller = sys._getframe(1).f_code.co_filename  # who called the exec or compile builtin
        filename = code_filename(event, args) or ""
        stdlib = (STDLIB_DIRS + ("<frozen ",))
        if caller.startswith(stdlib) and (filename.startswith(stdlib) or filename == "<string>"):
            return  # the import system, or standard library building code of its own
        if caller == __file__ and filename == state["helper"] and state["own"][event] > 0:
            state["own"][event] -= 1
            return
        violation(f"{event} of {filename!r} called from {caller!r} is not allowed")


def main():
    helper, root = sys.argv[1], sys.argv[2]
    with open(helper, "rb") as f:
        source = f.read()
    sys.argv = [helper, root]
    state["helper"] = helper
    sys.addaudithook(hook)
    code = compile(source, helper, "exec")
    exec(code, {"__name__": "__main__", "__file__": helper})


if __name__ == "__main__":
    main()
