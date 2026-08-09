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
  file, so it is stopped; so is a helper's own exec of a string. Third-party code is not
  standard library even though site-packages sits inside its directory (KTD50).
- marshal.load / marshal.loads, code.__new__ and ctypes events, unless the frozen import system
  or the standard library itself is the caller (loading .pyc files);
- opening any file under site-packages (purelib, platlib) or the repo's producer/, flink/ or
  database/ directories, whoever opens it: reading the code under test, or a .pyc of a
  third-party module through importlib's SourcelessFileLoader, is how a helper could otherwise
  borrow a rule it must not compute.
"""

import os
import sys
import sysconfig

ALLOWED = set(sys.stdlib_module_names) | set(sys.builtin_module_names)
PROCESS_EVENTS = {"subprocess.Popen", "os.system", "os.exec", "os.spawn", "os.posix_spawn", "os.fork",
                  "os.forkpty"}
PATHS = sysconfig.get_paths()
STDLIB_DIRS = tuple({os.path.realpath(PATHS[k]) + os.sep for k in ("stdlib", "platstdlib")})
SITE_DIRS = tuple({os.path.realpath(PATHS[k]) + os.sep for k in ("purelib", "platlib")})
CODE_EVENTS = ("marshal.load", "marshal.loads", "code.__new__")
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.realpath(__file__))))
UNREADABLE = SITE_DIRS + tuple(os.path.join(REPO, d) + os.sep for d in ("producer", "flink", "database"))


def is_stdlib(filename):
    """Standard-library or frozen code; site-packages (inside the stdlib directory) is not."""
    if filename.startswith("<frozen "):
        return True
    real = os.path.realpath(filename) if filename.startswith(os.sep) else filename
    return real.startswith(STDLIB_DIRS) and not real.startswith(SITE_DIRS)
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
    if event == "open":
        path = args[0]
        if isinstance(path, bytes):
            path = os.fsdecode(path)
        if isinstance(path, str) and os.path.realpath(path).startswith(UNREADABLE):
            violation(f"open of {path!r} is not allowed")
    elif event == "import":
        top = str(args[0]).split(".")[0]
        if top not in ALLOWED:
            violation(f"import of {args[0]!r} outside the standard library")
    elif event in PROCESS_EVENTS:
        violation(f"{event} is not allowed")
    elif event in CODE_EVENTS or event.startswith("ctypes."):
        caller = sys._getframe(1).f_code.co_filename
        if not is_stdlib(caller):
            violation(f"{event} called from {caller!r} is not allowed")
    elif event in ("exec", "compile"):
        caller = sys._getframe(1).f_code.co_filename  # who called the exec or compile builtin
        filename = code_filename(event, args) or ""
        if is_stdlib(caller) and (is_stdlib(filename) or filename == "<string>"):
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
