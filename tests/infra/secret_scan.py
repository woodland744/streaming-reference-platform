"""Credential scan run inside a container (KTD58), passed with `python -I -c`. Reads "label<TAB>
secret" lines on stdin (never argv or a file, so the scan cannot find its own input), then looks for
each secret in the environment and in every regular file outside /proc, /sys and /dev. Prints JSON
{label: [where it was found]}, with environment names and file paths only, never a value."""
import json
import os
import sys

secrets = []
for line in sys.stdin.buffer.read().split(b"\n"):
    if line.strip():
        label, value = line.split(b"\t", 1)
        secrets.append((label.decode(), value))
found = {}
for key, value in os.environ.items():
    for label, secret in secrets:
        if secret in os.fsencode(value):
            found.setdefault(label, []).append("env:" + key)
for top, dirs, files in os.walk("/", followlinks=False):
    if top.startswith(("/proc", "/sys", "/dev")):
        dirs[:] = []
        continue
    for name in files:
        path = os.path.join(top, name)
        try:
            if not os.path.isfile(path) or os.path.islink(path) or os.path.getsize(path) > 256 * 1024 * 1024:
                continue
            with open(path, "rb") as f:
                data = f.read()
        except OSError:
            continue
        for label, secret in secrets:
            if secret in data:
                found.setdefault(label, []).append(path)
print(json.dumps({label: sorted(where)[:5] for label, where in sorted(found.items())}))
