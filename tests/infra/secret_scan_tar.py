"""Credential scan of a container image's files, for containers without Python (the Flink ones;
KTD58), passed with `python -I -c` to the oracle service, which holds no secret itself. stdin is:
"<n>\\n" then n bytes of "label<TAB>secret" lines; "<m>\\n" then m bytes of the container's
environment ("NAME=VALUE" lines); then one or more tar streams of the container's files (docker
export, plus its bind mounts and volumes). Every regular file is searched, and every entry of
every zip or jar in it (one level of nesting), so a default compiled into a jar is found. Prints
JSON {label: [where]} plus the counts scanned: environment names and paths (jar entries as
jar!entry), never a value."""
import io
import json
import mmap
import os
import sys
import tarfile
import tempfile
import zipfile

stdin = sys.stdin.buffer


def block():
    return stdin.read(int(stdin.readline()))


secrets = [(label.decode(), value) for label, value in
           (line.split(b"\t", 1) for line in block().split(b"\n") if line.strip())]
found = {}
counts = {"files": 0, "zip_entries": 0}


def note(data, where):
    for label, secret in secrets:
        if data.find(secret) >= 0:
            found.setdefault(label, set()).add(where)


for line in block().split(b"\n"):
    if b"=" in line:
        name, value = line.split(b"=", 1)
        note(value, "env:" + name.decode(errors="replace"))


def scan_zip(source, where, depth=0):
    try:
        archive = zipfile.ZipFile(source)
    except (zipfile.BadZipFile, OSError, ValueError):
        return
    with archive:
        for info in archive.infolist():
            if info.is_dir():
                continue
            try:
                data = archive.read(info)
            except (zipfile.BadZipFile, OSError, ValueError, NotImplementedError, RuntimeError):
                continue
            counts["zip_entries"] += 1
            note(data, f"{where}!{info.filename}")
            if depth == 0 and data[:4] == b"PK\x03\x04":
                scan_zip(io.BytesIO(data), f"{where}!{info.filename}", 1)


with tarfile.open(fileobj=stdin, mode="r|", ignore_zeros=True) as tar:
    for member in tar:
        if not member.isfile() or member.size == 0:
            continue
        counts["files"] += 1
        with tempfile.TemporaryFile() as spool:
            source = tar.extractfile(member)
            while chunk := source.read(1 << 20):
                spool.write(chunk)
            spool.flush()
            with mmap.mmap(spool.fileno(), 0, access=mmap.ACCESS_READ) as view:
                note(view, "/" + member.name.lstrip("./"))
                is_zip = view[:4] == b"PK\x03\x04"
            if is_zip:
                spool.seek(0)
                scan_zip(spool, "/" + member.name.lstrip("./"))
report = {label: sorted(where)[:8] for label, where in sorted(found.items())}
print(json.dumps({**report, "scanned_files": counts["files"], "scanned_zip_entries": counts["zip_entries"]}))
