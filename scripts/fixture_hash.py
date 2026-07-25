"""Print the fixture hashes as JSON: the RFC 8785 canonical SHA-256 of every JSON file under
contracts/, scenarios/ and booking-analytics/fixtures/, and one manifest hash over them.

The run activates the locale named by LC_ALL itself and reports it with the time zone, so a
stability check under another locale proves that locale was really in use.
"""

import json
import locale
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))

from producer import canonical  # noqa: E402

ROOTS = ("contracts", "scenarios", "booking-analytics/fixtures")


def compute():
    files = {}
    for root in ROOTS:
        for path in (REPO / root).rglob("*.json"):
            value = canonical.parse(path.read_bytes(), canonical.MAX_FILE_BYTES)
            files[path.relative_to(REPO).as_posix()] = canonical.sha256_hex(canonical.canonical_bytes(value))
    files = dict(sorted(files.items()))  # code-point order, independent of the locale's collation
    return {"files": files, "manifest_sha256": canonical.sha256_hex(canonical.canonical_bytes(files))}


def main():
    active = locale.setlocale(locale.LC_ALL, "")  # raises if LC_ALL names an uninstalled locale
    print(json.dumps({"locale": active, "tz": list(time.tzname), **compute()}, indent=2))


if __name__ == "__main__":
    main()
