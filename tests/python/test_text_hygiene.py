"""No text file in the repo carries an invisible character: control (Cc, except tab, LF and CR),
format (Cf, such as U+FEFF or U+200B), line separator (Zl, U+2028) or paragraph separator (Zp,
U+2029). Editing tools can insert them silently (scripts/authoring/README.md); a file that must
hold one writes it as a visible escape, or is listed in ALLOWED with the code points it may hold.
Failures name the file, line and code point, never the line's text."""

import unicodedata
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
# Ignored by .gitignore or not part of the repo's text.
SKIP_DIRS = {".git", "__pycache__", ".pytest_cache", "target", ".venv"}
SKIP_PATHS = {Path("docs/evidence/raw")}
INVISIBLE = {"Cc", "Cf", "Zl", "Zp"}
ALLOWED_CONTROLS = {"\t", "\n", "\r"}
# path (relative to the repo) -> code points that file may contain raw; none need it today.
ALLOWED = {}


def text_files(root):
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root)
        if (not path.is_file() or SKIP_DIRS & set(rel.parts)
                or any(rel.is_relative_to(skip) for skip in SKIP_PATHS)):
            continue
        data = path.read_bytes()
        if b"\0" not in data:  # binary files are not text
            yield rel, data


def findings(rel, data, allowed=()):
    """[(path, line, "U+XXXX")] for every invisible character, or the undecodable file."""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return [(str(rel), None, "not UTF-8")]
    out = []
    # split on LF only: str.splitlines() would split on (and drop) U+2028, U+2029 and U+0085
    for number, line in enumerate(text.split("\n"), 1):
        for ch in line:
            if (ch not in ALLOWED_CONTROLS and unicodedata.category(ch) in INVISIBLE
                    and ord(ch) not in allowed):
                out.append((str(rel), number, f"U+{ord(ch):04X}"))
    return out


def test_no_text_file_contains_invisible_characters():
    found = []
    for rel, data in text_files(REPO):
        found += findings(rel, data, ALLOWED.get(str(rel), ()))
    assert found == []


def test_the_check_reports_each_kind_without_echoing_the_line(tmp_path):
    canary = "canary-text"
    for ch, code in [(chr(0x2028), "U+2028"), (chr(0x2029), "U+2029"), (chr(0xFEFF), "U+FEFF"),
                     (chr(0x200B), "U+200B"), (chr(0x1B), "U+001B"), (chr(0x85), "U+0085")]:
        data = f"ok\n{canary}{ch}{canary}\n".encode("utf-8")
        result = findings(Path("x.md"), data)
        assert result == [("x.md", 2, code)] and canary not in repr(result)
    assert findings(Path("x.md"), "tab\there\r\nfine\n".encode("utf-8")) == []
    assert findings(Path("x.md"), b"\xff\xfe") == [("x.md", None, "not UTF-8")]
    assert findings(Path("x.md"), chr(0x2028).encode("utf-8"), allowed={0x2028}) == []
