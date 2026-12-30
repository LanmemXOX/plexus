"""Require strict UTF-8 without a BOM and LF-only line endings in sources."""
from pathlib import Path

root = Path(__file__).resolve().parents[1]


def sources():
    for name in (".editorconfig", ".gitattributes", ".gitignore", "LICENSE", "Makefile", "README.md"):
        yield root / name
    for folder in ("demo", "inc", "perf", "src", "tests", "script", "doc", "examples", ".github"):
        for path in (root / folder).rglob("*"):
            if {"build", "__pycache__"}.intersection(path.relative_to(root).parts):
                continue
            if path.is_file() and path.suffix != ".log":
                yield path


count = 0
for path in sources():
    data = path.read_bytes()
    if data.startswith(b"\xef\xbb\xbf") or b"\r" in data:
        raise SystemExit(f"BOM or CR: {path}")
    try:
        data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise SystemExit(f"Invalid UTF-8: {path}: {error}") from error
    count += 1
print(f"PASS UTF-8, no BOM, LF ({count} files)")
