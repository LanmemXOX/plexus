"""Require strict UTF-8 without a BOM and LF-only line endings in sources."""
from pathlib import Path

root = Path(__file__).resolve().parents[1]
count = 0
for folder in ("demo", "inc", "perf", "src", "tests", "script", "doc", "examples", ".github"):
    for path in (root / folder).rglob("*"):
        if not path.is_file() or "build" in path.relative_to(root).parts or "__pycache__" in path.parts or path.suffix == ".log":
            continue
        data = path.read_bytes()
        if data.startswith(b"\xef\xbb\xbf") or b"\r" in data:
            raise SystemExit(f"BOM or CR: {path}")
        try:
            data.decode("utf-8")
        except UnicodeDecodeError as error:
            raise SystemExit(f"Invalid UTF-8: {path}: {error}") from error
        count += 1
print(f"PASS UTF-8, no BOM, LF ({count} files)")
