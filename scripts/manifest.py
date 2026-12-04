from __future__ import annotations

import argparse
import hashlib
import re
import sys
from pathlib import Path

TEXT_SUFFIXES = {
    ".example",
    ".ini",
    ".json",
    ".mako",
    ".md",
    ".ps1",
    ".py",
    ".toml",
    ".txt",
    ".yaml",
    ".yml",
}
TEXT_NAMES = {"Dockerfile", ".dockerignore", ".gitignore", ".gitattributes"}
EXCLUDED_DIRECTORIES = {
    ".git",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    ".idea",
    ".vscode",
    "__pycache__",
    "backups",
    "build",
    "dist",
    "artifacts",
    "validation-results",
    "htmlcov",
    "node_modules",
    "pytest-of-root",
    "reports",
    "private-notion",
}
EXCLUDED_FILES = {".coverage", ".env", ".git", "manifest.sha256", "uv.lock"}
EXCLUDED_SUFFIXES = {
    ".bak",
    ".dump",
    ".log",
    ".patch",
    ".pyc",
    ".pyo",
    ".token",
    ".zip",
}
PRIVATE_KEY_NAMES = {"id_rsa", "id_dsa", "id_ecdsa", "id_ed25519"}
PRIVATE_KEY_SUFFIXES = {".key", ".p12", ".pfx"}
PRIVATE_KEY_PEM_HEADER = re.compile(
    rb"-----BEGIN (?:[A-Z0-9 ]+ )?PRIVATE KEY(?: BLOCK)?-----",
    re.IGNORECASE,
)


def _excluded(path: Path, root: Path) -> bool:
    relative = path.relative_to(root)
    if any(
        part.casefold() in EXCLUDED_DIRECTORIES or part.casefold().endswith(".egg-info")
        for part in relative.parts
    ):
        return True
    return (
        path.name.casefold() in EXCLUDED_FILES
        or (path.name.casefold().startswith(".env") and path.name != ".env.example")
        or ".backup-" in path.name.casefold()
        or path.suffix.lower() in EXCLUDED_SUFFIXES
    )


def _source_paths(root: Path) -> list[Path]:
    files = []
    for path in root.rglob("*"):
        if _excluded(path, root):
            continue
        if path.is_symlink() or path.is_junction():
            raise ValueError(
                f"source symlink or junction cannot be hashed: {path.relative_to(root).as_posix()}"
            )
        if path.is_file():
            files.append(path)
    return sorted(files, key=lambda path: path.relative_to(root).as_posix())


def _checked_source_bytes(path: Path, root: Path) -> bytes:
    name = path.name.casefold()
    if not (
        name in PRIVATE_KEY_NAMES
        or name in PRIVATE_KEY_SUFFIXES
        or path.suffix.casefold() in PRIVATE_KEY_SUFFIXES
    ):
        data = path.read_bytes()
        if PRIVATE_KEY_PEM_HEADER.search(data) is None:
            return data
    relative = path.relative_to(root).as_posix()
    raise ValueError(f"source private key material is forbidden: {relative}")


def source_files(root: Path) -> list[Path]:
    paths = _source_paths(root)
    for path in paths:
        _checked_source_bytes(path, root)
    return paths


def _canonical_digest(path: Path, data: bytes) -> str:
    if path.name in TEXT_NAMES or path.suffix.lower() in TEXT_SUFFIXES:
        data = data.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    return hashlib.sha256(data).hexdigest()


def canonical_digest(path: Path) -> str:
    return _canonical_digest(path, path.read_bytes())


def build_manifest(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): _canonical_digest(
            path, _checked_source_bytes(path, root)
        )
        for path in _source_paths(root)
    }


def write_manifest(root: Path, manifest_path: Path) -> None:
    entries = build_manifest(root)
    text = "".join(f"{digest}  {name}\n" for name, digest in entries.items())
    manifest_path.write_text(text, encoding="utf-8", newline="\n")


def read_manifest(manifest_path: Path) -> dict[str, str]:
    entries: dict[str, str] = {}
    for number, raw_line in enumerate(
        manifest_path.read_text(encoding="utf-8").splitlines(), start=1
    ):
        if not raw_line.strip():
            continue
        try:
            digest, name = raw_line.split("  ", 1)
        except ValueError as exc:
            raise ValueError(f"invalid manifest line {number}") from exc
        if len(digest) != 64 or any(
            character not in "0123456789abcdef" for character in digest
        ):
            raise ValueError(f"invalid SHA256 on manifest line {number}")
        if not name or name in entries:
            raise ValueError(f"invalid or duplicate path on manifest line {number}")
        entries[name] = digest
    return entries


def check_manifest(root: Path, manifest_path: Path) -> bool:
    expected = read_manifest(manifest_path)
    actual = build_manifest(root)
    missing = sorted(set(expected) - set(actual))
    extra = sorted(set(actual) - set(expected))
    changed = sorted(
        name for name in set(expected) & set(actual) if expected[name] != actual[name]
    )
    for name in missing:
        print(f"MISSING {name}")
    for name in extra:
        print(f"EXTRA {name}")
    for name in changed:
        print(f"CHANGED {name}")
    if missing or extra or changed:
        print(
            f"manifest check failed: missing={len(missing)} extra={len(extra)} changed={len(changed)}"
        )
        return False
    print(f"manifest check passed: {len(actual)} files")
    return True


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Write or verify canonical CTCC source hashes"
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--write", action="store_true")
    action.add_argument("--check", action="store_true")
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
    )
    parser.add_argument("--manifest", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    manifest_path = (args.manifest or root / "MANIFEST.sha256").resolve()
    if args.write:
        write_manifest(root, manifest_path)
        print(f"wrote {manifest_path}")
        return 0
    return 0 if check_manifest(root, manifest_path) else 1


if __name__ == "__main__":
    sys.exit(main())
