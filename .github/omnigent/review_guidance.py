"""Select directory guidance from the trusted snapshot for the code range under review."""

from __future__ import annotations

import codecs
import json
from pathlib import Path, PurePosixPath
import re
from typing import NamedTuple


class Guidance(NamedTuple):
    guides: dict[str, list[str]]
    gaps: list[str]
    text: str


def discover_guidance(root: Path, diff: str, files: list[dict] | None) -> Guidance:
    """Return canonical guide paths and the subtrees where each one governs changed lines.

    Use the selected comparison's file records when available. Full reviews derive both sides
    from the effective PR patch, which can exclude inherited changes in the GitHub PR patch.
    The workflow supplies root AGENTS.md separately.
    """
    root = root.resolve(strict=True)
    gaps = set()
    paths = parse_patch_paths(diff) if files is None else [_file_paths(f) for f in files]
    if files is not None and (len(files) >= 300 or (diff and not files)):
        gaps.add("incomplete comparison")
    directories = set()
    for old, new in paths:
        if not old and not new:
            gaps.add("missing changed paths")
        for path in (old, new):
            if path is None:
                continue
            if not isinstance(path, str) or not path or "\x00" in path or "\ufffd" in path:
                gaps.add("invalid changed path")
                continue
            relative = PurePosixPath(path)
            if (not relative.parts or relative.is_absolute() or ".." in relative.parts
                    or str(relative) != path):
                gaps.add("invalid changed path")
                continue
            directories.update(relative.parents)

    scopes = {}
    root_guide = (root / "AGENTS.md").resolve()
    resolved = {root_guide: root_guide.relative_to(root).as_posix()}
    for directory in sorted(directories):
        try:
            parent = (root / directory).resolve()
            parent.relative_to(root)
        except (OSError, RuntimeError, ValueError):
            gaps.add("invalid guidance directory")
            continue
        for name in ("AGENTS.md", "CLAUDE.md"):
            entry = parent / name
            try:
                if not entry.is_symlink() and not entry.exists():
                    continue
                target = _canonical_guide(root, entry, resolved)
            except (OSError, RuntimeError, ValueError):
                gaps.add("unreadable guide or invalid redirect")
                continue
            if root / target != root_guide:
                scopes.setdefault(target, set()).add(str(directory))

    guides = {path: sorted(scopes[path]) for path in sorted(scopes)}
    lines = []
    if guides or gaps:
        lines = [
            "## Directory guidance (trusted workflow revision)",
            "Read each listed path from repository: guidance through EOF. Apply it only within",
            "the listed subtrees, using the old path for deletions and the new path for additions.",
        ]
        for path, subtrees in guides.items():
            lines.append(f"- {json.dumps(path)} applies in {json.dumps(subtrees)}")
        if gaps:
            lines.append("Report these coverage gaps: " + ", ".join(sorted(gaps)) + ".")
    return Guidance(guides, sorted(gaps), "\n".join(lines))


def parse_patch_paths(diff: str) -> list[tuple[str | None, str | None]]:
    """Return old/new paths in patch order. A pair of missing paths marks an invalid section."""
    return [
        section_paths(section)
        for section in re.split(r"(?=^diff --git )", diff, flags=re.M)
        if section.strip()
    ]


def section_paths(section: str) -> tuple[str | None, str | None]:
    """Read Git file headers, including moves and binary changes without a unified hunk."""
    headers = section.split("\n@@", 1)[0].split("\n")
    try:
        for prefix in ("rename", "copy"):
            old = _header_value(headers, prefix + " from ")
            new = _header_value(headers, prefix + " to ")
            if old or new:
                return old or "", new or ""
        old = _header_value(headers, "--- ")
        new = _header_value(headers, "+++ ")
        if old or new:
            return _without_prefix(old, "a/"), _without_prefix(new, "b/")

        # Git leaves spaces unquoted. For a binary or mode-only change with no move records,
        # the same path appears twice, so the separator is exactly in the middle.
        if headers[0].startswith("diff --git "):
            names = headers[0].removeprefix("diff --git ")
            middle = len(names) // 2
            if names[middle:middle + 1] == " ":
                old = _without_prefix(_decode_path(names[:middle]), "a/")
                new = _without_prefix(_decode_path(names[middle + 1:]), "b/")
                if old == new:
                    if any(h.startswith("new file mode ") for h in headers):
                        old = None
                    if any(h.startswith("deleted file mode ") for h in headers):
                        new = None
                    return old, new
    except (UnicodeError, ValueError):
        pass
    return None, None


def _header_value(headers: list[str], prefix: str) -> str | None:
    for header in headers:
        if header.startswith(prefix):
            return _decode_path(header[len(prefix):].split("\t", 1)[0])
    return None


def _decode_path(name: str) -> str:
    if not name.startswith('"'):
        return name
    if not re.fullmatch(r'"(?:[^"\\]|\\(?:[0-3][0-7]{2}|[abfnrtv"\\]))*"', name):
        raise ValueError("incomplete quoted path")
    # Git quotes non-ASCII path bytes as octal escapes, including each byte of a UTF-8 sequence.
    return codecs.escape_decode(name[1:-1].encode())[0].decode()


def _without_prefix(name: str | None, prefix: str) -> str | None:
    if name == "/dev/null":
        return None
    return name[len(prefix):] if name and name.startswith(prefix) else ""


def _file_paths(record: dict) -> tuple[str | None, str | None]:
    if not isinstance(record, dict):
        return None, None
    path = record.get("filename") or ""
    status = record.get("status")
    if status == "removed":
        return path, None
    if status == "added":
        return None, path
    if status in ("renamed", "copied"):
        return record.get("previous_filename") or "", path
    return path, path


def _canonical_guide(root: Path, entry: Path, resolved: dict[Path, str]) -> str:
    """Resolve aliases within the snapshot and read a shared target only once."""
    visited = set()
    while True:
        path = entry.resolve(strict=True)
        target = path.relative_to(root)
        if path in resolved:
            canonical = resolved[path]
            break
        if path in visited:
            raise ValueError("cyclic guide redirect")
        visited.add(path)
        if path.read_text(encoding="utf-8").strip() != "@AGENTS.md":
            canonical = target.as_posix()
            break
        entry = path.with_name("AGENTS.md")
    for alias in visited:
        resolved[alias] = canonical
    return canonical
