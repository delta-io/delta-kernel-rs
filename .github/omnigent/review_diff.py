"""Parse Git patch boundaries and paths for review selection, guidance and placement."""

from __future__ import annotations

import codecs
import re
from collections.abc import Iterator

HUNK_HEADER = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def file_sections(diff: str) -> Iterator[str]:
    """Yield file sections in order, retaining any preamble for callers to validate."""
    for section in re.split(r"(?=^diff --git )", diff, flags=re.M):
        if section:
            yield section


def changed_lines(section: str) -> tuple[list[str], int] | None:
    """Return changed lines and the addition count, or None for invalid or empty patches."""
    header, *hunks = re.split(r"(?=^@@ )", section, flags=re.M)
    if not hunks or not re.search(r"\n--- [^\n]+\n\+\+\+ [^\n]+\n\Z", header):
        return None
    if header.count("\n--- ") != 1 or header.count("\n+++ ") != 1:
        return None
    changed = []
    added = 0
    for hunk in hunks:
        title, *lines = hunk.removesuffix("\n").split("\n")
        match = HUNK_HEADER.match(title)
        if not match:
            return None
        old = new = 0
        for line in lines:
            if line == r"\ No newline at end of file":
                continue
            if line.startswith("+"):
                added += 1
                new += 1
            elif line.startswith("-"):
                old += 1
            elif line.startswith(" "):
                old += 1
                new += 1
                continue
            else:
                return None
            changed.append(line[1:])
        if str(old) != (match[2] or "1") or str(new) != (match[4] or "1"):
            return None
    return (changed, added) if changed else None


def same_path_header(line: str) -> str | None:
    """Read a diff --git line only when both names identify the same file."""
    if not line.startswith("diff --git "):
        return None
    # Git leaves spaces unquoted. For identical paths the separator is exactly in the middle.
    names = line.removeprefix("diff --git ")
    middle = len(names) // 2
    if names[middle:middle + 1] != " ":
        return None
    try:
        old = _without_prefix(_decode_path(names[:middle]), "a/")
        new = _without_prefix(_decode_path(names[middle + 1:]), "b/")
    except (UnicodeError, ValueError):
        return None
    return old if old and old == new else None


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
    except (UnicodeError, ValueError):
        return None, None

    # Binary and mode-only changes may have no unified file headers.
    path = same_path_header(headers[0])
    old = None if any(h.startswith("new file mode ") for h in headers) else path
    new = None if any(h.startswith("deleted file mode ") for h in headers) else path
    return old, new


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
