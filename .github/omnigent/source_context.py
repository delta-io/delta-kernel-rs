"""Bounded read-only source access for CI review agents."""

from __future__ import annotations

import os
from itertools import islice
from pathlib import Path, PurePosixPath
from typing import Iterator, Literal

from review_events import guide_key, record

Repository = Literal["pr", "delta", "iceberg", "guidance", "patch"]

_ROOT_ENV = {
    "pr": "PR_SOURCE_ROOT",
    "delta": "DELTA_SOURCE_ROOT",
    "iceberg": "ICEBERG_SOURCE_ROOT",
    "guidance": "GUIDANCE_SOURCE_ROOT",
}
_MAX_FILE_BYTES = 2_000_000
_MAX_OUTPUT_CHARS = 40_000
_MAX_SCANNED_BYTES = 64_000_000
_MAX_SCANNED_FILES = 20_000


def _source_root(repository: Repository) -> Path:
    env_name = _ROOT_ENV.get(repository)
    if env_name is None:
        raise ValueError("repository must be 'pr', 'delta', 'iceberg', 'guidance', or 'patch'")
    raw_root = os.environ.get(env_name)
    if not raw_root:
        raise ValueError(f"{env_name} is not configured")
    root = Path(raw_root).resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"{repository} source root is not a directory")
    return root


def _resolve(repository: Repository, path: str, *, allow_root: bool = False) -> tuple[Path, Path]:
    # The placement patch beside pr_diff.txt can include inherited changes. Even a recursive
    # search with no path must start at the effective patch file, never its parent directory.
    if repository == "patch":
        if path != "pr_diff.txt" and not (allow_root and path == ""):
            raise ValueError("patch exposes only pr_diff.txt")
        target = Path(os.environ.get("PR_PATCH_FILE", ""))
        if target.name != "pr_diff.txt" or target.is_symlink() or not target.is_file():
            raise ValueError("effective PR patch is unavailable")
        target = target.resolve(strict=True)
        return target.parent, target

    root = _source_root(repository)
    relative = PurePosixPath(path)
    if relative.is_absolute() or ".." in relative.parts or ".git" in relative.parts:
        raise ValueError("path must stay within the selected source tree")
    if not allow_root and (not path or path == "."):
        raise ValueError("path must name a file")

    target = root.joinpath(*relative.parts).resolve(strict=True) if path else root
    try:
        target.relative_to(root)
    except ValueError as exc:
        raise ValueError("path resolves outside the selected source tree") from exc
    return root, target


def _bounded(text: str) -> str:
    if len(text) <= _MAX_OUTPUT_CHARS:
        return text
    return text[:_MAX_OUTPUT_CHARS] + "\n[Output truncated by the source reader.]"


def _read_text(path: Path) -> str:
    size = path.stat().st_size
    if size > _MAX_FILE_BYTES:
        raise ValueError(f"file exceeds the {_MAX_FILE_BYTES}-byte read limit")
    data = path.read_bytes()
    if b"\x00" in data:
        raise ValueError("binary files are not supported")
    return data.decode("utf-8", errors="replace")


def _lines(text: str) -> list[str]:
    """Split text into the lines Git counts: a line ends at a newline and nowhere else.

    `str.splitlines` also breaks at form feeds and other separators, which would shift every
    later line number away from the number GitHub shows.
    """
    lines = text.split("\n")
    if lines[-1] == "":
        lines.pop()
    return [line.removesuffix("\r") for line in lines]


def _patch_lines(path: Path) -> Iterator[str]:
    """Stream the effective diff, which can combine many individually small files."""
    if path.stat().st_size > _MAX_SCANNED_BYTES:
        raise ValueError(f"patch exceeds the {_MAX_SCANNED_BYTES}-byte scan limit")
    with path.open("rb") as patch:
        for line in patch:
            if b"\x00" in line:
                raise ValueError("binary files are not supported")
            yield line.removesuffix(b"\n").removesuffix(b"\r").decode("utf-8", errors="replace")


def _iter_files(root: Path, target: Path) -> Iterator[Path]:
    candidates = [target] if target.is_file() else target.rglob("*")
    for candidate in candidates:
        relative = candidate.relative_to(root)
        if ".git" in relative.parts or candidate.is_symlink():
            continue
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
        except (OSError, RuntimeError, ValueError):
            continue
        if resolved.is_file():
            yield resolved


def read_source_file(
    repository: Repository,
    path: str,
    start_line: int = 1,
    line_count: int = 400,
) -> str:
    """Read complete, numbered lines within the output limit.

    Continue from the returned "Next line" cursor until "End of file". A line too long to return
    produces an error that names the line to continue from.

    Args:
        repository: PR checkout, Delta reference, Iceberg spec reference, trusted guidance or effective PR patch.
        path: Repository-relative POSIX path to a text file. For patch, use pr_diff.txt.
        start_line: First line to return, using one-based numbering.
        line_count: Number of lines to return, from 1 through 1000.
    """
    try:
        if start_line < 1 or not 1 <= line_count <= 1000:
            raise ValueError("start_line must be positive and line_count must be 1 through 1000")
        root, target = _resolve(repository, path)
        if not target.is_file():
            raise ValueError("path is not a file")
        lines = _patch_lines(target) if repository == "patch" else iter(_lines(_read_text(target)))
        # One line of lookahead distinguishes EOF from the end of the requested range.
        page = list(islice(lines, start_line - 1, start_line + line_count))
        numbered = []
        body_chars = 0
        next_line = start_line
        for offset, text in enumerate(page[:line_count]):
            index = start_line - 1 + offset
            line = f"{index + 1}\t{text}"
            footer = "End of file." if offset + 1 == len(page) else f"Next line: {index + 2}"
            if body_chars + len(line) + 1 + len(footer) > _MAX_OUTPUT_CHARS:
                if not numbered:
                    raise ValueError(
                        f"source line {index + 1} exceeds the {_MAX_OUTPUT_CHARS}-character "
                        f"output limit; continue from line {index + 2}"
                    )
                break
            numbered.append(line)
            body_chars += len(line) + 1
            next_line = index + 2
        eof = len(numbered) == len(page)
        footer = "End of file." if eof else f"Next line: {next_line}"
        result = "\n".join([*numbered, footer])
    except (OSError, TypeError, ValueError) as exc:
        result = f"Error: {exc}"
        if repository == "guidance":
            record("source", tool="read_source_file", repository="guidance",
                   status="error", chars=len(result))
        return result

    if repository == "guidance":
        # The subprocess sees a shared workdir, so these ranges cannot identify a maintainer.
        canonical = target.relative_to(root).as_posix()
        record("source", tool="read_source_file", repository="guidance",
               status="eof" if eof else "cursor", chars=len(result),
               guide=guide_key(canonical),
               start=start_line, end=next_line - 1)
    return result


def read_source_lines(
    repository: Repository,
    path: str,
    start_line: int = 1,
    line_count: int = 400,
) -> list[tuple[int, str]]:
    """Read up to `line_count` (number, text) pairs starting at one-based `start_line`.

    Applies the same path confinement and file size limit as `read_source_file` and raises
    `OSError` or `ValueError` instead of returning an error string. The output limit counts raw
    line content plus one newline per line, without line numbers. A window over the limit is cut
    to the lines that fit; a first line over the limit raises.
    """
    if start_line < 1 or not 1 <= line_count <= 1000:
        raise ValueError("start_line must be positive and line_count must be 1 through 1000")
    try:
        _, target = _resolve(repository, path)
    except RuntimeError as exc:
        raise ValueError("symlink loop") from exc
    if not target.is_file():
        raise ValueError("path is not a file")
    lines = _lines(_read_text(target))[start_line - 1 : start_line - 1 + line_count]
    numbered = []
    chars = 0
    for offset, line in enumerate(lines):
        chars += len(line) + 1
        if chars > _MAX_OUTPUT_CHARS:
            if not numbered:
                raise ValueError(f"source line {start_line} exceeds the output limit")
            break
        numbered.append((start_line + offset, line))
    return numbered


def list_source_files(
    repository: Repository,
    path: str = "",
    max_entries: int = 500,
) -> str:
    """List files recursively below a source-tree path.

    Args:
        repository: PR checkout, Delta reference, Iceberg spec reference, trusted guidance or effective PR patch.
        path: Optional repository-relative file or directory. Patch exposes only pr_diff.txt.
        max_entries: Maximum paths to return, from 1 through 1000.
    """
    try:
        if not 1 <= max_entries <= 1000:
            raise ValueError("max_entries must be 1 through 1000")
        root, target = _resolve(repository, path, allow_root=True)
        entries = []
        for candidate in _iter_files(root, target):
            entries.append(candidate.relative_to(root).as_posix())
            if len(entries) >= max_entries:
                break
        return _bounded("\n".join(entries))
    except (OSError, TypeError, ValueError) as exc:
        return f"Error: {exc}"


def search_source_code(
    repository: Repository,
    query: str,
    path: str = "",
    max_results: int = 100,
) -> str:
    """Search source text for a fixed, case-sensitive string.

    Args:
        repository: PR checkout, Delta reference, Iceberg spec reference, trusted guidance or effective PR patch.
        query: Fixed text to find; regular expressions are not accepted.
        path: Optional repository-relative file or directory. Patch exposes only pr_diff.txt.
        max_results: Maximum matching lines to return, from 1 through 500.
    """
    try:
        if not query or len(query) > 200:
            raise ValueError("query must contain 1 through 200 characters")
        if not 1 <= max_results <= 500:
            raise ValueError("max_results must be 1 through 500")

        root, target = _resolve(repository, path, allow_root=True)
        results = []
        scanned_bytes = 0
        scanned_files = 0
        for candidate in _iter_files(root, target):
            if scanned_files >= _MAX_SCANNED_FILES or scanned_bytes >= _MAX_SCANNED_BYTES:
                results.append("[Search limit reached. Narrow the path and retry.]")
                break
            size = candidate.stat().st_size
            scanned_files += 1
            scanned_bytes += size
            relative = candidate.relative_to(root).as_posix()
            if repository == "patch":
                lines = _patch_lines(candidate)
            else:
                if size > _MAX_FILE_BYTES:
                    continue
                data = candidate.read_bytes()
                if b"\x00" in data:
                    continue
                lines = _lines(data.decode("utf-8", errors="replace"))
            for line_number, line in enumerate(lines, 1):
                if query in line:
                    results.append(f"{relative}:{line_number}: {line[:500]}")
                    if len(results) >= max_results:
                        return _bounded("\n".join(results))
        return _bounded("\n".join(results))
    except (OSError, TypeError, ValueError) as exc:
        return f"Error: {exc}"
