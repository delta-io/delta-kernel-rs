"""Share the trusted reviewer roster and append measurements across runner processes."""

import hashlib
import json
import os
from contextlib import suppress
from functools import cache
from pathlib import Path

import yaml

REVIEWER = Path(__file__).parent / "reviewer"
CHECKER_ROLE = "disprove-reviewer"


@cache
def roles() -> list[str]:
    return yaml.safe_load((REVIEWER / "config.yaml").read_text())["tools"]["agents"]


def guide_key(path: str) -> str:
    """Join reads to selected guides using their canonical repository-relative paths."""
    return hashlib.sha256(os.fsencode(path)).hexdigest()


def record(kind: str, **fields) -> None:
    """Append measurements and keep first-pass evidence independent of metrics limits."""
    metrics = os.getenv("REVIEW_METRICS")
    results = os.getenv("REVIEW_RESULTS") if kind == "result" else None
    if not metrics and not results:
        return
    try:
        line = (json.dumps({"event": kind, **fields}, separators=(",", ":")) + "\n").encode()
        if metrics:
            with suppress(OSError):
                _append(metrics, line, os.O_APPEND | os.O_CREAT)
        if results:
            _append(results, line, os.O_APPEND)
    except (OSError, ValueError, TypeError):
        # Only the workflow creates this file. A failed append invalidates all evidence,
        # since a missing retry could otherwise make an ambiguous claim look supported.
        if results:
            with suppress(OSError):
                os.unlink(results)


def _append(path: str, line: bytes, flags: int) -> None:
    """Use one write so concurrent reviewers cannot interleave their records."""
    fd = os.open(path, os.O_WRONLY | flags, 0o600)
    try:
        if os.write(fd, line) != len(line):
            raise OSError("Incomplete review event")
    finally:
        os.close(fd)
