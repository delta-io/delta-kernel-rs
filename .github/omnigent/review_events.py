"""Append content-free measurements from workflow steps and reviewer tool subprocesses."""

import hashlib
import json
import os


def guide_key(path: str) -> str:
    """Join reads to selected guides using their canonical repository-relative paths."""
    return hashlib.sha256(os.fsencode(path)).hexdigest()


def record(kind: str, **fields) -> None:
    """Append one event in a single write, including when several reviewers run concurrently."""
    path = os.getenv("REVIEW_METRICS")
    if not path:
        return
    try:
        line = json.dumps({"event": kind, **fields}, separators=(",", ":")) + "\n"
        fd = os.open(path, os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
        try:
            os.write(fd, line.encode())
        finally:
            os.close(fd)
    except (OSError, ValueError, TypeError):
        # Never print inside a policy. The summary step warns about missing observations.
        return
