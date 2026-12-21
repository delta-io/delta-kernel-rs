"""Share the trusted reviewer roster and append measurements across runner processes."""

import hashlib
import json
import os
from functools import cache
from pathlib import Path

REVIEWER = Path(__file__).parent / "reviewer"
CHECKER_ROLE = "disprove-reviewer"


@cache
def roles() -> list[str]:
    # The verdict jobs load this module through source_context without installing PyYAML.
    import yaml

    return yaml.safe_load((REVIEWER / "config.yaml").read_text())["tools"]["agents"]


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
