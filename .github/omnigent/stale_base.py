"""Detect when a PR's base branch modified overlapping files since the PR forked."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from inline_review import diff_sections

_REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_SHA_RE = re.compile(r"[0-9a-f]{40}")
_REF_RE = re.compile(r"[A-Za-z0-9._/-]{1,100}")
MAX_LISTED_FILES = 5


def format_stale_base_warning(
    *,
    ahead_by: int,
    base_ref: str,
    base_sha: str,
    overlapping_files: list[str],
) -> str:
    """Format a concise Markdown warning for overlapping base-branch changes."""
    if ahead_by < 1 or not overlapping_files:
        return ""
    label = f"`{base_ref}`" if _REF_RE.fullmatch(base_ref) else "the base branch"
    commit_word = "commit" if ahead_by == 1 else "commits"
    safe_files = [
        re.sub(r"[\x00-\x1f\x7f`]", "", path) for path in overlapping_files if path.strip()
    ]
    if not safe_files:
        return ""
    shown = [f"`{path}`" for path in safe_files[:MAX_LISTED_FILES]]
    remaining = len(safe_files) - len(shown)
    listed = ", ".join(shown)
    if remaining:
        listed += f", and {remaining} more"
    file_phrase = "an overlapping file" if len(safe_files) == 1 else "overlapping files"
    return (
        f"**Note (stale base):** This PR is {ahead_by} {commit_word} behind {label} "
        f"(`{base_sha[:8]}`), and {label} has modified {file_phrase} since this branch forked: "
        f"{listed}. Rebase onto {label} and run `/review` to check for semantic interactions "
        f"with latest {label}."
    )


def detect_stale_base_overlap(
    metadata: dict[str, Any],
    repository: str,
    pr_diff: str,
    get_json: Callable[[str], dict[str, Any]],
) -> str:
    """Return a Markdown warning if the PR's base branch modified files touched by ``pr_diff``.

    Uses GitHub's three-dot compare ``head_sha...base_sha`` so ``ahead_by`` and ``files`` reflect
    commits added to the base branch since the PR's merge base. Returns an empty string when the
    PR is up to date, has no changed files, or has no file overlap with newer base commits.
    """
    if _REPO_RE.fullmatch(repository) is None:
        raise ValueError("invalid repository")
    base = metadata.get("base") or {}
    head = metadata.get("head") or {}
    base_sha = base.get("sha")
    head_sha = head.get("sha")
    if not isinstance(base_sha, str) or _SHA_RE.fullmatch(base_sha) is None:
        raise ValueError("invalid base SHA")
    if not isinstance(head_sha, str) or _SHA_RE.fullmatch(head_sha) is None:
        raise ValueError("invalid head SHA")

    pr_files = set(diff_sections(pr_diff))
    if not pr_files:
        return ""

    comparison = get_json(f"repos/{repository}/compare/{head_sha}...{base_sha}")
    status = comparison.get("status")
    ahead_by = comparison.get("ahead_by", 0)
    if (
        status in {"identical", "behind"}
        or not isinstance(ahead_by, int)
        or isinstance(ahead_by, bool)
        or ahead_by < 1
    ):
        return ""

    base_files: set[str] = set()
    for entry in comparison.get("files") or []:
        if not isinstance(entry, dict):
            continue
        for field in ("filename", "previous_filename"):
            value = entry.get(field)
            if isinstance(value, str) and value:
                base_files.add(value)

    overlapping = sorted(pr_files & base_files)
    if not overlapping:
        return ""

    base_ref = base.get("ref") if isinstance(base.get("ref"), str) else ""
    return format_stale_base_warning(
        ahead_by=ahead_by,
        base_ref=base_ref,
        base_sha=base_sha,
        overlapping_files=overlapping,
    )


def _github_json(endpoint: str) -> dict[str, Any]:
    jq_filter = "{status, ahead_by, files: [.files[]? | {filename, previous_filename}]}"
    output = subprocess.check_output(["gh", "api", endpoint, "--jq", jq_filter], text=True)
    return json.loads(output)


def main() -> None:
    """Compute an optional stale-base overlap warning and write it to ``--output``."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metadata", type=Path, required=True)
    parser.add_argument("--patch", type=Path, required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    warning = ""
    try:
        metadata = json.loads(args.metadata.read_text(encoding="utf-8"))
        pr_diff = args.patch.read_bytes().decode("utf-8", errors="replace")
        warning = detect_stale_base_overlap(metadata, args.repository, pr_diff, _github_json)
    except (OSError, KeyError, TypeError, ValueError, subprocess.CalledProcessError) as error:
        print(f"::warning::Stale-base overlap check skipped: {error}", file=sys.stderr)
    args.output.write_text(warning + ("\n" if warning else ""), encoding="utf-8")


if __name__ == "__main__":
    main()
