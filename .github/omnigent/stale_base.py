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

from review_guidance import parse_patch_paths

_REPO_RE = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_SHA_RE = re.compile(r"[0-9a-f]{40}")
_REF_RE = re.compile(r"[A-Za-z0-9._/-]{1,100}")
_COMPARE_JQ_FILTER = "{status, ahead_by, files: [.files[]? | {filename, previous_filename}]}"
COMPARE_FILES_CAP = 300
MAX_LISTED_FILES = 5


def _base_label(base_ref: str) -> str:
    return f"`{base_ref}`" if _REF_RE.fullmatch(base_ref) else "the base branch"


def format_stale_base_warning(
    *,
    ahead_by: int,
    base_ref: str,
    base_sha: str,
    overlapping_files: list[str],
    truncated: bool = False,
) -> str:
    """Format a concise Markdown warning for overlapping or truncated base-branch changes."""
    if ahead_by < 1:
        return ""
    label = _base_label(base_ref)
    commit_word = "commit" if ahead_by == 1 else "commits"
    safe_files = [
        re.sub(r"[\x00-\x1f\x7f`]", "", path) for path in overlapping_files if path.strip()
    ]
    if not safe_files:
        if not truncated:
            return ""
        return (
            f"**Note (stale base):** This PR is {ahead_by} {commit_word} behind {label} "
            f"(`{base_sha[:8]}`), and {label} modified {COMPARE_FILES_CAP}+ files since this "
            "branch forked (GitHub's Compare file limit), so file overlap may be incomplete. "
            f"Rebase onto {label} and run `/review` to check for semantic interactions with "
            f"latest {label}."
        )
    shown = [f"`{path}`" for path in safe_files[:MAX_LISTED_FILES]]
    remaining = len(safe_files) - len(shown)
    listed = ", ".join(shown)
    if remaining:
        listed += f", and {remaining} more"
    file_phrase = "an overlapping file" if len(safe_files) == 1 else "overlapping files"
    trunc_note = (
        f" (base diff hit GitHub's {COMPARE_FILES_CAP}-file Compare cap, so overlap may be "
        "incomplete)"
        if truncated
        else ""
    )
    return (
        f"**Note (stale base):** This PR is {ahead_by} {commit_word} behind {label} "
        f"(`{base_sha[:8]}`), and {label} has modified {file_phrase} since this branch forked: "
        f"{listed}{trunc_note}. Rebase onto {label} and run `/review` to check for semantic "
        f"interactions with latest {label}."
    )


def detect_stale_base_overlap(
    metadata: dict[str, Any],
    repository: str,
    pr_diff: str,
    get_json: Callable[[str], dict[str, Any]],
) -> str:
    """Return a Markdown warning if the PR's base branch modified files touched by ``pr_diff``.

    Uses GitHub's three-dot compare ``head_sha...base_sha`` so ``ahead_by`` and ``files`` reflect
    commits added to the base branch since the PR's merge base (subject to GitHub's 300-file
    Compare response cap; when 300+ files are returned, a warning is logged and a reduced note is
    emitted even if no overlap appears in the returned subset).
    """
    if _REPO_RE.fullmatch(repository) is None:
        raise ValueError("invalid repository")
    if not isinstance(metadata, dict):
        raise ValueError("metadata must be a JSON object")
    base = metadata.get("base")
    head = metadata.get("head")
    if not isinstance(base, dict) or not isinstance(head, dict):
        raise ValueError("metadata base and head must be JSON objects")
    base_sha = base.get("sha")
    head_sha = head.get("sha")
    if not isinstance(base_sha, str) or _SHA_RE.fullmatch(base_sha) is None:
        raise ValueError("invalid base SHA")
    if not isinstance(head_sha, str) or _SHA_RE.fullmatch(head_sha) is None:
        raise ValueError("invalid head SHA")

    pr_files = {
        path for old, new in parse_patch_paths(pr_diff) for path in (old, new) if path
    }
    if not pr_files:
        return ""

    comparison = get_json(f"repos/{repository}/compare/{head_sha}...{base_sha}")
    if not isinstance(comparison, dict):
        raise ValueError("comparison response must be a JSON object")
    status = comparison.get("status")
    ahead_by = comparison.get("ahead_by", 0)
    if (
        status in {"identical", "behind"}
        or not isinstance(ahead_by, int)
        or isinstance(ahead_by, bool)
        or ahead_by < 1
    ):
        return ""

    raw_files = comparison.get("files") or []
    if not isinstance(raw_files, list):
        raise ValueError("comparison files must be a list")
    truncated = len(raw_files) >= COMPARE_FILES_CAP
    if truncated:
        print(
            f"::warning::Base-branch comparison returned {len(raw_files)} files "
            f"(GitHub's {COMPARE_FILES_CAP}-file Compare cap); stale-base overlap may be "
            "incomplete.",
            file=sys.stderr,
        )

    base_files: set[str] = set()
    for entry in raw_files:
        if not isinstance(entry, dict):
            continue
        for field in ("filename", "previous_filename"):
            value = entry.get(field)
            if isinstance(value, str) and value:
                base_files.add(value)

    overlapping = sorted(pr_files & base_files)
    if not overlapping and not truncated:
        return ""

    base_ref = base.get("ref") if isinstance(base.get("ref"), str) else ""
    return format_stale_base_warning(
        ahead_by=ahead_by,
        base_ref=base_ref,
        base_sha=base_sha,
        overlapping_files=overlapping,
        truncated=truncated,
    )


def _github_json(endpoint: str) -> dict[str, Any]:
    output = subprocess.check_output(
        ["gh", "api", endpoint, "--jq", _COMPARE_JQ_FILTER], text=True
    )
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
    except (
        OSError,
        KeyError,
        TypeError,
        ValueError,
        RecursionError,
        subprocess.CalledProcessError,
    ) as error:
        print(f"::warning::Stale-base overlap check skipped: {error}", file=sys.stderr)
    args.output.write_text(warning + ("\n" if warning else ""), encoding="utf-8")


if __name__ == "__main__":
    main()
