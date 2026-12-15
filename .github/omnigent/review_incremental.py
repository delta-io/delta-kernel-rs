"""Select how much code a repeat AI review must inspect.

The workflow supplies PR metadata, bot review history and the complete PR change patch. This
module finds the newest completed, trusted review's base/head marker and checks the GitHub
comparison from that head to the current head. Small, linear updates use that comparison;
missing evidence, changed bases, rewritten history and broad or contract-changing edits use the
complete patch. Callers can also force a full review after a redesign.

Selection returns a patch and scope instructions without replacing the complete publication
patch. The workflow stamps validated output; the publisher copies that stamp to a
main Conversation comment only after delivering all findings. Incremental deleted-line findings
lose their coordinates so they remain visible without anchoring to the wrong PR-base line.
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Callable, Collection
from dataclasses import dataclass
from typing import Any

from review_history import (
    DEFAULT_TRUSTED_BOT_LOGINS,
    _is_marked_bot_entry,
    _issue_comment_nodes,
    _review_nodes,
)
from review_publish import BOT_MARKER, REVISION_MARKER

_SHA = re.compile(r"[0-9a-f]{40}")
_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_MAIN_COMMENT = re.compile(
    rf"^{re.escape(BOT_MARKER)}\s*<!-- ai-review-main (\{{[^\n]*\}}) -->"
)


def revision_marker(base: str, head: str) -> str:
    """Record the validated review's base and head; reject malformed commit IDs."""
    if not all(_SHA.fullmatch(sha) for sha in (base, head)):
        raise ValueError("review revisions must be full lowercase commit SHAs")
    return f"<!-- ai-review-revision base={base} head={head} -->"


def latest_reviewed_revision(
    history: Any,
    trusted_bot_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
) -> tuple[str, str] | None:
    """Return the newest trusted, workflow-stamped base/head pair, or no baseline."""
    entries = []
    for node in _issue_comment_nodes(history):
        if not _is_marked_bot_entry(node, trusted_bot_logins):
            continue
        match = _MAIN_COMMENT.match(node["body"].lstrip())
        if match is None:
            continue
        try:
            metadata = json.loads(match[1])
        except ValueError:
            metadata = None
        commit = metadata.get("head_sha") if isinstance(metadata, dict) else None
        timestamp = node.get("createdAt")
        if isinstance(timestamp, str):
            entries.append((timestamp, node, commit))
    for node in _review_nodes(history):
        if not _is_marked_bot_entry(node, trusted_bot_logins):
            continue
        timestamp = node.get("submittedAt") or node.get("createdAt")
        if not isinstance(timestamp, str):
            continue
        commit = node.get("commit")
        entries.append((timestamp, node, commit.get("oid") if isinstance(commit, dict) else None))
    if not entries:
        return None
    _, node, commit = max(entries, key=lambda entry: entry[0])
    markers = list(REVISION_MARKER.finditer(node["body"]))
    if len(markers) != 1:
        return None
    base, head = markers[0].groups()
    if commit != head:
        return None
    return base, head


@dataclass(frozen=True)
class ReviewSelection:
    """The code assignment. The publisher always keeps both complete placement patches."""

    mode: str
    reason: str
    diff: str
    scope: str
    previous_head: str | None
    files: list[dict[str, Any]] | None = None


FULL_REASONS = {
    "explicit_full": "explicit full review requested",
    "no_baseline": "no complete trusted review baseline",
    "base_changed": "the target base changed",
    "unverified_ancestry": "the reviewed head is not a verified ancestor",
    "nonlinear_history": "the update has merge commits or incomplete commit ancestry",
    "incomplete_files": "the comparison file list is unavailable or may be truncated",
    "missing_diff": "the incremental diff is unavailable",
    "comparison_unavailable": "the comparison could not be retrieved",
    "missing_metadata": "the comparison file metadata is incomplete",
    "file_limit": "the update spans more than 20 files",
    "structural_change": "the update changes dependencies, wire contracts, or file structure",
    "line_limit": "the update changes more than 200 lines",
    "rust_declaration": "changed text matches a Rust declaration",
}


def select_review_diff(
    *,
    metadata: dict[str, Any],
    history: Any,
    full_diff: str,
    review_base_sha: str | None = None,
    trusted_bot_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
    force_full: bool = False,
    compare: Callable[[str, str, str, bool], Any] | None = None,
) -> ReviewSelection:
    """Select the first applicable mode and record why it was selected.

    Fall back to a full review on uncertainty.

    ``compare`` fetches a GitHub comparison as JSON or a diff. It can raise an exception when
    unavailable; the full PR diff remains the fallback. Publication must always use ``full_diff``.
    """
    base = review_base_sha or metadata["base"]["sha"]
    head = metadata["head"]["sha"]
    repository = metadata["base"]["repo"]["full_name"]
    if not all(isinstance(sha, str) and _SHA.fullmatch(sha) for sha in (base, head)):
        raise ValueError("PR revisions must be full lowercase commit SHAs")
    if not isinstance(repository, str) or not _REPOSITORY.fullmatch(repository):
        raise ValueError("invalid PR repository")

    previous = latest_reviewed_revision(history, trusted_bot_logins)
    previous_head = previous[1] if previous else None

    def full(reason: str) -> ReviewSelection:
        scope = f"Full PR review ({base}...{head}): {FULL_REASONS[reason]}."
        return ReviewSelection("full", reason, full_diff, scope, previous_head)

    if force_full:
        return full("explicit_full")
    if previous is None:
        return full("no_baseline")
    previous_base, previous_head = previous
    if previous_base != base:
        return full("base_changed")
    if previous_head == head:
        return ReviewSelection(
            "metadata_only", "unchanged_revision", "",
            "No code changes since the previous review. Check only the current PR title and "
            "description for material inaccuracies. Do not rediscover unchanged code issues.",
            previous_head,
        )
    fetch = compare or _compare
    try:
        comparison = fetch(repository, previous_head, head, False)
        if (
            not isinstance(comparison, dict)
            or comparison.get("status") != "ahead"
            or (comparison.get("merge_base_commit") or {}).get("sha") != previous_head
            or (comparison.get("base_commit") or {}).get("sha") != previous_head
        ):
            return full("unverified_ancestry")
        commits = comparison.get("commits")
        if (
            not isinstance(commits, list)
            or not commits
            or comparison.get("total_commits") != len(commits)
            or any(
                not isinstance(commit, dict)
                or not isinstance(commit.get("parents"), list)
                or len(commit["parents"]) != 1
                for commit in commits
            )
        ):
            return full("nonlinear_history")
        files = comparison.get("files")
        if not isinstance(files, list) or len(files) >= 300:
            return full("incomplete_files")
        diff = fetch(repository, previous_head, head, True)
        if not isinstance(diff, str) or (files and not diff.strip()):
            return full("missing_diff")
    except (OSError, ValueError, TypeError, AttributeError, subprocess.SubprocessError):
        return full("comparison_unavailable")
    risk = major_change_reason(files, diff)
    if risk:
        return full(risk)
    return ReviewSelection(
        "incremental", "eligible_update", diff,
        (
            f"Incremental review ({previous_head}..{head}); the PR base remains {base}. "
            "Focus new findings on this update and regressions in its affected callers and dependencies. "
            "Verify prior fixes using current source and review history. Unchanged code is available "
            "through the read-only source tools. Expand source inspection when a changed contract "
            "affects other paths; do not treat the smaller diff as proof that those paths are correct. "
            "Deleted lines refer to the prior "
            "reviewed head, so keep those findings in the review body. Only current head locations "
            "that also belong to the complete PR diff can be posted inline."
        ),
        previous_head,
        files,
    )


def stamp_complete_review(review: str, base: str, head: str) -> str:
    """Replace supplied revision markers with the validated review's base and head."""
    review = REVISION_MARKER.sub("", review).strip()
    return review + "\n\n" + revision_marker(base, head)


def publication_findings(findings: list[dict[str, Any]], mode: str) -> list[dict[str, Any]]:
    """Keep PR text findings and previous-head deletions in Conversation."""
    # A line cited as evidence for a title or description error is not the subject of the fix.
    # Incremental LEFT lines refer to the previous reviewed head, not GitHub's PR base.
    return [
        {**finding, "path": None, "line": None, "side": None}
        if isinstance(finding, dict) and (
            mode == "metadata_only" or (mode == "incremental" and finding.get("side") == "LEFT")
        ) else finding
        for finding in findings
    ]


def _compare(repository: str, base: str, head: str, diff: bool) -> Any:
    result = subprocess.run(
        [
            "gh",
            "api",
            f"repos/{repository}/compare/{base}...{head}",
            "-H",
            "Accept: application/vnd.github.v3.diff"
            if diff
            else "Accept: application/vnd.github+json",
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return result.stdout if diff else json.loads(result.stdout)


def major_change_reason(files: list[dict[str, Any]], diff: str) -> str | None:
    """Conservatively send broad or contract-changing updates through a full review.

    These signals cannot identify every redesign; callers must also expose a full-review override.
    """
    if any(
        not isinstance(file, dict) or not isinstance(file.get("filename"), str) for file in files
    ):
        return "missing_metadata"
    if len(files) > 20:
        return "file_limit"
    if any(
        file["filename"].endswith(("Cargo.toml", "Cargo.lock", ".proto"))
        or file.get("status") in {"renamed", "removed"}
        for file in files
    ):
        return "structural_change"
    changed = [
        line[1:]
        for line in diff.splitlines()
        if line.startswith(("+", "-")) and not line.startswith(("+++", "---"))
    ]
    if len(changed) > 200:
        return "line_limit"
    if any(
        re.search(r"\b(pub(?:\([^)]*\))?\s+|trait\s+|impl(?:\s|<)|(?:async\s+)?fn\s)", line)
        for line in changed
    ):
        return "rust_declaration"
    if any(re.match(r"\s*(?:[A-Za-z_]\w*\s*:|\)\s*->)", line) for line in changed):
        return "rust_declaration"
    return None
