"""Select how much code a repeat AI review must inspect.

The workflow supplies PR metadata, bot review history and the complete PR change patch. This
module finds the newest completed, trusted review's base/head marker and checks the GitHub
comparison from that head to the current head. Small, linear updates use that comparison;
missing evidence, changed merge bases, rewritten history and broad or contract-changing edits use the
complete patch. Callers can also force a full review after a redesign.

Selection returns a patch and scope instructions without replacing the complete publication
patch. The publisher stamps the main Conversation comment with the workflow revisions
only after delivering all findings. Incremental deleted-line findings
lose their coordinates so they remain visible without anchoring to the wrong PR-base line.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from collections.abc import Callable, Collection
from dataclasses import dataclass
from typing import Any

from review_diff import HUNK_HEADER, file_sections, same_path_header, section_paths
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
_HEADLINE = re.compile(
    r"\*\*\U0001F6D1 (\d+) Blockers? · \U0001F527 (\d+) Should Fix"
    r" · \U0001F4A1 (\d+) Nits?\*\*"
)


def metadata_fingerprint(title: str, body: str) -> str:
    """Return a deterministic SHA-256 digest of the PR title and cleaned description."""
    payload = json.dumps({"title": title, "body": body}, sort_keys=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def review_has_no_severe_findings(body: str) -> bool:
    """Return True when a completed review summary reports 0 Blockers and 0 Should Fixes."""
    if "Publication incomplete:" in body or "Finding counts unavailable." in body:
        return False
    counts = _HEADLINE.search(body)
    return counts is not None and int(counts[1]) == 0 and int(counts[2]) == 0


def revision_marker(base: str, head: str) -> str:
    """Record the validated review's base and head; reject malformed commit IDs."""
    if not all(_SHA.fullmatch(sha) for sha in (base, head)):
        raise ValueError("review revisions must be full lowercase commit SHAs")
    return f"<!-- ai-review-revision base={base} head={head} -->"


def latest_reviewed_entry(
    history: Any,
    trusted_bot_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
) -> tuple[str, str, dict[str, Any], str] | None:
    """Return the newest trusted, workflow-stamped (base, head, main_metadata, body) entry."""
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
        meta = metadata if isinstance(metadata, dict) else {}
        commit = meta.get("head_sha")
        timestamp = node.get("createdAt")
        if isinstance(timestamp, str):
            entries.append((timestamp, node, commit, meta))
    for node in _review_nodes(history):
        if not _is_marked_bot_entry(node, trusted_bot_logins):
            continue
        timestamp = node.get("submittedAt") or node.get("createdAt")
        if not isinstance(timestamp, str):
            continue
        commit = node.get("commit")
        entries.append(
            (timestamp, node, commit.get("oid") if isinstance(commit, dict) else None, {})
        )
    if not entries:
        return None
    _, node, commit, meta = max(entries, key=lambda entry: entry[0])
    markers = list(REVISION_MARKER.finditer(node["body"]))
    if len(markers) != 1:
        return None
    base, head = markers[0].groups()
    if commit != head:
        return None
    return base, head, meta, node["body"]


def latest_reviewed_revision(
    history: Any,
    trusted_bot_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
) -> tuple[str, str] | None:
    """Return the newest trusted, workflow-stamped base/head pair, or no baseline."""
    entry = latest_reviewed_entry(history, trusted_bot_logins)
    return (entry[0], entry[1]) if entry is not None else None


@dataclass(frozen=True)
class ReviewSelection:
    """The code assignment. The publisher always keeps both complete placement patches."""

    mode: str
    reason: str
    diff: str
    scope: str
    previous_head: str | None
    files: list[dict[str, Any]] | None = None
    file_count: int | None = None
    line_count: int | None = None
    declaration: str | None = None
    previous_clean: bool = False


_MAX_INCREMENTAL_LINES = 500

FULL_REASONS = {
    "explicit_full": "explicit full review requested",
    "no_baseline": "no complete trusted review baseline",
    "merge_base_changed": "the review merge base changed",
    "unverified_ancestry": "the reviewed head is not a verified ancestor",
    "nonlinear_history": "the update has merge commits or incomplete commit ancestry",
    "incomplete_files": "the comparison file list is unavailable or may be truncated",
    "missing_diff": "the incremental diff is unavailable",
    "comparison_unavailable": "the comparison could not be retrieved",
    "missing_metadata": "the comparison file metadata is incomplete",
    "file_limit": "the update spans more than 20 files",
    "dependency_or_wire": "the update changes dependencies or wire contracts",
    "move_or_deletion": "the update moves or removes a file",
    "ambiguous_diff": "the comparison patch is incomplete or inconsistent with its file list",
    "line_limit": f"the update changes more than {_MAX_INCREMENTAL_LINES} lines",
    "rust_declaration": "changed text matches a Rust declaration",
}


def review_merge_base(
    repository: str, base: str, head: str,
    compare: Callable[[str, str, str, bool], Any] | None = None,
) -> str | None:
    """Return the start of GitHub's three-dot patch, or None if it cannot be verified."""
    try:
        result = (compare or _compare)(repository, base, head, False)
    except (OSError, ValueError, subprocess.SubprocessError):
        return None
    if not isinstance(result, dict):
        return None
    tip = result.get("base_commit")
    fork = result.get("merge_base_commit")
    if not isinstance(tip, dict) or tip.get("sha") != base or not isinstance(fork, dict):
        return None
    sha = fork.get("sha")
    return sha if isinstance(sha, str) and _SHA.fullmatch(sha) else None


def select_review_diff(
    *,
    metadata: dict[str, Any],
    history: Any,
    full_diff: str,
    review_base_sha: str | None = None,
    trusted_bot_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
    force_full: bool = False,
    metadata_hash: str | None = None,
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

    entry = latest_reviewed_entry(history, trusted_bot_logins)
    previous_head = entry[1] if entry else None

    def full(reason: str, file_count=None, line_count=None, declaration=None) -> ReviewSelection:
        scope = f"Full PR review ({base}...{head}): {FULL_REASONS[reason]}."
        return ReviewSelection(
            "full", reason, full_diff, scope, previous_head,
            file_count=file_count, line_count=line_count, declaration=declaration,
        )

    if force_full:
        return full("explicit_full")
    if entry is None:
        return full("no_baseline")
    previous_base, previous_head, previous_meta, previous_body = entry
    fetch = compare or _compare
    if previous_base != base:
        previous_fork = review_merge_base(repository, previous_base, previous_head, fetch)
        current_fork = review_merge_base(repository, base, head, fetch)
        if previous_fork is None or current_fork is None:
            return full("comparison_unavailable")
        if previous_fork != current_fork:
            return full("merge_base_changed")
    if previous_head == head:
        if metadata_hash and previous_meta.get("metadata_hash") == metadata_hash:
            return ReviewSelection(
                "unchanged", "unchanged_revision_and_metadata", "",
                "No code or PR title/description changes since the previous review; "
                "skipping duplicate review.",
                previous_head,
                previous_clean=review_has_no_severe_findings(previous_body),
            )
        return ReviewSelection(
            "metadata_only", "unchanged_revision", "",
            "No code changes since the previous review. Check only the current PR title and "
            "description for material inaccuracies. Do not rediscover unchanged code issues.",
            previous_head,
        )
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
            return full("missing_diff", len(files))
    except (OSError, ValueError, TypeError, AttributeError, subprocess.SubprocessError):
        return full("comparison_unavailable")
    risk, line_count, declaration = major_change_reason(files, diff)
    if risk:
        return full(risk, len(files), line_count, declaration)
    return ReviewSelection(
        "incremental", "eligible_update", diff,
        (
            f"Incremental review ({previous_head}..{head}); current review base {base}. "
            "Focus new findings on this update and regressions in its affected callers and dependencies. "
            "Verify prior fixes using current source and review history. Unchanged code is available "
            "through the read-only source tools. Expand source inspection when a changed contract "
            "affects other paths; do not treat the smaller diff as proof that those paths are correct. "
            "Deleted lines refer to the prior "
            "reviewed head, so keep those findings in the review body. Only current head locations "
            "that also belong to the complete PR diff can be posted inline."
        ),
        previous_head,
        files=files, file_count=len(files), line_count=line_count,
    )


def publication_findings(findings: list[dict[str, Any]], mode: str) -> list[dict[str, Any]]:
    """Prepare validated findings for placement without changing the model's report."""
    result = []
    for finding in findings:
        if mode == "metadata_only":
            # The fix belongs in the PR text even if Docs cites a changed line as evidence.
            finding = dict(finding, path=None, line=None, side=None)
        elif mode == "incremental" and finding["side"] == "LEFT":
            # GitHub's LEFT side is the PR base. Keep the previous head's coordinates for
            # discussion identity and display, but never use them as an inline anchor.
            finding = dict(
                finding, previous_location=[finding["path"], finding["line"]],
                path=None, line=None, side=None,
            )
        result.append(finding)
    return result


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
        timeout=60,
    )
    # Text mode turns a lone carriage return into a new line, invalidating Git's hunk counts.
    return result.stdout.decode("utf-8") if diff else json.loads(result.stdout)


# Match only changed Rust lines. A single colon may introduce a type even when the type
# itself starts with a qualified path. A double colon after the identifier is a path separator.
_DECLARATION = re.compile(
    r"\b(?P<visibility>pub(?:\([^)]*\))?(?=\s|$))"
    r"|\b(?P<trait>trait\s)"
    r"|\b(?P<implementation>impl(?:\s|<))"
    r"|\b(?P<function>fn\s)"
    r"|^\s*(?P<field_or_parameter>(?:mut\s+)?(?:r#)?[A-Za-z_]\w*\s*:(?!:))"
    r"|^\s*(?P<return_type>(?:\)\s*)?->)"
)
DECLARATIONS = frozenset(_DECLARATION.groupindex)


def major_change_reason(
    files: list[dict[str, Any]], diff: str
) -> tuple[str | None, int | None, str | None]:
    """Return the first full-review reason, changed line count and Rust category when known."""
    if any(
        not isinstance(file, dict) or not isinstance(file.get("filename"), str)
        or not file["filename"] for file in files
    ):
        return "missing_metadata", None, None
    # GitHub supplies counts even when an earlier decision makes hunk parsing unnecessary.
    changes = [file.get("changes") for file in files]
    reported = sum(changes) if all(type(n) is int and n >= 0 for n in changes) else None
    if len(files) > 20:
        return "file_limit", reported, None
    if any(file["filename"].endswith(("Cargo.toml", "Cargo.lock", ".proto")) for file in files):
        return "dependency_or_wire", reported, None
    if any(file.get("status") in ("renamed", "removed") for file in files):
        return "move_or_deletion", reported, None

    remaining = {file["filename"]: file for file in files}
    if len(remaining) != len(files):
        return "ambiguous_diff", None, None
    count = 0
    declaration = None
    for section in file_sections(diff):
        old, path = section_paths(section)
        # Cross-check the diff header independently of ---/+++ and GitHub's comparison.
        header = section.partition("\n")[0]
        if not path or old not in (None, path) or same_path_header(header) != path:
            return "ambiguous_diff", None, None
        file = remaining.pop(path, None)
        status = "added" if old is None else "modified"
        if file is None or file.get("status") != status:
            return "ambiguous_diff", None, None
        parsed = _changed_lines(section)
        if parsed is None:
            return "ambiguous_diff", None, None
        lines, added = parsed
        # A replacement and two additions have the same total. Check each count GitHub supplies.
        counts = {"changes": len(lines), "additions": added, "deletions": len(lines) - added}
        for key, expected in counts.items():
            if key in file and (type(file[key]) is not int or file[key] != expected):
                return "ambiguous_diff", None, None
        count += len(lines)
        if path.endswith(".rs") and declaration is None:
            for line in lines:
                if match := _DECLARATION.search(line):
                    declaration = match.lastgroup
                    break
    if remaining:
        return "ambiguous_diff", None, None
    if count > _MAX_INCREMENTAL_LINES:
        return "line_limit", count, None
    if declaration:
        return "rust_declaration", count, declaration
    return None, count, None


def _changed_lines(section: str) -> tuple[list[str], int] | None:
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
