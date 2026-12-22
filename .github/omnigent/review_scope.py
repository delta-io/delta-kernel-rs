"""Interpret GitStack descriptions for review ranges and model input."""

from __future__ import annotations

import argparse
import json
import logging
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import NamedTuple

from markdown_utils import markdown_lines

_SHA = re.compile(r"[0-9a-f]{40}")
_STACK_HEADING = re.compile(
    r"^(?:#{1,6}\s+)?(?:\*\*)?(?:[^\w\s]+\s+)?Stacked PRs?(?:\*\*)?\s*#*\s*$",
    re.IGNORECASE,
)
_HORIZONTAL_RULE = re.compile(r" {0,3}(?:(?:-\s*){3,}|(?:\*\s*){3,}|(?:_\s*){3,})")
_PR_LINK = r"https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/pull/[0-9]+"
_INCREMENTAL_LINK = re.compile(
    rf"Use this \[link\]\({_PR_LINK}/files(?:/[0-9a-f.]+)?\) "
    r"to review (?:this PR's )?incremental changes\."
)
_STACK_ITEM = re.compile(
    rf"[ \t]*[-*] \[[^\]\n]+\]\({_PR_LINK}\)"
    rf"(?: \[\[Files changed\]\({_PR_LINK}/files(?:/[0-9a-f.]+)?\)\])?"
    r"(?: \[(?:MERGED|CLOSED)\])?(?: (?:<-|←|-) _?this PR_?| _?\(this PR\)_?)?"
)
_LOG = logging.getLogger(__name__)
RECOVERABLE_EXIT_CODE = 3


class RecoverableScopeError(ValueError):
    """Stack-description or ancestry issue where falling back to the GitHub base is possible."""


class ReviewScope(NamedTuple):
    """Resolved review base SHA and optional stack-scope fallback reason."""

    base_sha: str
    fallback_reason: str | None = None


def resolve_review_scope(
    metadata: dict,
    repository: str,
    get_json: Callable[[str], dict],
    *,
    fallback_to_base: bool = False,
) -> ReviewScope:
    """Resolve the review base SHA, optionally degrading recoverable stack errors to GitHub base.

    Invalid repository/SHA metadata, empty child diffs, and GitHub API failures always raise.
    When ``fallback_to_base`` is True, recoverable stack-description or ancestry errors fall back
    to ``metadata["base"]["sha"]`` and record the reason in ``fallback_reason``.
    """
    try:
        return ReviewScope(base_sha=resolve_review_base(metadata, repository, get_json))
    except RecoverableScopeError as error:
        if not fallback_to_base:
            raise
        github_base = _validate_sha(metadata["base"]["sha"], "PR base")
        _LOG.warning(
            "Review scope fallback: %s; reviewing PR diff against GitHub base %s",
            error,
            github_base,
        )
        return ReviewScope(base_sha=github_base, fallback_reason=str(error))


def resolve_review_base(
    metadata: dict,
    repository: str,
    get_json: Callable[[str], dict],
) -> str:
    """Return the review base SHA using the declared parent's GitHub ancestry.

    The description's git-stack list identifies the immediate parent PR; comparison links
    and branch labels do not select commits. Ordinary PRs and stack roots use the GitHub
    base. Children must inherit their parent's head; divergent histories require a stack
    sync because ancestry cannot distinguish an advanced parent from a rewritten one.
    Use the GitHub base when it contains the inherited parent head, or when both it and
    the child inherit the parent's merge result, including after squash merges.

    Raise RecoverableScopeError (a ValueError) for ambiguous or unlinked stack descriptions,
    divergent parent/child histories, or a base-branch merge that would inflate the scoped diff.
    Raise plain ValueError for empty child scopes or invalid metadata. API failures propagate
    instead of widening the review. The declared parent relationship remains author supplied;
    ancestry cannot establish its completeness.
    """
    if re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) is None:
        raise ValueError("invalid repository")
    head_sha = _validate_sha(metadata["head"]["sha"], "PR head")
    github_base = _validate_sha(metadata["base"]["sha"], "PR base")
    entry = _stack_entry(metadata.get("body") or "", repository, metadata["number"])
    if entry is None or entry[1] is None:
        reason = "ordinary PR" if entry is None else "stack root"
        _LOG.info("Review scope: %s; GitHub base %s", reason, github_base)
        return github_base

    parent_number = _parent_number(entry[1], repository)
    parent = get_json(f"repos/{repository}/pulls/{parent_number}")
    parent_head = _validate_sha(parent["head"]["sha"], "stack parent")
    if parent_head == github_base:
        _LOG.info("Review scope: GitHub base is parent PR #%s head %s", parent_number, github_base)
        return github_base

    def compare(base: str, head: str) -> dict:
        if base == head:
            return {"status": "identical", "merge_base_commit": {"sha": base}}
        result = get_json(f"repos/{repository}/compare/{base}...{head}")
        _validate_sha(result["merge_base_commit"]["sha"], "comparison merge base")
        if result["status"] not in {"ahead", "behind", "diverged", "identical"}:
            raise ValueError("invalid comparison status")
        return result

    def is_ancestor(base: str, head: str) -> bool:
        result = compare(base, head)
        return (
            result["status"] in {"ahead", "identical"}
            and result["merge_base_commit"]["sha"] == base
        )

    if parent.get("merged_at"):
        merge_sha = _validate_sha(parent["merge_commit_sha"], "parent merge")
        if is_ancestor(merge_sha, head_sha) and is_ancestor(merge_sha, github_base):
            _LOG.info(
                "Review scope: merged parent PR #%s; GitHub base %s", parent_number, github_base
            )
            return github_base

    parent_comparison = compare(parent_head, head_sha)
    review_base = parent_comparison["merge_base_commit"]["sha"]
    if review_base == head_sha:
        raise ValueError(
            "no child changes remain after the stack parent; sync the stack or update the parent link"
        )
    if parent_comparison["status"] != "ahead" or review_base != parent_head:
        raise RecoverableScopeError(
            "stack parent and child histories have diverged; sync the stack before reviewing"
        )
    boundary_fork = compare(github_base, review_base)["merge_base_commit"]["sha"]
    if boundary_fork == review_base:
        _LOG.info(
            "Review scope: parent PR #%s is already in GitHub base %s", parent_number, github_base
        )
        return github_base
    head_fork = compare(github_base, head_sha)["merge_base_commit"]["sha"]
    if head_fork != boundary_fork:
        raise RecoverableScopeError(
            "child merged base-branch changes absent from its parent; refresh the stack"
        )
    _LOG.info("Review scope: inherited parent PR #%s head %s", parent_number, review_base)
    return review_base


def strip_stack_navigation(body: str) -> str:
    """Remove a complete generated leading GitStack block before building review tasks.

    Preserve the original description if the block contains unrecognized text or has no divider.
    Commit-range selection uses the original description separately.
    """
    lines = body.splitlines(keepends=True)
    first = 0
    while first < len(lines) and not lines[first].strip():
        first += 1
    if first == len(lines) or not _STACK_HEADING.fullmatch(lines[first].strip()):
        return body
    has_item = False
    has_generated_link = False
    for index in range(first + 1, len(lines)):
        line = lines[index].rstrip("\r\n")
        if not line.strip():
            continue
        if re.fullmatch(r"\s*-{3,}\s*", line):
            if has_item and has_generated_link:
                return "".join(lines[index + 1:]).lstrip("\r\n")
            return body
        if _INCREMENTAL_LINK.fullmatch(line):
            has_generated_link = True
        elif _STACK_ITEM.fullmatch(line):
            has_item = True
            has_generated_link |= "[[Files changed]" in line
        elif not re.fullmatch(r"[ \t]*[-*] stack/[^\s]+", line):
            return body
    return body


def declared_parent_number(body: str, repository: str, pr_number: int) -> int | None:
    """Return the parent PR number the description's git-stack list declares, if any.

    Raise ValueError for a malformed or ambiguous stack description.
    """
    entry = _stack_entry(body, repository, pr_number)
    if entry is None or entry[1] is None:
        return None
    return int(_parent_number(entry[1], repository))


def _parent_number(parent_entry: str, repository: str) -> str:
    link = re.search(
        rf"\]\(https://github\.com/{re.escape(repository)}/pull/([0-9]+)\)", parent_entry
    )
    if link is None:
        raise RecoverableScopeError(
            "stack parent has no PR link; refresh the stack description"
        )
    return link[1]


def _stack_entry(body: str, repository: str, number: int) -> tuple[str, str | None] | None:
    current_link = re.compile(rf"\]\(https://github\.com/{re.escape(repository)}/pull/{number}\)")
    parents: list[tuple[int, str]] = []
    entry = None
    in_stack = False
    has_stack = False
    hidden_stack_fences: set[int] = set()
    fence_start = None
    root_indent = None
    for _, raw_line, fence_start in markdown_lines(body):
        line = raw_line.rstrip("\r\n")
        if fence_start is not None:
            if _STACK_HEADING.fullmatch(line):
                hidden_stack_fences.add(fence_start)
            continue
        if _STACK_HEADING.fullmatch(line):
            in_stack = True
            has_stack = True
            parents.clear()
            root_indent = None
            continue
        if re.match(r"^#{1,6}\s", line) or _HORIZONTAL_RULE.fullmatch(line):
            in_stack = False
            continue
        item = re.match(r"^([ \t]*)[-*]\s+(.+)", line)
        if not in_stack or item is None:
            continue
        indent = len(item[1].expandtabs())
        if root_indent is None:
            root_indent = indent
        elif indent <= root_indent:
            raise RecoverableScopeError(
                "ambiguous flat stack list; indent children beneath their parent"
            )
        while parents and parents[-1][0] >= indent:
            parents.pop()
        if current_link.search(item[2]):
            if entry is not None:
                raise RecoverableScopeError("multiple stack entries for the current PR")
            entry = (item[2], parents[-1][1] if parents else None)
        parents.append((indent, item[2]))
    if fence_start in hidden_stack_fences:
        raise RecoverableScopeError(
            "unclosed code fence hides a stack description; refresh the description"
        )
    if has_stack and entry is None:
        raise RecoverableScopeError("stack description has no entry for the current PR")
    return entry


def _validate_sha(value: str, label: str) -> str:
    if not isinstance(value, str) or _SHA.fullmatch(value) is None:
        raise ValueError(f"invalid {label} SHA")
    return value


def _github_json(endpoint: str) -> dict:
    fields = (
        "{status, merge_base_commit: {sha: .merge_base_commit.sha}}"
        if "/compare/" in endpoint
        else "{head: {sha: .head.sha}, merged_at, merge_commit_sha}"
    )
    return json.loads(subprocess.check_output(["gh", "api", endpoint, "--jq", fields], text=True))


def _main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metadata", type=Path, required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--fallback-to-base", action="store_true")
    parser.add_argument("--fallback-output", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    try:
        metadata = json.loads(args.metadata.read_text())
        scope = resolve_review_scope(
            metadata,
            args.repository,
            _github_json,
            fallback_to_base=args.fallback_to_base,
        )
    except RecoverableScopeError as error:
        print(
            f"Couldn't isolate this PR's changes: {error}. "
            "Refresh the stack description or sync the stack, then run /review.",
            file=sys.stderr,
        )
        raise SystemExit(RECOVERABLE_EXIT_CODE) from error
    except (KeyError, TypeError, ValueError, subprocess.CalledProcessError) as error:
        raise SystemExit(f"Cannot resolve PR review scope: {error}") from error
    if args.fallback_output is not None:
        args.fallback_output.write_text(scope.fallback_reason or "", encoding="utf-8")
    print(scope.base_sha)


if __name__ == "__main__":
    _main()
