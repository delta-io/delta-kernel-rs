"""Aggregate reaction and reply feedback on published AI review inline findings."""

from __future__ import annotations

import argparse
import json
import re
from collections import defaultdict
from collections.abc import Collection
from pathlib import Path
from typing import Any

from inline_review import RULE_CITATION_RE
from markdown_utils import markdown_lines
from review_history import DEFAULT_TRUSTED_BOT_LOGINS
from review_publish import BOT_MARKER, split_finding_footer

_FINDING_METADATA_RE = re.compile(r"^<!-- ai-review-finding \{[^\n]*\} -->\s*")


def normalize_bot_login(login: Any) -> str:
    """Normalize a GitHub bot login by case-folding and stripping any ``[bot]`` suffix."""
    return login.casefold().removesuffix("[bot]") if isinstance(login, str) else ""


def is_ai_inline_finding(
    comment: dict[str, Any],
    trusted_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
) -> bool:
    """Return True if a PR review comment is a root AI review inline finding from a trusted bot."""
    if comment.get("in_reply_to_id") is not None:
        return False
    user = comment.get("user") or {}
    if user.get("type") != "Bot":
        return False
    normalized_trusted = {normalize_bot_login(login) for login in trusted_logins}
    if normalize_bot_login(user.get("login")) not in normalized_trusted:
        return False
    body = comment.get("body") or ""
    return body.lstrip().startswith(BOT_MARKER)


def extract_agents(body: str) -> list[str]:
    """Extract reviewer agent names from the trailing publication footer."""
    _, raised_by = split_finding_footer(body)
    if not raised_by:
        return ["unknown"]
    agents = [part.strip() for part in raised_by.split(",") if part.strip()]
    return agents or ["unknown"]


def extract_rules(body: str) -> list[str]:
    """Extract a standalone trailing rule citation (outside fenced code) from a finding body."""
    stripped, _ = split_finding_footer(body)
    stripped = stripped.lstrip().removeprefix(BOT_MARKER).lstrip()
    stripped = _FINDING_METADATA_RE.sub("", stripped)
    trailing_rule: str | None = None
    for _, line, fence in markdown_lines(stripped):
        if line.strip():
            if fence is None and RULE_CITATION_RE.fullmatch(line.rstrip("\r\n")):
                trailing_rule = line.rstrip("\r\n").split(":", 1)[1].strip()
            else:
                trailing_rule = None
    return [trailing_rule] if trailing_rule else []


def aggregate_feedback(
    comments: list[dict[str, Any]],
    trusted_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
) -> dict[str, Any]:
    """Aggregate reactions and non-bot replies across AI-rooted inline review threads."""
    ai_roots: dict[int, dict[str, Any]] = {}
    replies_by_root: dict[int, list[dict[str, Any]]] = defaultdict(list)

    for comment in comments:
        if is_ai_inline_finding(comment, trusted_logins) and isinstance(comment.get("id"), int):
            ai_roots[comment["id"]] = comment

    for comment in comments:
        parent_id = comment.get("in_reply_to_id")
        if parent_id in ai_roots:
            user = comment.get("user") or {}
            if user.get("type") != "Bot":
                replies_by_root[parent_id].append(comment)

    def empty_bucket() -> dict[str, int]:
        return {
            "findings": 0,
            "thumbs_up": 0,
            "thumbs_down": 0,
            "eyes": 0,
            "threads_with_replies": 0,
            "replies": 0,
        }

    totals = empty_bucket()
    by_agent: dict[str, dict[str, int]] = defaultdict(empty_bucket)
    by_rule: dict[str, dict[str, int]] = defaultdict(empty_bucket)

    def add_to(
        bucket: dict[str, int],
        up: int,
        down: int,
        eyes: int,
        replies: list[dict[str, Any]],
    ) -> None:
        bucket["findings"] += 1
        bucket["thumbs_up"] += up
        bucket["thumbs_down"] += down
        bucket["eyes"] += eyes
        if replies:
            bucket["threads_with_replies"] += 1
            bucket["replies"] += len(replies)

    for root_id, root in ai_roots.items():
        reactions = root.get("reactions") or {}
        up = int(reactions.get("+1") or 0)
        down = int(reactions.get("-1") or 0)
        eyes = int(reactions.get("eyes") or 0)
        replies = replies_by_root.get(root_id, [])
        body = root.get("body") or ""

        add_to(totals, up, down, eyes, replies)
        for agent in dict.fromkeys(extract_agents(body)):
            add_to(by_agent[agent], up, down, eyes, replies)
        for rule in dict.fromkeys(extract_rules(body)):
            add_to(by_rule[rule], up, down, eyes, replies)

    return {
        "totals": totals,
        "by_agent": dict(sorted(by_agent.items())),
        "by_rule": dict(sorted(by_rule.items())),
    }


def format_feedback_report(summary: dict[str, Any]) -> str:
    """Render aggregated feedback metrics as a Markdown report."""
    totals = summary["totals"]
    lines = [
        "## AI Review Feedback Summary",
        "",
        (
            f"- Findings: {totals['findings']} | "
            f"+1: {totals['thumbs_up']} | -1: {totals['thumbs_down']} | "
            f"eyes: {totals['eyes']} | "
            f"Threads with replies: {totals['threads_with_replies']} "
            f"({totals['replies']} replies)"
        ),
    ]

    def append_table(title: str, rows: dict[str, dict[str, int]]) -> None:
        if not rows:
            return
        lines.extend([
            "",
            f"### {title}",
            "",
            "| Name | Findings | +1 | -1 | eyes | Replied threads | Replies |",
            "|---|---:|---:|---:|---:|---:|---:|",
        ])
        for name, bucket in sorted(rows.items(), key=lambda item: (-item[1]["findings"], item[0])):
            lines.append(
                f"| `{name}` | {bucket['findings']} | {bucket['thumbs_up']} | "
                f"{bucket['thumbs_down']} | {bucket['eyes']} | "
                f"{bucket['threads_with_replies']} | {bucket['replies']} |"
            )

    append_table("By agent", summary["by_agent"])
    append_table("By rule", summary["by_rule"])
    return "\n".join(lines) + "\n"


def _main() -> None:
    default_logins = ", ".join(sorted(DEFAULT_TRUSTED_BOT_LOGINS))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Path to a single flattened JSON list of GitHub PR review comment objects.",
    )
    parser.add_argument(
        "--trusted-login",
        action="append",
        dest="trusted_logins",
        help=(
            f"Additional trusted bot login (repeatable; always includes {default_logins})."
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Print the aggregated summary as JSON instead of Markdown.",
    )
    args = parser.parse_args()
    comments = json.loads(args.input.read_text(encoding="utf-8"))
    if not isinstance(comments, list):
        raise SystemExit("Input JSON must be a list of PR review comment objects.")
    trusted = [*DEFAULT_TRUSTED_BOT_LOGINS, *(args.trusted_logins or [])]
    summary = aggregate_feedback(comments, trusted_logins=trusted)
    if args.as_json:
        print(json.dumps(summary, indent=2, sort_keys=True))
    else:
        print(format_feedback_report(summary), end="")


if __name__ == "__main__":
    _main()
