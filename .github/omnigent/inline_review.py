"""Validate the orchestrator's single report and identify GitHub-reviewable diff positions."""

from __future__ import annotations

import json
import re
from collections import Counter
from typing import Any

from markdown_utils import markdown_lines
from prepare_reviewer import RULE_NAME, rule_assignments
from review_diff import HUNK_HEADER, file_sections
from review_publish import parse_finding_id
from reviewer_result import decode_json, validate_coordinates

RULE_CITATION_RE = re.compile(r"Rule: rule_[0-9]{2,}")
_RULE_ID = r"(?:rule_[0-9]+|[A-Z][A-Z0-9_]+)"
_LINK_TITLE = r"""(?:"[^"\n]*"|'[^'\n]*'|\([^()\n]*\))"""
_RULE_LINK = (
    r"\[[^\]\r\n]+\]"
    rf"(?:\[[^\]\r\n]*\]|\((?:<[^<>\r\n]*>|[^\s\[\]]*)(?:[ \t]+{_LINK_TITLE})?\))?"
)
_CITATION = rf"(?:{_RULE_ID}|\*\*{_RULE_ID}\*\*|{_RULE_LINK})"
_RULE_FOOTER = re.compile(
    rf"(?i:Rule:|\*\*Rule:\*\*|\*\*Rule\*\*:)[ \t]+{_CITATION}(?:[ \t]*,[ \t]*{_CITATION})*"
)
_FORBIDDEN = re.compile(r"[\x00-\x08\x0b-\x1f\ud800-\udfff]|<!--\s*ai[-_]review[-_]", re.I)
_MAX_REPORT_CHARS = 60_000
_MAX_BODY_CHARS = 10_000


def validate_report(text: str) -> dict[str, Any]:
    """Reject the entire extracted response if any record is invalid.

    GitHub placement is a separate decision. A well-formed coordinate outside the placement
    patches still carries useful evidence for a Conversation comment.
    """
    _validate_text(text)
    try:
        report = decode_json(text)
    except ValueError:
        raise ValueError("Expected a single JSON object with unique keys") from None

    if not isinstance(report, dict) or report.keys() != {"assessment", "findings", "out_of_scope"}:
        raise ValueError("Expected only assessment, findings and out_of_scope")
    _validate_text(report["assessment"])
    if not isinstance(report["findings"], list) or not isinstance(report["out_of_scope"], list):
        raise ValueError("Both finding groups must be arrays")

    counts = Counter()
    for finding in report["findings"]:
        if not isinstance(finding, dict) or finding.keys() != {
            "id", "path", "line", "side", "body", "sources"
        }:
            raise ValueError("Invalid finding fields")
        severity, number = parse_finding_id(finding["id"])
        counts[severity] += 1
        if number != str(counts[severity]):
            raise ValueError("Number findings consecutively from 1 per severity")
        validate_coordinates(finding)
        if finding["path"] is not None:
            _validate_text(finding["path"])
        _validate_finding(finding)

    for index, note in enumerate(report["out_of_scope"], 1):
        if not isinstance(note, dict) or note.keys() != {"id", "severity", "body", "sources"}:
            raise ValueError("Invalid out-of-scope fields")
        if note["id"] != f"OutOfScope{index}" or note["severity"] not in (
            "Blocker", "Should Fix", "Nit"
        ):
            raise ValueError("Invalid out-of-scope ID or severity")
        _validate_finding(note)
    return report


def inline_prompt_instructions(marker: str) -> str:
    """Supply the successful response format and its per-run delimiters."""
    example = {
        "assessment": "The assertion can miss a regression. The helper issue predates this change.",
        "findings": [{
            "id": "ShouldFix1", "path": "kernel/src/example.rs", "line": 81, "side": "RIGHT",
            "sources": [{"reviewer": "test-coverage-reviewer", "rule_id": None}],
            "body": (
                "An unrelated error passes the test.\n\n"
                "Explanation: The assertion accepts any error.\n"
                "Suggested fix: Check the expected error variant."
            ),
        }],
        "out_of_scope": [{
            "id": "OutOfScope1", "severity": "Should Fix",
            "sources": [{"reviewer": "maintainer-claude-reviewer", "rule_id": None}],
            "body": (
                "The helper drops a read error.\n\n"
                "Explanation: The failure reproduces on the base in unchanged helper code.\n"
                "Suggested fix: Propagate the error in a follow-up."
            ),
        }],
    }
    return f"""
For a completed review, return one JSON object between the exact markers below. Put each
marker on its own line, first and last in your response. Use exactly the keys shown in this
example. Do not add a Markdown report, a code fence around the object or a second copy.

<!-- AI_REVIEW_START_{marker} -->
{json.dumps(example, separators=(",", ":"))}
<!-- AI_REVIEW_END_{marker} -->

Write a nonempty assessment of review scope, conclusions and coverage gaps. Keep both arrays,
using [] for an empty group. Include each retained finding exactly once.

- findings: encode severity in the ID (Blocker1, ShouldFix1 or Nit1). Use a repository-relative
  path without backticks, a positive integer line and RIGHT for added or context lines on the
  head, LEFT for deleted lines on the old side. Use three nulls for PR text or if no changed-line
  location fits. Preserve the actual evidence location in the body.
- out_of_scope: use OutOfScope1, OutOfScope2, etc. Set severity to Blocker, Should Fix or Nit.
  Include the location and scope rationale in the body.

- sources: for each finding and note, list every distinct first-pass reviewer and primary
  rule_id pair, using null for a general finding. Python writes the attribution and links.

Number records consecutively from 1 per ID prefix with no leading zeros. Use Markdown within
each nonempty body (up to {_MAX_BODY_CHARS} characters). Keep the entire JSON object within
{_MAX_REPORT_CHARS} characters. Python supplies counts, revision metadata and publication links.
Omit reserved review markers and control characters except newlines and tabs from all fields.
"""


def diff_positions(diff: str) -> set[tuple[str, int, str]]:
    """Return GitHub-reviewable ``(path, line, side)`` positions from a diff."""
    positions: set[tuple[str, int, str]] = set()
    old_path: str | None = None
    new_path: str | None = None
    old_line: int | None = None
    new_line: int | None = None
    in_hunk = False

    # Git ends a line only at a newline. `str.splitlines` also breaks at form feeds and other
    # separators, which would shift every later position.
    for raw_line in diff.removesuffix("\n").split("\n"):
        if raw_line.startswith("diff --git "):
            old_path = None
            new_path = None
            old_line = None
            new_line = None
            in_hunk = False
            continue
        if not in_hunk and raw_line.startswith("--- "):
            old_path = _diff_path(raw_line[4:])
            continue
        if not in_hunk and raw_line.startswith("+++ "):
            new_path = _diff_path(raw_line[4:])
            continue

        hunk = HUNK_HEADER.match(raw_line)
        if hunk:
            old_line = int(hunk.group(1))
            new_line = int(hunk.group(3))
            in_hunk = True
            continue
        if old_line is None or new_line is None:
            continue
        if raw_line.startswith("\\ No newline at end of file"):
            continue

        review_path = new_path or old_path
        if review_path is None:
            continue
        if raw_line.startswith("+"):
            positions.add((review_path, new_line, "RIGHT"))
            new_line += 1
        elif raw_line.startswith("-"):
            positions.add((review_path, old_line, "LEFT"))
            old_line += 1
        else:
            positions.add((review_path, new_line, "RIGHT"))
            old_line += 1
            new_line += 1

    return positions


def diff_sections(diff: str) -> dict[str, str]:
    """Return each file's unified diff section, keyed by its review path."""
    sections = {}
    for section in file_sections(diff):
        old = re.search(r"^--- (.+)$", section, re.MULTILINE)
        new = re.search(r"^\+\+\+ (.+)$", section, re.MULTILINE)
        path = _diff_path(new[1]) if new else None
        if path is None and old:
            path = _diff_path(old[1])
        if path is not None:
            sections[path] = section
    return sections


def _validate_finding(finding: dict) -> None:
    _validate_text(finding["body"], limit=_MAX_BODY_CHARS)
    # Only the publisher supplies attribution. Keep citations quoted as technical evidence.
    lines = []
    trailing_rule = None
    for _, line, fence in markdown_lines(finding["body"]):
        if fence is None and re.match(r"^(?:\*\*)?Raised by(?:\*\*)?:", line, re.I):
            continue
        if line.strip():
            if fence is not None or not _RULE_FOOTER.fullmatch(line.rstrip()):
                trailing_rule = None
            elif trailing_rule is None:
                trailing_rule = len(lines)
        lines.append(line)
    body = "".join(lines[:trailing_rule]).rstrip()
    if not body:
        raise ValueError("Expected finding evidence")
    finding["body"] = body
    sources = finding["sources"]
    if not isinstance(sources, list) or not sources:
        raise ValueError("Expected at least one reporting reviewer")
    for source in sources:
        if not isinstance(source, dict) or source.keys() != {"reviewer", "rule_id"}:
            raise ValueError("Invalid source fields")
        role, rule = source["reviewer"], source["rule_id"]
        if not isinstance(role, str) or role not in rule_assignments():
            raise ValueError("Unknown first-pass reviewer")
        if rule is not None and not (isinstance(rule, str) and RULE_NAME.fullmatch(rule)):
            raise ValueError("Invalid rule name")


def _validate_text(value: Any, *, limit: int = _MAX_REPORT_CHARS) -> None:
    # Check decoded strings too. Escapes can hide controls and runner-owned publication markers.
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise ValueError("Missing, empty or oversized report text")
    if _FORBIDDEN.search(value):
        raise ValueError("Unsupported control character or reserved review marker")


def _diff_path(value: str) -> str | None:
    value = value.split("\t", 1)[0]
    if value == "/dev/null":
        return None
    if value.startswith(("a/", "b/")):
        value = value[2:]
    return value
