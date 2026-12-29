"""Validate the orchestrator's single report and identify GitHub-reviewable diff positions."""

from __future__ import annotations

import json
import re
from collections import Counter
from typing import Any

from review_diff import HUNK_HEADER, file_sections
from review_publish import FINDING_LABELS, FINDING_SEVERITIES, parse_finding_id
from reviewer_result import decode_json, validate_coordinates

PRIOR_COMMENT_LABEL = "Prior comment ID"
PRIOR_COMMENT_ID = re.compile(r"[1-9][0-9]*")
RULE_CITATION_RE = re.compile(r"Rule: rule_[0-9]{2,}")
_FORBIDDEN = re.compile(r"[\x00-\x08\x0b-\x1f\ud800-\udfff]|<!--\s*ai[-_]review[-_]", re.I)
_MAX_REPORT_CHARS = 60_000
_MAX_BODY_CHARS = 10_000


def validate_report(text: str) -> dict[str, Any]:
    """Reject the entire extracted response if any record is invalid.

    GitHub placement is a separate decision. A well-formed coordinate outside the placement
    patches still carries useful evidence for a file-level thread.
    """
    _validate_text(text, "report")
    try:
        report = decode_json(text)
    except ValueError:
        raise ValueError("Expected a single JSON object with unique keys") from None

    if not isinstance(report, dict) or report.keys() != {"assessment", "findings", "out_of_scope"}:
        raise ValueError("Expected only assessment, findings and out_of_scope")
    _validate_text(report["assessment"], "assessment")
    if not isinstance(report["findings"], list) or not isinstance(report["out_of_scope"], list):
        raise ValueError("Both finding groups must be arrays")

    counts = Counter()
    for index, finding in enumerate(report["findings"]):
        if not isinstance(finding, dict) or finding.keys() - {"target", "prior_comment_id"} != {
            "id", "path", "line", "side", "body"
        }:
            raise ValueError("Invalid finding fields")
        if "target" in finding and finding["target"] not in ("title", "description"):
            raise ValueError("Invalid PR text target")
        if "prior_comment_id" in finding and (
            not isinstance(finding["prior_comment_id"], str)
            or not PRIOR_COMMENT_ID.fullmatch(finding["prior_comment_id"])
        ):
            raise ValueError("Invalid prior comment ID")
        severity, number = parse_finding_id(finding["id"])
        counts[severity] += 1
        if number != str(counts[severity]):
            raise ValueError("Number findings consecutively from 1 per severity")
        if finding["path"] is not None:
            _validate_text(finding["path"], f"findings[{index}].path")
        validate_coordinates(finding)
        _validate_text(finding["body"], f"findings[{index}].body", limit=_MAX_BODY_CHARS)

    for index, note in enumerate(report["out_of_scope"]):
        if not isinstance(note, dict) or note.keys() != {"id", "severity", "body"}:
            raise ValueError("Invalid out-of-scope fields")
        if (
            note["id"] != f"OutOfScope{index + 1}"
            or note["severity"] not in FINDING_SEVERITIES.values()
        ):
            raise ValueError("Invalid out-of-scope ID or severity")
        _validate_text(note["body"], f"out_of_scope[{index}].body", limit=_MAX_BODY_CHARS)
    return report


def inline_prompt_instructions(marker: str) -> str:
    """Supply the successful response format and its per-run delimiters."""
    example = {
        "assessment": "The assertion can miss a regression. The helper issue predates this change.",
        "findings": [{
            "id": "ShouldFix1", "path": "kernel/src/example.rs", "line": 81, "side": "RIGHT",
            "body": (
                "An unrelated error passes the test.\n\nRaised by: test-coverage-reviewer\n"
                "Explanation: The assertion accepts any error.\n"
                "Suggested fix: Check the expected error variant."
            ),
        }],
        "out_of_scope": [{
            "id": "OutOfScope1", "severity": "Should Fix",
            "body": (
                "The helper drops a read error.\n\nRaised by: maintainer-claude-reviewer\n"
                "Explanation: The failure reproduces on the base in unchanged helper code.\n"
                "Suggested fix: Propagate the error in a follow-up."
            ),
        }],
    }
    return f"""
For a completed review, return one JSON object between the exact markers below. Put each
marker on its own line, first and last in your response. Use the keys shown in this
example. Do not add a Markdown report, a code fence around the object or a second copy.

<!-- AI_REVIEW_START_{marker} -->
{json.dumps(example, separators=(",", ":"))}
<!-- AI_REVIEW_END_{marker} -->

Write a nonempty assessment of review scope, conclusions and coverage gaps. Keep both arrays,
using [] for an empty group. Include each retained finding exactly once.
The assessment is informational. Put every request, suggestion and question in findings.
Use Question1, Question2, etc. for questions requiring human input. For a request about the
PR title or description alone, add "target": "title" or "target": "description" to the
finding. Omit target for code, file and test changes, even when the PR text mentions them.
History IDs are advisory. Copy the {PRIOR_COMMENT_LABEL} into "prior_comment_id" as a decimal
string only for the same issue at the same severity, path and current RIGHT line as the
prior comment. Omit it for new or uncertain matches and PR text.

- findings: encode the label in the ID ({", ".join(prefix + "1" for prefix in FINDING_LABELS)}).
  Use a repository-relative path without backticks, a positive integer line and RIGHT for added
  or context lines on the head, LEFT for deleted lines on the old side. Use three nulls if no relevant
  location fits. Preserve the actual evidence location in the body.
- out_of_scope: use OutOfScope1, OutOfScope2, etc. Choose the severity from
  {", ".join(FINDING_SEVERITIES.values())}. Include the location and scope rationale in the body.

Number records consecutively from 1 per ID prefix with no leading zeros. Use Markdown within
each nonempty body (up to {_MAX_BODY_CHARS} characters). Keep the entire JSON object within
{_MAX_REPORT_CHARS} characters. Python supplies counts, revision metadata and publication links.
Omit control characters except newlines and tabs from all fields. Cite reserved review markers
by name in prose. A literal marker in any field, including a Markdown code example, invalidates
the entire report.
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


def _validate_text(value: Any, field: str, *, limit: int = _MAX_REPORT_CHARS) -> None:
    # Check decoded strings too. Escapes can hide controls and runner-owned publication markers.
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} must be nonempty text")
    if len(value) > limit:
        raise ValueError(f"{field} exceeds {limit} characters")
    if _FORBIDDEN.search(value):
        raise ValueError(f"{field} contains a control character or reserved review marker")


def _diff_path(value: str) -> str | None:
    value = value.split("\t", 1)[0]
    if value == "/dev/null":
        return None
    if value.startswith(("a/", "b/")):
        value = value[2:]
    return value
