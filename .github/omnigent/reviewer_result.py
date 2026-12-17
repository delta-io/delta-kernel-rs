"""Validate the complete first-pass reply before Omnigent clips the parent's inbox preview."""

from __future__ import annotations

from collections import Counter
import hashlib
import json
import os
from pathlib import Path, PureWindowsPath
import re
from typing import Any

from prepare_reviewer import RULE_NAME, rule_assignments
from review_events import CHECKER_ROLE, record, roles

_FINDING_FIELDS = {
    "path", "line", "side", "severity", "scope", "issue", "evidence", "fix", "rule_id",
}
_MAX_RESULTS = 2048
_MAX_RESULT_BYTES = 16_384
_INBOX_CHARS = 12_000  # Omnigent runner.tool_dispatch._INBOX_OUTPUT_MAX_CHARS


def decode_json(text: str) -> Any:
    """Decode one JSON value without silently discarding repeated fields."""
    if not isinstance(text, str):
        raise ValueError("Expected JSON text")
    try:
        return json.loads(text, object_pairs_hook=_unique_fields, parse_constant=_invalid_constant)
    except RecursionError as error:
        raise ValueError("Excessive JSON nesting") from error


def validate_coordinates(finding: dict) -> None:
    """Require a complete repository-relative location or three explicit nulls."""
    if not {"path", "line", "side"} <= finding.keys():
        raise ValueError("Missing finding coordinates")
    path, line, side = finding["path"], finding["line"], finding["side"]
    if path is None and line is None and side is None:
        return
    if (
        not _text(path) or "\x00" in path or PureWindowsPath(path).anchor
        or any(part in ("", ".", "..") for part in path.split("/"))
        or type(line) is not int or line <= 0 or side not in ("LEFT", "RIGHT")
    ):
        raise ValueError("Invalid finding coordinates")


def validate_result(text: str) -> dict:
    """Validate all candidates and gaps together. Only the orchestrator judges coverage."""
    reply = decode_json(text)
    if not isinstance(reply, dict) or reply.keys() != {"findings", "coverage_gaps"}:
        raise ValueError("Expected only findings and coverage_gaps")
    gaps = reply["coverage_gaps"]
    if not isinstance(gaps, list) or not all(_text(gap) for gap in gaps):
        raise ValueError("Invalid coverage gaps")
    if not isinstance(reply["findings"], list):
        raise ValueError("Expected a findings array")
    for finding in reply["findings"]:
        if not isinstance(finding, dict) or finding.keys() != _FINDING_FIELDS:
            raise ValueError("Invalid candidate fields")
        validate_coordinates(finding)
        if finding["severity"] not in ("Blocker", "Should Fix", "Nit"):
            raise ValueError("Invalid candidate severity")
        if finding["scope"] not in ("in_scope", "out_of_scope", "uncertain"):
            raise ValueError("Invalid candidate scope")
        if not all(_text(finding[key]) for key in ("issue", "evidence", "fix")):
            raise ValueError("Expected nonempty issue, evidence and fix")
        rule = finding["rule_id"]
        if rule is not None and not (
            isinstance(rule, str) and RULE_NAME.fullmatch(rule)
        ):
            raise ValueError("Invalid rule ID")
    return reply


def validate_reviewer_result(event: dict) -> dict:
    """Suppress malformed first-pass replies without changing the runtime's task status."""
    request = event.get("request_data")
    if (
        event.get("type") != "tool_result" or event.get("target") != "sys_session_send"
        or not isinstance(request, dict) or request.get("name") != "sys_session_send"
    ):
        return {"result": "ALLOW"}
    # Delayed child replies use args. Immediate launch receipts carry the original arguments.
    args = request.get("args")
    if not isinstance(args, dict) or args.get("agent") not in roles():
        return {"result": "ALLOW"}
    role = args["agent"]
    data = event.get("data")
    text = data.get("result") if isinstance(data, dict) else None
    full = len(text) if isinstance(text, str) else 0
    preview = len(text[:_INBOX_CHARS].rstrip()) if full > _INBOX_CHARS else full
    # Redelivery after a transient policy error retains the child ID. A fresh retry changes it.
    child = args.get("conversation_id")
    attempt = hashlib.sha256(child.encode()).hexdigest() if _text(child) else None
    if role == CHECKER_ROLE:
        record("checker", attempt=attempt, full=full, preview=preview)
        return {"result": "ALLOW"}

    rules = Counter()
    unassigned = 0
    try:
        reply = validate_result(text)
        gaps = len(reply["coverage_gaps"])
    except ValueError:
        gaps = None
    else:
        allowed = rule_assignments()[role]
        # Store counts for trusted names only. Repeating a candidate adds no evidence.
        seen = set()
        for finding in reply["findings"]:
            rule = finding["rule_id"]
            if rule is None:
                continue
            if rule not in allowed:
                unassigned += 1
                continue
            key = (rule, finding["path"], finding["line"], finding["side"], finding["issue"])
            if key not in seen:
                seen.add(key)
                rules[rule] += 1
    record("result", role=role, attempt=attempt, valid=gaps is not None,
           rules=rules, unassigned=unassigned,
           gaps=gaps, full=full, preview=preview)
    if gaps is None:
        return {"result": "DENY", "reason": "invalid_result"}
    return {"result": "ALLOW"}


def observed_rules() -> dict[tuple[str, str], int]:
    """Count corroborating candidates without pooling separate attempts by the same role."""
    attempts = {}
    ambiguous = set()
    path = os.getenv("REVIEW_RESULTS")
    try:
        if not path:
            raise ValueError
        # A partial log can hide a conflicting retry. Check EOF even at the record limit.
        with Path(path).open("rb") as stream:
            for index in range(_MAX_RESULTS + 1):
                line = stream.readline(_MAX_RESULT_BYTES + 1)
                if not line:
                    break
                if (index == _MAX_RESULTS or len(line) > _MAX_RESULT_BYTES
                        or not line.endswith(b"\n")):
                    raise ValueError
                event = decode_json(line.decode())
                if not isinstance(event, dict) or event.get("event") != "result":
                    raise ValueError
                if event.get("valid") is False:
                    continue
                role = event.get("role")
                attempt, counts = event.get("attempt"), event.get("rules")
                if (event.get("valid") is not True or not isinstance(role, str)
                        or role not in rule_assignments()):
                    raise ValueError
                if (not isinstance(attempt, str) or not re.fullmatch("[a-f0-9]{64}", attempt)
                        or not isinstance(counts, dict)
                        or attempts.setdefault(role, (attempt, counts)) != (attempt, counts)):
                    ambiguous.add(role)
    except (OSError, ValueError):
        print("::warning::Reviewer evidence unavailable or incomplete. Omitting all rule links.")
        return {}
    return {
        (role, name): count
        for role, (_, counts) in attempts.items() if role not in ambiguous
        for name, count in counts.items() if type(count) is int and count > 0
    }


def _text(value: Any) -> bool:
    return (
        isinstance(value, str) and bool(value.strip()) and not re.search(r"[\ud800-\udfff]", value)
    )


def _unique_fields(pairs: list) -> dict:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Repeated JSON field")
    return fields


def _invalid_constant(token: str) -> None:
    raise ValueError("Invalid JSON number")
