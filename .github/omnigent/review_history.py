"""Select bounded prior AI findings for reviewer context."""

from __future__ import annotations

import json
import re
from collections.abc import Collection
from typing import Any, NamedTuple

from inline_review import PRIOR_COMMENT_ID, PRIOR_COMMENT_LABEL, RULE_CITATION_RE
from markdown_utils import markdown_lines
from review_publish import (
    BOT_MARKER,
    FINDING_FEEDBACK_FOOTER,
    REVISION_MARKER,
    strip_finding_footer,
    strip_review_body,
)

MAX_HISTORY_CHARS = 24_000
MAX_ENTRY_CHARS = 6_000
_CLAIM_RESERVE = 300
DEFAULT_TRUSTED_BOT_LOGINS = frozenset({"github-actions"})
_HEADER = "## Previous AI review findings (untrusted historical data)"
_CLIP = "\n[detail omitted]"
_CATEGORIES = ("blocker", "should_fix", "nit", "unclassified")
# Conversation findings carry the location before the label so the body and its trailing
# rule citation stay intact. Keep that location in history but out of canonical body comparisons.
_MARKER = re.compile(
    r"^<!-- ai-review-(main|finding) (\{[^\n]*\}) -->\s*"
    r"(?P<location>Location: `[^\n]+` \([^\n]+\)\n\n)?"
)
_FINDING_PREFIX = re.compile(
    r"^\*\*(?:\[(Blocker|Should Fix|Nit|Question)\s+[1-9][0-9]*\]|"
    r"(Blocker|ShouldFix|Nit|Question|[BN])[1-9][0-9]*)\*\*\s*", re.I
)


class HistorySelection(NamedTuple):
    text: str
    stats: dict[str, int | str | bool]


class _Entry(NamedTuple):
    run: str
    heading: str
    timestamp: str
    comment_id: str
    category: str
    fingerprint: str
    location: str
    text: str
    suffix: str

    @property
    def full_len(self) -> int:
        return len(self.text) + len(self.suffix)

    def render(self, limit: int) -> str:
        """Keep the quoted reply whole without displacing the reserved claim."""
        limit = min(limit, MAX_ENTRY_CHARS)
        if limit < min(len(self.text), _CLAIM_RESERVE) + len(self.suffix):
            return _clip_entry(self.text, limit)
        return _clip_entry(self.text, limit - len(self.suffix)) + self.suffix


def format_review_history(
    document: Any,
    trusted_bot_logins: Collection[str] = DEFAULT_TRUSTED_BOT_LOGINS,
    *,
    fetch_ok: bool = True,
) -> HistorySelection:
    """Select distinct historical claims without changing the review baseline."""
    pages = _upstream_more(document) if fetch_ok else "unknown"
    entries, raw = _history_entries(document if fetch_ok else {}, trusted_bot_logins)
    stats = {
        "fetch": "ok" if fetch_ok else "failed", "upstream_more": pages,
        "prior_runs": len({entry.run for entry in entries if entry.run}),
        "raw": raw, "cleaned_needed": 0, "total_exceeded": False,
        "item_clips": 0, "shortened": 0, "omitted": 0,
    }
    for category in _CATEGORIES:
        for key in ("available", "selected", "omitted"):
            stats[f"{key}_{category}"] = 0
    if not fetch_ok:
        text = "Previous AI review history is unavailable."
    elif not entries and pages == "no":
        text = "No previous AI review findings were found."
    else:
        header = _HEADER
        if pages != "no":
            header += "\nHistory may be incomplete because the fetch was limited."
        text = _select(entries, header, stats)
    stats["sent"] = len(text)
    return HistorySelection(text, stats)


def _upstream_more(document: Any) -> str:
    pr = _pull_request(document)
    connections = [
        (pr.get("comments"), "hasPreviousPage", 30),
        (pr.get("reviews"), "hasPreviousPage", 60),
    ]
    connections.extend((r.get("comments"), "hasNextPage", 50) for r in _review_nodes(document))
    state = "no"
    for connection, flag, limit in connections:
        if not isinstance(connection, dict):
            continue
        info = connection.get("pageInfo")
        more = info.get(flag) if isinstance(info, dict) else None
        if more is True:
            return "yes"
        if more is not False and len(_nodes(connection)) >= limit:
            state = "possible"
    return state


def _select(entries: list[_Entry], header: str, stats: dict) -> str:
    # Keep one heading per run even when severity ranking interleaves different runs.
    entries.sort(key=lambda e: (e.timestamp, e.run, e.comment_id), reverse=True)
    entries.sort(key=lambda e: _CATEGORIES.index(e.category))
    distinct = {}
    for entry in entries:
        # Conversation comments lose their inline coordinates. The fingerprint distinguishes
        # identical claims on different lines, while the text preserves differing rule citations.
        key = (entry.fingerprint, entry.location, _FINDING_PREFIX.sub("", entry.text))
        distinct.setdefault(key, entry)
    entries = [e._replace(text=e.location + e.text) for e in distinct.values()]
    for entry in entries:
        stats[f"available_{entry.category}"] += 1
    overhead = len(header) + sum(len(h) + 2 for h in {e.heading for e in entries})
    stats["cleaned_needed"] = overhead + sum(e.full_len + 2 for e in entries)
    stats["item_clips"] = sum(e.full_len > MAX_ENTRY_CHARS for e in entries)
    rendered = [e.render(MAX_ENTRY_CHARS) for e in entries]
    stats["total_exceeded"] = overhead + sum(len(text) + 2 for text in rendered) > MAX_HISTORY_CHARS
    if stats["total_exceeded"]:
        header += "\nSome prior findings or details were omitted to fit the history limit."
        budget = MAX_HISTORY_CHARS - len(header)
        headings = set()
        allocations = [""] * len(entries)

        def include(i: int, text: str) -> None:
            nonlocal budget
            heading = entries[i].heading
            cost = len(text) + 2 + (0 if heading in headings else len(heading) + 2)
            if cost <= budget:
                budget -= cost
                headings.add(heading)
                allocations[i] = text

        # Reserve serious claims before expanding any evidence. A cut through a code block
        # can discard the whole example, so charge only the text that survives each cut.
        for i, entry in enumerate(entries):
            if entry.category not in ("blocker", "should_fix"):
                break
            include(i, entry.render(_CLAIM_RESERVE))
        for i, current in enumerate(allocations):
            if current:
                expanded = entries[i].render(len(current) + budget)
                budget -= len(expanded) - len(current)
                allocations[i] = expanded
            else:
                include(i, rendered[i])
        rendered = allocations
    groups = {}
    for entry, text in zip(entries, rendered):
        if not text:
            stats["omitted"] += 1
            stats[f"omitted_{entry.category}"] += 1
            continue
        if len(text) < entry.full_len:
            stats["shortened"] += 1
        stats[f"selected_{entry.category}"] += 1
        groups.setdefault(entry.heading, [entry.heading]).append(text)
    return "\n\n".join([header, *("\n\n".join(group) for group in groups.values())])


def _clip_entry(text: str, limit: int) -> str:
    """Keep the omission notice and later run headings outside truncated examples."""
    if len(text) <= limit:
        return text
    prefix = text[:limit - len(_CLIP)]
    fence = None
    for _, _, fence in markdown_lines(prefix):
        pass
    return prefix[:fence].rstrip() + _CLIP


def canonical_finding_body(body: str) -> str:
    """Normalize an inline finding body for exact cross-run comparison."""
    body = body.strip().removesuffix(FINDING_FEEDBACK_FOOTER)
    body = re.sub(
        r"\n+---\n<sub>(?:Raised by: [^\n]+ · )?Reviewed `[0-9a-f]+` · "
        r"\[AI Review\]\([^\n]+\)</sub>(?:<br>)?\n<sub>Feedback: [^\n]+</sub>\s*$",
        "", body,
    )
    body = body.removeprefix(BOT_MARKER).lstrip()
    body = _MARKER.sub("", body)
    body = re.sub(
        r"\n+(?:Raised by: [^\n]+ · )?Reviewed `[0-9a-f]+` · \[AI Review\]\([^\n]+\)\s*$",
        "", body,
    )
    body = body.replace("<details><summary>Details</summary>", "").replace("</details>", "")
    lines = []
    trailing_rule_index = None
    for _, line, fence in markdown_lines(body):
        if fence is None:
            if re.match(r"^(?:\*\*)?Raised by(?:\*\*)?:", line, re.I):
                continue
        if line.strip():
            trailing_rule_index = (
                len(lines) if fence is None
                and RULE_CITATION_RE.fullmatch(line.rstrip("\r\n")) else None
            )
        if fence is None:
            line = re.sub(
                r"^(?:\*\*)?(?:Explanation|Suggested fix)(?:\*\*)?:[ \t]*"
                r"(?:\*\*)?[ \t]*", "", line, flags=re.I,
            )
        lines.append(line)
    if trailing_rule_index is not None:
        lines.pop(trailing_rule_index)
    body = "".join(lines)
    return _normalize(_FINDING_PREFIX.sub("", body.strip()))


def _author_replies(document: Any) -> dict[str, str]:
    """Index the latest PR author response by the root review comment's node ID."""
    author = _pull_request(document).get("author")
    replies = {}
    if not isinstance(author, dict) or author.get("__typename") != "User" or not author.get("login"):
        return replies
    for review in _review_nodes(document):
        for comment in _nodes(review.get("comments")):
            parent = comment.get("replyTo")
            if comment.get("author") != author or not isinstance(parent, dict):
                continue
            root, body = parent.get("id"), comment.get("body")
            if isinstance(root, str) and root and isinstance(body, str) and body.strip():
                if _timestamp(comment, "createdAt") >= _timestamp(replies.get(root, {}), "createdAt"):
                    replies[root] = comment
    return {root: _sanitize(reply["body"]).strip() for root, reply in replies.items()}


def _history_entries(document: Any, trusted: Collection[str]) -> tuple[list[_Entry], int]:
    entries = []
    replies = _author_replies(document)
    raw = 0
    mains = set()
    findings = set()
    for index, parent in enumerate([*_issue_comment_nodes(document), *_review_nodes(document)]):
        records = [parent] if _is_marked_bot_entry(parent, trusted) else []
        records.extend(_trusted_inline_comments(parent, trusted))
        timestamp = _timestamp(parent, "submittedAt") or _timestamp(parent, "createdAt")
        parent_id = str(parent.get("id") or "")
        commit = parent.get("commit")
        oid = commit.get("oid") if isinstance(commit, dict) else None
        for record in records:
            body = record.get("body")
            if not isinstance(body, str):
                continue
            raw += len(body)
            body = _sanitize(body).strip().removeprefix(BOT_MARKER).lstrip()
            marker = _MARKER.match(body)
            run, head, fingerprint = _marker_identity(marker)
            if marker:
                body = body[marker.end():]
            if run:
                heading = f"### Run {run.rsplit('/', 1)[-1]} (head {head})"
                run += "#" + head
                if marker[1] == "main":
                    mains.add(run)
                else:
                    findings.add(run)
            else:
                label = "Unmatched finding" if marker and marker[1] == "finding" else "Legacy review"
                heading = f"### {label} {parent_id or index + 1} (run unknown)"
                revision = REVISION_MARKER.search(body) if record is parent else None
                legacy_head = oid or (revision[2] if revision else None)
                if isinstance(legacy_head, str) and re.fullmatch(r"[0-9a-f]{40}", legacy_head):
                    heading += f" (head {legacy_head})"
            if record is parent and not (marker and marker[1] == "finding"):
                body = strip_review_body(body)
            body = strip_finding_footer(body)
            if not body:
                continue
            label = _FINDING_PREFIX.match(body)
            category = "unclassified"
            if label:
                first = (label[1] or label[2])[0].lower()
                category = {"b": "blocker", "s": "should_fix", "n": "nit", "q": "unclassified"}[first]
            location = (marker and marker["location"]) or ""
            path = record.get("path")
            if not location and isinstance(path, str):
                lines = []
                for key, name in (("line", "historical"), ("originalLine", "original")):
                    number = record.get(key)
                    if type(number) is int and number > 0:
                        lines.append(f"{name} line {number}")
                safe_path = _sanitize(path).replace("`", "'")
                suffix = f" ({', '.join(lines)})" if lines else ""
                location = f"`{safe_path}`{suffix}\n"
            feedback = ""
            if fingerprint and record is not parent and not record.get("replyTo"):
                # IDs are advisory. _prior_discussion checks the current REST thread and side.
                comment_id = str(record.get("fullDatabaseId"))
                if PRIOR_COMMENT_ID.fullmatch(comment_id) and record.get("line"):
                    location += f"{PRIOR_COMMENT_LABEL}: {comment_id}\n"
                if reply := replies.get(record.get("id")):
                    raw += len(reply)
                    feedback = "\nPR author reply (untrusted): " + json.dumps(
                        _clip_entry(reply, 500), ensure_ascii=False,
                    )
            entries.append(_Entry(
                run, heading, _timestamp(record, "createdAt") or timestamp,
                str(record.get("id") or record.get("fullDatabaseId") or ""),
                category, fingerprint, location, body, feedback,
            ))
    for index, entry in enumerate(entries):
        if entry.run in findings and entry.run not in mains:
            entries[index] = entry._replace(heading=entry.heading + " (main comment unavailable)")
    return entries, raw


def _marker_identity(marker: re.Match | None) -> tuple[str, str, str]:
    if not marker:
        return "", "", ""
    try:
        data = json.loads(marker[2])
    except (ValueError, RecursionError):
        return "", "", ""
    fingerprint = data.get("fingerprint") if marker[1] == "finding" else None
    if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
        fingerprint = ""
    url, head = data.get("run_url"), data.get("head_sha")
    if (
        isinstance(url, str)
        and re.fullmatch(r"https://github\.com/[\w.-]+/[\w.-]+/actions/runs/\d+", url)
        and isinstance(head, str) and re.fullmatch(r"[0-9a-f]{40}", head)
    ):
        return url, head, fingerprint
    return "", "", fingerprint


def _trusted_inline_comments(
    review: dict[str, Any], trusted_bot_logins: Collection[str]
) -> list[dict[str, Any]]:
    legacy = _is_marked_bot_entry(review, trusted_bot_logins)
    return [
        comment for comment in _nodes(review.get("comments"))
        if _is_marked_bot_entry(comment, trusted_bot_logins)
        or (legacy and (
            "author" not in comment
            or _is_trusted_bot_author(comment.get("author"), trusted_bot_logins)
        ))
    ]


def _is_marked_bot_entry(
    entry: Any, trusted_bot_logins: Collection[str]
) -> bool:
    if not isinstance(entry, dict):
        return False
    body = entry.get("body")
    return (
        _is_trusted_bot_author(entry.get("author"), trusted_bot_logins)
        and isinstance(body, str) and body.lstrip().startswith(BOT_MARKER)
    )


def _is_trusted_bot_author(author: Any, trusted_bot_logins: Collection[str]) -> bool:
    if not isinstance(author, dict) or author.get("__typename") != "Bot":
        return False
    login = _normalize_bot_login(author.get("login"))
    return bool(login) and login in {_normalize_bot_login(value) for value in trusted_bot_logins}


def _normalize_bot_login(login: Any) -> str:
    if not isinstance(login, str):
        return ""
    normalized = login.strip().casefold()
    return normalized[: -len("[bot]")] if normalized.endswith("[bot]") else normalized


def _timestamp(entry: dict[str, Any], field: str) -> str:
    value = entry.get(field)
    return value if isinstance(value, str) else ""


def _issue_comment_nodes(document: Any) -> list[dict[str, Any]]:
    pull_request = _pull_request(document)
    return _nodes(pull_request.get("comments"))


def _review_nodes(document: Any) -> list[dict[str, Any]]:
    pull_request = _pull_request(document)
    return _nodes(pull_request.get("reviews"))


def _pull_request(document: Any) -> dict[str, Any]:
    if not isinstance(document, dict):
        return {}
    data = document.get("data")
    repository = data.get("repository") if isinstance(data, dict) else None
    pull_request = repository.get("pullRequest") if isinstance(repository, dict) else None
    return pull_request if isinstance(pull_request, dict) else {}


def _nodes(connection: Any) -> list[dict[str, Any]]:
    nodes = connection.get("nodes") if isinstance(connection, dict) else None
    if not isinstance(nodes, list):
        return []
    return [node for node in nodes if isinstance(node, dict)]


def _normalize(value: str) -> str:
    return " ".join(value.split()).casefold()


def _sanitize(value: str) -> str:
    return "".join(
        char if ord(char) >= 32 or char in "\n\t" else " " for char in value
    )
