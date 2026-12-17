"""Build Markdown for AI review comments and the AI Review Summary Check Run."""

from __future__ import annotations

import re
from collections import Counter
from itertools import count
from typing import Any

from markdown_utils import markdown_lines


_FINDING_ID = re.compile(r"(Blocker|ShouldFix|Nit)([1-9][0-9]*)")
BOT_MARKER = "<!-- ai-review-bot -->"
REVISION_MARKER = re.compile(
    r"<!-- ai-review-revision base=([0-9a-f]{40}) head=([0-9a-f]{40}) -->"
)
AI_REVIEW_TITLE = "🤖 AI Review 🧐"
FINDING_FEEDBACK_PROMPT = (
    "Feedback: react 👍 if helpful, 👎 if unhelpful or incorrect, "
    "or 👀 if out of scope."
)
FINDING_FEEDBACK_FOOTER = f"\n\n---\n<sub>{FINDING_FEEDBACK_PROMPT}</sub>"
REVIEW_HEADER = "## AI Review <sub>(draft - human review required)</sub>"
_FINDING_FOOTER = re.compile(
    r"\n+---\n<sub>(?:Rule: [^\n]+?<br>)?(?:Raised by: ([^\n]+) · )?Reviewed `[0-9a-f]+` · "
    r"\[AI Review\]\([^\n]+\)</sub>(?:<br>)?\n<sub>"
    + re.escape(FINDING_FEEDBACK_PROMPT) + "</sub>$"
)
_REVIEW_FOOTER = re.compile(
    r"\n+---\n+<sub>Automated review - \[workflow run\]\([^\n]+\)</sub>\s*$"
)
_PUBLICATION_MARKER = re.compile(r"[0-9a-f]{32}")


def extract_marked_review(raw: str, marker: str) -> str:
    """Return the final complete review delimited by a per-run marker pair.

    ``raw`` is the output of ``omnigent run -p``, which can contain a truncated copy of the
    review before the complete one. Omnigent waits for the orchestrator's output in bounded
    intervals. When an interval ends while the review is streaming, Omnigent keeps the text
    received so far, reconnects, and receives the whole review again. A start marker with no end
    marker is therefore accepted only when the text after it is a prefix of the next complete
    review.

    Raises ``ValueError`` for any other unbalanced markers and when no complete review exists.
    """
    if _PUBLICATION_MARKER.fullmatch(marker) is None:
        raise ValueError("publication marker is invalid")

    start = f"<!-- AI_REVIEW_START_{marker} -->"
    end = f"<!-- AI_REVIEW_END_{marker} -->"
    token_pattern = re.compile(f"({re.escape(start)}|{re.escape(end)})")
    current_start: int | None = None
    truncated_copies: list[str] = []
    reviews: list[str] = []
    for token in token_pattern.finditer(raw):
        if token.group(0) == start:
            if current_start is not None:
                truncated_copies.append(raw[current_start : token.start()].rstrip())
            current_start = token.end()
            continue
        if current_start is None:
            raise ValueError("publication end marker has no matching start marker")
        # The comparison includes the end marker because a copy can be cut inside that marker.
        complete_copy = raw[current_start : token.end()]
        if not all(complete_copy.startswith(copy) for copy in truncated_copies):
            raise ValueError("publication markers are nested")
        truncated_copies.clear()
        reviews.append(raw[current_start : token.start()].strip())
        current_start = None

    if current_start is not None:
        raise ValueError("publication start marker has no matching end marker")
    if not reviews:
        raise ValueError("publication markers are missing")
    if not reviews[-1]:
        raise ValueError("final marked review is empty")
    return reviews[-1]


def strip_review_body(body: str) -> str:
    """Extract assessment text from main comments or wrapped review bodies."""
    body = REVISION_MARKER.sub("", body).strip()
    if body.startswith(BOT_MARKER):
        body = body[len(BOT_MARKER) :].lstrip()
    body = re.sub(r"^<!-- ai-review-main \{[^\n]*\} -->\s*", "", body)
    if body.startswith(REVIEW_HEADER):
        body = body[len(REVIEW_HEADER) :].lstrip()
    elif re.match(rf"## (?:{re.escape(AI_REVIEW_TITLE)}|AI Review)(?: - [A-Z ]+)?\n", body):
        summary = re.search(
            r"<details><summary>(?:Overall assessment|(?:(?:PR|Assessment) )?Summary)"
            r"</summary>\s*\n(.*?)\n\s*</details>",
            body,
            re.DOTALL,
        )
        if summary:
            return summary[1].strip()
    body = _REVIEW_FOOTER.sub("", body)
    details_start = "<details><summary>Show review</summary>"
    if body.startswith(details_start) and body.rstrip().endswith("</details>"):
        body = body[len(details_start) :].lstrip()
        body = body.rstrip()[: -len("</details>")].rstrip()
    return body.strip()


def parse_finding_id(finding_id: object) -> tuple[str, str]:
    """Return the display severity and decimal sequence number of a valid finding ID."""
    match = _FINDING_ID.fullmatch(finding_id) if isinstance(finding_id, str) else None
    if match is None:
        raise ValueError("Invalid finding ID")
    severity = "Should Fix" if match[1] == "ShouldFix" else match[1]
    return severity, match[2]


def finding_label(finding_id: str) -> str:
    """Return the per-severity label displayed on an individual finding."""
    severity, number = parse_finding_id(finding_id)
    return f"[{severity} {number}]"


def rule_references(entries: list[dict], assessment: str) -> dict[str, str]:
    """Share repeated URLs so a valid report fits in GitHub's Check and comment limits."""
    counts = Counter(url for entry in entries for url in entry["rule_links"].values())
    repeated = (url for url, count in counts.items() if count > 1)
    # Markdown resolves labels case-insensitively across the whole document, including
    # shortcut references that have no definition in the model's text.
    model_text = "\n".join([assessment, *(entry["body"] for entry in entries)])
    reserved = set(re.findall(r"ai-rule-[0-9]+", model_text.casefold()))
    labels = (f"ai-rule-{i}" for i in count(1))
    return dict(zip(repeated, (label for label in labels if label not in reserved)))


def rule_definitions(references: dict[str, str]) -> str:
    """Define generated links before any Markdown supplied by the model."""
    return "".join(f"[{label}]: {url}\n" for url, label in references.items())


def format_attribution(
    finding: dict, references: dict[str, str], *, rules_only: bool = False,
) -> str:
    """Show each corroborated rule and reporting role once, in report order."""
    links = ", ".join(
        f"[{name}][{references[url]}]" if url in references else f"[{name}]({url})"
        for name, url in finding["rule_links"].items()
    )
    rule = f"Rule: {links}" if links else ""
    if rules_only:
        return rule
    reporters = dict.fromkeys(source["reviewer"] for source in finding["sources"])
    return (rule + "<br>" if rule else "") + "Raised by: " + ", ".join(reporters)


def format_finding(
    finding: dict[str, Any], *, head_sha: str, main_url: str
) -> str:
    """Keep finding text visible and put review metadata above the feedback prompt in a small footer."""
    lines = []
    for _, line, fence in markdown_lines(finding["body"].strip()):
        field = re.match(
            r"^(?:\*\*)?(Explanation|Suggested fix)(?:\*\*)?:[ \t]*"
            r"(?:\*\*)?[ \t]*(.*)", line, re.I,
        ) if fence is None else None
        if field:
            label = field[1].casefold()
            label = "Explanation" if label == "explanation" else "Suggested fix"
            line = f"**{label}:** {field[2]}\n"
        lines.append(line)
    body = "".join(lines).strip()
    claim, separator, detail = body.partition("\n\n")
    text = f"**{finding_label(finding['id'])}** {claim}"
    if separator:
        if not detail.startswith(("**Explanation:**", "**Suggested fix:**")):
            detail = "**Explanation:**\n\n" + detail
        text += f"\n\n{detail}"
    return (
        f"{text}\n\n---\n"
        f"<sub>{format_attribution(finding, {})} · Reviewed `{head_sha[:8]}` · "
        f"[AI Review]({main_url})</sub>\n"
        f"<sub>{FINDING_FEEDBACK_PROMPT}</sub>"
    )


def strip_finding_footer(body: str) -> str:
    """Remove the publication footer and retain reviewer attribution as plain text."""
    footer = _FINDING_FOOTER.search(body)
    if footer:
        start = footer.start()
    elif body.endswith(FINDING_FEEDBACK_FOOTER):
        start = len(body) - len(FINDING_FEEDBACK_FOOTER)
    else:
        return body
    # A reviewer can quote a publication footer in an unfinished code sample.
    if any(fence is not None for pos, _, fence in markdown_lines(body) if pos >= start):
        return body
    claim = body[:start].rstrip()
    if footer and footer[1]:
        claim += "\nRaised by: " + footer[1]
    return claim


def format_out_of_scope(notes: list[dict], references: dict[str, str]) -> str:
    """Render existing issues separately from the findings that receive their own comments."""
    if not notes:
        return ""
    parts = [f"## Out of scope / existing issues ({len(notes)})"]
    for note in notes:
        number = note["id"].removeprefix("OutOfScope")
        parts.append(
            f"### OutOfScope {number} ({note['severity']})\n\n{note['body']}"
            f"\n\n{format_attribution(note, references)}"
        )
    return "\n\n".join(parts)


def format_review_summary(
    *,
    overview: str,
    head_sha: str,
    findings: list[dict[str, Any]],
    run_url: str,
    errors: list[str] | None = None,
    counts_available: bool = True,
    checks_url: str | None = None,
    out_of_scope: list[dict] | None = None,
) -> str:
    """Build the main AI review Conversation comment from findings with confirmed comment URLs."""
    confirmed = [finding for finding in findings if finding.get("url")]
    displayed = [finding for finding in confirmed if finding["severity"] != "Nit"]
    references = rule_references(displayed + (out_of_scope or []), overview)
    counts = Counter(finding["severity"] for finding in confirmed)
    headline = f"**{_finding_counts(counts)}**" if counts_available else "Finding counts unavailable."
    parts = [BOT_MARKER, f"## {AI_REVIEW_TITLE}", headline]
    if references:
        parts.append(rule_definitions(references))
    if errors:
        parts.append("Publication incomplete: " + " ".join(dict.fromkeys(errors)))
    parts.append(
        "<details><summary>Overall assessment</summary>\n\n"
        + (overview.strip() or "See the full AI review in Checks.")
        + "\n\n</details>"
    )
    rows = []
    for finding in displayed:
        claim = " ".join(finding["body"].split("\n\n", 1)[0].split())[:400]
        claim = claim.replace("[", "\\[").replace("]", "\\]")
        reused = " (existing thread)" if finding.get("delivery") == "reused" else ""
        rules = format_attribution(finding, references, rules_only=True)
        rows.append(
            f"- **{finding_label(finding['id'])}** [{claim}]({finding['url']}){reused}"
            + (f" · {rules}" if rules else "")
        )
    if rows:
        parts.append(
            "<details><summary>Key findings</summary>\n\n"
            + "\n".join(rows)
            + "\n\n</details>"
        )
    if out_of_scope:
        parts.append(format_out_of_scope(out_of_scope, references))
    checks_url = checks_url or run_url
    parts.append(
        f"<sub>Reviewed `{head_sha[:8]}` · [Full AI review → Checks]({checks_url})"
        f" · [Workflow run]({run_url})</sub>"
    )
    return "\n\n".join(parts)


def _finding_counts(counts) -> str:
    blockers, should_fix, nits = (counts[severity] for severity in ("Blocker", "Should Fix", "Nit"))
    blocker_label = "Blocker" if blockers == 1 else "Blockers"
    nit_label = "Nit" if nits == 1 else "Nits"
    return f"🛑 {blockers} {blocker_label} · 🔧 {should_fix} Should Fix · 💡 {nits} {nit_label}"
