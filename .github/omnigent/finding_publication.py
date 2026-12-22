"""Post final AI findings as GitHub PR comments and save confirmed comment URLs.

Create a main AI review comment and post each finding as an inline
review comment or a separate PR Conversation comment. Reuse matching bot comments instead
of posting another copy. The command writes final finding IDs, severities, comment URLs and
posting errors to the JSON file named by --output, /tmp/publication_record.json in CI.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path
from typing import Any

import review_events
from inline_review import diff_positions, diff_sections
from markdown_utils import markdown_lines
from review_history import canonical_finding_body
from review_incremental import revision_marker
from review_publish import (
    BOT_MARKER, OUT_OF_SCOPE_END, OUT_OF_SCOPE_START, finding_label, format_finding,
    format_out_of_scope, format_review_summary, parse_finding_id,
)

_HEADING = re.compile(r"^#{2,4}\s+(\[?(?:Blocker|Should\s*Fix|Nit)\s*[1-9][0-9]*\]?)(.*)$", re.I)
_FINDING_MARKER = re.compile(r"<!-- ai-review-finding (\{[^\n]*\}) -->")
_PREVIOUS_DELETION = re.compile(
    rf"^{re.escape(BOT_MARKER)}\n{_FINDING_MARKER.pattern}\n"
    r"Location: `[^`\n]+:[1-9][0-9]*` \(previous reviewed head\)\n\n"
)
_MAIN_MARKER = re.compile(r"<!-- ai-review-main (\{[^\n]*\}) -->")
_OUT_OF_SCOPE_HEADING = re.compile(
    r"^(?:#{1,2}\s+|\d+\.\s+\*\*)Out of scope / existing issues(?:\*\*)?\s*:?\s*$",
    re.I,
)
_OUT_OF_SCOPE_FINDING_HEADING = re.compile(r"^#{2,4}\s+\[?OutOfScope\s*[1-9][0-9]*\b", re.I)
_SUMMARY_HEADING = re.compile(
    r"(?:#{1,4}\s+|\d+\.\s+\*\*)(?:Overall assessment|(?:(?:PR|Assessment) )?Summary)"
    r"(?:\*\*)?\s*:?\s*",
    re.I,
)


class PublicationError(RuntimeError):
    """A GitHub API operation failed; a timed-out comment write may still have succeeded."""

    def __init__(self, message: str, *, ambiguous: bool = True):
        super().__init__(message)
        self.ambiguous = ambiguous


class GitHub:
    """Use the workflow's authenticated gh process without inspecting its credentials."""

    def read(self, path: str) -> Any:
        """Read one GitHub API page, raising if the request fails or its JSON is unreadable."""
        return self._call("GET", path)

    def write(self, method: str, path: str, payload: dict[str, Any]) -> Any:
        """Send a GitHub API write and return its JSON response.

        A transport failure does not establish whether GitHub accepted the write.
        """
        return self._call(method, path, payload)

    def pages(self, path: str, *arguments: str, max_pages: int = 100) -> list[Any]:
        """Read every page of a REST path or GraphQL query as a list of page documents.

        Pass `gh api` field arguments (for example `-f query=...`) after `path`. Any failed
        page raises, so a caller never certifies a partial result. Raises `PublicationError` if
        the slurped response holds more than `max_pages` pages; the bound applies after the
        pages are fetched, not during the download.
        """
        command = ["gh", "api", "--paginate", "--slurp", path, *arguments]
        try:
            result = subprocess.run(
                command, capture_output=True, text=True, timeout=300, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise PublicationError("GitHub response was not observed") from error
        if result.returncode:
            tail = " ".join(result.stderr.split())[-200:]
            raise PublicationError(f"GitHub request failed: {json.dumps(tail)}")
        try:
            documents = json.loads(result.stdout)
        except ValueError as error:
            raise PublicationError("GitHub returned an unreadable response") from error
        if not isinstance(documents, list) or len(documents) > max_pages:
            raise PublicationError("GitHub returned an unexpected number of pages")
        return documents

    def _call(self, method: str, path: str, payload: Any = None) -> Any:
        command = ["gh", "api", "--method", method, path]
        if payload is not None:
            command += ["--input", "-"]
        try:
            result = subprocess.run(
                command, input=json.dumps(payload) if payload is not None else None,
                capture_output=True, text=True, timeout=60, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise PublicationError("GitHub response was not observed") from error
        if result.returncode:
            rejected = re.search(r"HTTP (?:400|401|403|404|409|410|422|429)\b", result.stderr)
            raise PublicationError("GitHub request failed", ambiguous=not bool(rejected))
        try:
            return json.loads(result.stdout)
        except ValueError as error:
            raise PublicationError("GitHub returned an unreadable response") from error


def collect_findings(report: dict) -> list[dict[str, Any]]:
    """Deduplicate the validated in-scope findings using the published discussion identity."""
    fingerprints = {}
    for entry in report["findings"]:
        # Treat long paths as unanchored so fingerprints match existing discussions.
        if entry["path"] and len(entry["path"]) > 500:
            entry = dict(entry, path=None, line=None, side=None)
        severity, _ = parse_finding_id(entry["id"])
        body = entry["body"].strip()
        location = [entry["path"], entry["line"], entry["side"]]
        if previous := entry.get("previous_location"):
            location = [*previous, "previous_head"]
        fingerprint_text = json.dumps(
            [severity, *location, canonical_finding_body(body)], ensure_ascii=True,
        )
        fingerprint = hashlib.sha256(fingerprint_text.encode()).hexdigest()
        if existing := fingerprints.get(fingerprint):
            existing.setdefault("aliases", []).append(entry["id"])
            continue
        fingerprints[fingerprint] = {
            **entry, "severity": severity, "body": body, "fingerprint": fingerprint,
        }
    return list(fingerprints.values())


def _location(finding: dict) -> str:
    """Label evidence when GitHub supplies no inline context."""
    if previous := finding.get("previous_location"):
        path, line = previous
        revision = "previous reviewed head"
    elif finding["path"]:
        path, line = finding["path"], finding["line"]
        revision = "head" if finding["side"] == "RIGHT" else "old side"
    else:
        return ""
    # Keep the path inside a single Markdown code span even for unusual filenames.
    path = path.replace("`", "'").replace("\n", "\\n")
    return f"Location: `{path}:{line}` ({revision})\n\n"


def complete_review(report: dict) -> str:
    """Render the Check from the validated report even when comment delivery fails."""
    parts = [f"## Overall assessment\n\n{report['assessment']}"]
    parts.extend(
        f"### {finding_label(finding['id'])[1:-1]}\n\n{_location(finding)}{finding['body']}"
        for finding in collect_findings(report)
    )
    if report["out_of_scope"]:
        parts.append(format_out_of_scope(report["out_of_scope"]))
    return "\n\n".join(parts)


def strip_out_of_scope_sections(body: str) -> str:
    """Remove "Out of scope / existing issues" sections from a review or its summary comment."""
    before, start, rest = body.partition(OUT_OF_SCOPE_START)
    if start:
        _, end, after = rest.partition(OUT_OF_SCOPE_END)
        return before + after if end else body
    # Published summaries without markers identify their sections by Markdown headings.
    for start, end in reversed(_out_of_scope_sections(body)):
        body = body[:start] + body[end:]
    return body


def _review_sections(review: str) -> list[tuple[int, str]]:
    return [
        (offset, line) for offset, line, fence in markdown_lines(review)
        if fence is None and re.match(
            r"^(?:#{1,4}\s+|\d+\.\s+\*\*(?:Blocking issues|Non-blocking notes|"
            r"Out of scope / existing issues|"
            r"Overall assessment|(?:(?:PR|Assessment) )?Summary))",
            line, re.I,
        )
    ]


def _out_of_scope_sections(review: str) -> list[tuple[int, int]]:
    """Locate out-of-scope sections without treating fenced examples as headings."""
    sections = []
    start: int | None = None
    for offset, line in _review_sections(review):
        if _HEADING.match(line) or _OUT_OF_SCOPE_FINDING_HEADING.match(line):
            continue
        if (re.match(r"^(?:#{1,2}\s+|\d+\.\s+\*\*)", line)
                or _SUMMARY_HEADING.fullmatch(line)):
            if start is not None:
                sections.append((start, offset))
                start = None
            if _OUT_OF_SCOPE_HEADING.match(line):
                start = offset
    if start is not None:
        sections.append((start, len(review)))
    return sections


def publish_findings(
    *, github: Any, repository: str, pr_number: int, head_sha: str, run_url: str,
    review_base_sha: str, report: dict, github_pr_patch: str, pr_change_patch: str | None,
    trusted_bot_logins: list[str], metadata_only: bool = False,
    metadata_hash: str | None = None,
    stale_base_warning: str = "",
) -> dict[str, Any]:
    """Post or reuse finding comments and update the main AI review comment for one commit.

    Return final findings with confirmed comment URLs and posting errors. An unobserved write
    remains unconfirmed without an automatic retry. `metadata_only` marks a review that saw no
    code change since the previous review of this commit, so it cannot clear code findings.
    """
    revision = revision_marker(review_base_sha, head_sha)
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) or pr_number < 1:
        raise ValueError("invalid PR destination")
    if not run_url.startswith(f"https://github.com/{repository}/actions/runs/"):
        raise ValueError("invalid workflow run URL")
    findings = collect_findings(report)
    # Long paths and incremental deletions lose their inline coordinates but still have locations.
    unanchored = {
        entry["id"] for entry in report["findings"]
        if entry["path"] is None and not entry.get("previous_location")
    }
    errors = []
    record: dict[str, Any] = {
        "head_sha": head_sha, "run_url": run_url, "findings": findings,
        "errors": errors, "complete": False, "main_url": None,
    }
    prefix = f"repos/{repository}"
    issue_path = f"{prefix}/issues/{pr_number}/comments"
    inline_path = f"{prefix}/pulls/{pr_number}/comments"

    def history() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        reviews = _pages(github, f"{prefix}/pulls/{pr_number}/reviews")
        trusted_reviews = {
            item["id"] for item in reviews
            if _trusted(item, trusted_bot_logins)
            and item.get("body", "").lstrip().startswith(BOT_MARKER)
        }
        issues = [item for item in _pages(github, issue_path) if _trusted(item, trusted_bot_logins)]
        inline = [
            item for item in _pages(github, inline_path)
            if _trusted(item, trusted_bot_logins) and (
                item.get("pull_request_review_id") in trusted_reviews
                or item.get("body", "").lstrip().startswith(BOT_MARKER)
            )
        ]
        return issues, inline

    try:
        issues, inline = history()
    except PublicationError:
        errors.append("Publication history could not be read; no new findings were posted.")
        return record
    source = {"head_sha": head_sha, "run_url": run_url}
    if metadata_only:
        source["metadata_only"] = True
    if metadata_hash:
        source["metadata_hash"] = metadata_hash
    run_key = {"head_sha": head_sha, "run_url": run_url}
    main = next((
        item for item in issues
        if (meta := _metadata(item, _MAIN_MARKER))
        and {k: meta.get(k) for k in run_key} == run_key
    ), None)
    main_marker = f"<!-- ai-review-main {json.dumps(source, sort_keys=True)} -->"
    if main is None:
        provisional = (
            f"{BOT_MARKER}\n{main_marker}\n## AI Review\n\n"
            f"Publishing findings for `{head_sha[:8]}`."
        )
        try:
            main = github.write("POST", issue_path, {"body": provisional})
            if not _url(main) or not isinstance(main.get("id"), int):
                raise PublicationError("Main comment URL was not returned")
        except PublicationError:
            errors.append("The main comment write could not be confirmed.")
            return record
    record["main_url"] = _url(main)
    github_pr_patch_positions = diff_positions(github_pr_patch)
    pr_change_patch_positions = (
        diff_positions(pr_change_patch) if pr_change_patch is not None else github_pr_patch_positions
    )
    github_pr_patch_sections = diff_sections(github_pr_patch)
    pr_change_patch_sections = (
        diff_sections(pr_change_patch) if pr_change_patch is not None else github_pr_patch_sections
    )
    for finding in findings:
        finding.update(head_sha=head_sha, url=None, delivery=None)
        existing = _existing(finding, issues, inline)
        if not existing and not metadata_only and finding["id"] in unanchored:
            existing = _previous_deletion(finding, issues, findings)
        if existing:
            source_metadata = _metadata(existing, _FINDING_MARKER) or {}
            finding.update(
                url=_url(existing), delivery="reused",
                placement="inline" if existing in inline else "conversation",
                source_comment_id=existing.get("id"),
                source_review_id=existing.get("pull_request_review_id"),
                source_head_sha=source_metadata.get("head_sha") or existing.get("commit_id"),
            )
            continue
        position = finding["path"], finding["line"], finding["side"]
        can_inline = (
            position in github_pr_patch_positions and position in pr_change_patch_positions
            and (
                finding["side"] != "LEFT"
                or github_pr_patch_sections.get(finding["path"]) == pr_change_patch_sections.get(finding["path"])
            )
        )
        metadata = {**source, "id": finding["id"], "fingerprint": finding["fingerprint"]}
        marker = (
            f"{BOT_MARKER}\n<!-- ai-review-finding {json.dumps(metadata, sort_keys=True)} -->\n"
        )
        body = format_finding(finding, head_sha=head_sha, main_url=record["main_url"])
        conversation = {"body": marker + _location(finding) + body}
        path = inline_path if can_inline else issue_path
        payload = {"body": marker + body} if can_inline else conversation
        if can_inline:
            payload.update(
                commit_id=head_sha, path=finding["path"],
                line=finding["line"], side=finding["side"],
            )
        try:
            destination = github.write("POST", path, payload)
            if not _url(destination):
                raise PublicationError("Finding URL was not returned")
        except PublicationError as error:
            destination = None
            if can_inline and not error.ambiguous:
                try:
                    destination = github.write("POST", issue_path, conversation)
                    can_inline = False
                    if not _url(destination):
                        raise PublicationError("Fallback URL was not returned")
                except PublicationError:
                    destination = None
            if destination is None or not _url(destination):
                finding["error"] = "The finding write could not be confirmed."
                errors.append(f"{finding['id']}: publication could not be confirmed.")
                continue
        finding.update(
            url=_url(destination), delivery="new",
            placement="inline" if can_inline else "conversation",
            source_comment_id=destination.get("id"),
            source_review_id=destination.get("pull_request_review_id"),
            source_head_sha=head_sha,
        )
        (inline if can_inline else issues).append(destination)
    summary = format_review_summary(
        overview=report["assessment"], head_sha=head_sha, findings=findings,
        run_url=run_url, errors=errors, counts_available=not errors,
        checks_url=f"https://github.com/{repository}/pull/{pr_number}/checks",
        out_of_scope=format_out_of_scope(report["out_of_scope"]),
        stale_base_warning=stale_base_warning,
    )
    final_body = summary.replace(BOT_MARKER, f"{BOT_MARKER}\n{main_marker}", 1)
    if not errors and all(finding.get("url") for finding in findings):
        final_body += "\n\n" + revision
    try:
        github.write("PATCH", f"{prefix}/issues/comments/{main['id']}", {"body": final_body})
    except PublicationError:
        errors.append("The final main comment could not be confirmed.")
    record["complete"] = not errors and all(finding.get("url") for finding in findings)
    return record


def _pages(github: Any, path: str) -> list[dict[str, Any]]:
    entries = []
    for page in range(1, 101):
        document = github.read(f"{path}?per_page=100&page={page}")
        if not isinstance(document, list) or not all(isinstance(item, dict) for item in document):
            raise PublicationError("GitHub history page is malformed")
        entries.extend(document)
        if len(document) < 100:
            return entries
    raise PublicationError("GitHub history exceeded the publication bound")


def _trusted(item: dict[str, Any], logins: list[str]) -> bool:
    user = item.get("user") or {}
    def normalize(login: Any) -> str:
        return login.casefold().removesuffix("[bot]") if isinstance(login, str) else ""
    return user.get("type") == "Bot" and normalize(user.get("login")) in {
        normalize(login) for login in logins
    }


def _url(item: Any) -> str | None:
    value = item.get("html_url") if isinstance(item, dict) else None
    return value if isinstance(value, str) and value.startswith("https://github.com/") else None


def _metadata(item: dict[str, Any], pattern: re.Pattern) -> dict[str, Any] | None:
    match = pattern.search(item.get("body") or "")
    if match:
        try:
            value = json.loads(match[1])
            return value if isinstance(value, dict) else None
        except ValueError:
            pass
    return None


def _existing(
    finding: dict[str, Any], issues: list[dict[str, Any]], inline: list[dict[str, Any]]
) -> dict[str, Any] | None:
    for item in [*issues, *inline]:
        metadata = _metadata(item, _FINDING_MARKER)
        if metadata and metadata.get("fingerprint") == finding["fingerprint"] and _url(item):
            return item
        if item in inline and not metadata and (
            item.get("path") == finding["path"]
            and (item.get("line") or item.get("original_line")) == finding["line"]
            and (item.get("side") or item.get("original_side")) == finding["side"]
            and canonical_finding_body(item.get("body", ""))
            == canonical_finding_body(finding["body"])
            and _url(item)
        ):
            return item
    return None


def _previous_deletion(
    finding: dict[str, Any], issues: list[dict[str, Any]], findings: list[dict[str, Any]]
) -> dict[str, Any] | None:
    """Reuse a unique trusted deletion discussion when its line has left the review patch."""
    claim = canonical_finding_body(finding["body"])
    match = None
    for item in issues:
        body = item.get("body") or ""
        if not _url(item) or not _PREVIOUS_DELETION.match(body):
            continue
        metadata = _metadata(item, _FINDING_MARKER) or {}
        fingerprint = metadata.get("fingerprint")
        if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
            continue
        try:
            severity, _ = parse_finding_id(metadata.get("id"))
        except ValueError:
            continue
        if severity != finding["severity"] or canonical_finding_body(body) != claim:
            continue
        # A reported deletion owns its exact discussion, even if it appears later in the report.
        if match or any(f["fingerprint"] == fingerprint for f in findings):
            return None
        match = item
    return match


def main() -> None:
    """Publish final findings from the orchestrator report and save publication records."""
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("report", "github-pr-patch", "trusted-bot-logins", "output"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--pr-change-patch", type=Path)
    for name in ("head-sha", "review-base-sha", "run-url", "repository"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--pr-number", type=int, required=True)
    parser.add_argument("--metadata-only", action="store_true")
    parser.add_argument("--metadata-hash")
    parser.add_argument("--stale-base-warning", type=Path)
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
    stale_base_warning = ""
    if args.stale_base_warning and args.stale_base_warning.is_file():
        try:
            stale_base_warning = args.stale_base_warning.read_text(encoding="utf-8").strip()
        except (OSError, UnicodeError) as error:
            print(f"::warning::Ignoring unreadable stale-base warning file: {error}")
    record = publish_findings(
        github=GitHub(), repository=args.repository, pr_number=args.pr_number,
        head_sha=args.head_sha, run_url=args.run_url, review_base_sha=args.review_base_sha,
        report=report,
        github_pr_patch=args.github_pr_patch.read_bytes().decode("utf-8", errors="replace"),
        pr_change_patch=(
            args.pr_change_patch.read_bytes().decode("utf-8", errors="replace")
            if args.pr_change_patch else None
        ),
        trusted_bot_logins=json.loads(args.trusted_bot_logins.read_text()),
        metadata_only=args.metadata_only,
        metadata_hash=args.metadata_hash,
        stale_base_warning=stale_base_warning,
    )
    review_events.record("publication", complete=record["complete"])
    args.output.write_text(json.dumps(record, indent=2) + "\n")
    for error in record["errors"]:
        print(f"::warning::{error}")


if __name__ == "__main__":
    main()
