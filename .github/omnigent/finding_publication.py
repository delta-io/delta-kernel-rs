"""Post final AI findings as GitHub PR comments and save confirmed comment URLs.

Create a main AI review comment and post each finding in a line or file review thread.
Reuse matching bot threads. The command writes final finding IDs, severities, comment URLs and
posting errors to the JSON file named by --output, /tmp/publication_record.json in CI.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any

import review_events
from inline_review import diff_positions, diff_sections
from review_diff import file_sections, section_paths
from review_history import canonical_finding_body
from review_incremental import revision_marker
from review_publish import (
    BOT_MARKER, finding_label, format_finding,
    format_out_of_scope, format_review_summary, parse_finding_id,
)

_FINDING_MARKER = re.compile(r"<!-- ai-review-finding (\{[^\n]*\}) -->")
_PREVIOUS_DELETION = re.compile(
    rf"^{re.escape(BOT_MARKER)}\n{_FINDING_MARKER.pattern}\n"
    r"Location: `[^`\n]+:[1-9][0-9]*` \(previous reviewed head\)\n\n"
)
_MAIN_MARKER = re.compile(r"<!-- ai-review-main (\{[^\n]*\}) -->")


class PublicationError(RuntimeError):
    """A GitHub API operation failed; a timed-out comment write may still have succeeded."""

    def __init__(self, message: str, *, ambiguous: bool = True):
        super().__init__(message)
        self.ambiguous = ambiguous


class GitHub:
    """Use the workflow's authenticated gh process without inspecting its credentials."""

    def __init__(self, *, remaining: Callable[[], float] | None = None):
        self._remaining = remaining

    def timeout(self, limit: float) -> float:
        """Cap each request at the caller's remaining budget, if supplied."""
        return min(limit, self._remaining()) if self._remaining else limit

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
                command, capture_output=True, text=True, timeout=self.timeout(300), check=False)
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
                capture_output=True, text=True, timeout=self.timeout(60), check=False,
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


def collect_findings(report: dict, *, metadata_only: bool = False) -> list[dict[str, Any]]:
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
        if "target" in entry:
            location.append(entry["target"])
        elif metadata_only:
            location.append("metadata_only")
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


def publish_findings(
    *, github: Any, repository: str, pr_number: int, head_sha: str, run_url: str,
    review_base_sha: str, report: dict, github_pr_patch: str, pr_change_patch: str | None,
    trusted_bot_logins: list[str], metadata_only: bool = False,
    metadata_hash: str | None = None,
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
    findings = collect_findings(report, metadata_only=metadata_only)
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
    # GitHub accepts file comments even for mode-only changes without diff hunks.
    files = []
    for section in file_sections(github_pr_patch):
        old, new = section_paths(section)
        if new or old:
            files.append(new or old)
    default_file = next((path for path in files if path in pr_change_patch_sections),
                        files[0] if files else None)
    # Neither fallback may claim a thread owned by an exact match later in the report.
    reserved = {f["fingerprint"] for f in findings}
    for finding in findings:
        finding.update(head_sha=head_sha, url=None, delivery=None)
        existing = _existing(finding, inline)
        if not existing and not metadata_only and "prior_comment_id" in finding:
            existing = _prior_discussion(finding, inline, reserved)
        if (not existing and not metadata_only and "target" not in finding
                and finding["id"] in unanchored):
            existing = _previous_deletion(finding, inline, reserved)
        if existing:
            source_metadata = _metadata(existing, _FINDING_MARKER) or {}
            if isinstance(fingerprint := source_metadata.get("fingerprint"), str):
                reserved.add(fingerprint)
            finding.update(
                url=_url(existing), delivery="reused",
                placement="file" if existing.get("subject_type") == "file" else "inline",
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
        preferred = (finding.get("previous_location") or [finding["path"]])[0]
        file_path = preferred if preferred in files else default_file
        if not file_path:
            errors.append(f"{finding['id']}: no changed file for a review thread.")
            continue
        metadata = {**source, "id": finding["id"], "fingerprint": finding["fingerprint"]}
        if "target" in finding:
            metadata["target"] = finding["target"]
        marker = (
            f"{BOT_MARKER}\n<!-- ai-review-finding {json.dumps(metadata, sort_keys=True)} -->\n"
        )
        body = format_finding(finding, head_sha=head_sha, main_url=record["main_url"])
        file_payload = dict(commit_id=head_sha, path=file_path, subject_type="file",
                            body=marker + _location(finding) + body)
        payloads = [file_payload]
        if can_inline:
            payloads.insert(0, dict(commit_id=head_sha, path=finding["path"],
                                    line=finding["line"], side=finding["side"], body=marker + body))
        destination = None
        for payload in payloads:
            try:
                destination = github.write("POST", inline_path, payload)
                break
            except PublicationError as error:
                if error.ambiguous:
                    break
        if not _url(destination):
            finding["error"] = "The finding write could not be confirmed."
            errors.append(f"{finding['id']}: publication could not be confirmed.")
            continue
        finding.update(
            url=_url(destination), delivery="new",
            placement=payload.get("subject_type", "inline"),
            source_comment_id=destination.get("id"),
            source_review_id=destination.get("pull_request_review_id"),
            source_head_sha=head_sha,
        )
        inline.append(destination)
    summary = format_review_summary(
        overview=report["assessment"], head_sha=head_sha, findings=findings,
        run_url=run_url, errors=errors, counts_available=not errors,
        checks_url=f"https://github.com/{repository}/pull/{pr_number}/checks",
        out_of_scope=format_out_of_scope(report["out_of_scope"]),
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
    finding: dict[str, Any], inline: list[dict[str, Any]]
) -> dict[str, Any] | None:
    for item in inline:
        metadata = _metadata(item, _FINDING_MARKER)
        if metadata and metadata.get("fingerprint") == finding["fingerprint"] and _url(item):
            return item
        if "target" not in finding and not metadata and (
            item.get("path") == finding["path"]
            and (item.get("line") or item.get("original_line")) == finding["line"]
            and (item.get("side") or item.get("original_side")) == finding["side"]
            and canonical_finding_body(item.get("body", ""))
            == canonical_finding_body(finding["body"])
            and _url(item)
        ):
            return item
    return None


def _root_fingerprint(item: dict, severity: str) -> str | None:
    """Check the shared requirements for fallback matches among trusted bot comments."""
    metadata = _metadata(item, _FINDING_MARKER) or {}
    fingerprint = metadata.get("fingerprint")
    if (
        not _url(item) or item.get("in_reply_to_id")
        or metadata.get("target") or metadata.get("metadata_only")
        or not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint)
    ):
        return None
    try:
        original_severity, _ = parse_finding_id(metadata.get("id"))
    except ValueError:
        return None
    return fingerprint if original_severity == severity else None


def _prior_discussion(finding: dict, inline: list[dict], reserved: set[str]) -> dict | None:
    """Verify a proposed repeat against trusted, current inline roots on this PR."""
    if "target" in finding or finding["side"] != "RIGHT" or not finding["line"]:
        return None
    for item in inline:
        if str(item.get("id")) != finding["prior_comment_id"]:
            continue
        if (
            item.get("subject_type") == "file" or item.get("path") != finding["path"]
            or item.get("line") != finding["line"] or item.get("side") != finding["side"]
        ):
            return None
        fingerprint = _root_fingerprint(item, finding["severity"])
        if fingerprint and fingerprint not in reserved:
            return item
    return None


def _previous_deletion(
    finding: dict[str, Any], inline: list[dict[str, Any]], reserved: set[str]
) -> dict[str, Any] | None:
    """Reuse a unique trusted deletion discussion when its line has left the review patch."""
    claim = canonical_finding_body(finding["body"])
    match = None
    for item in inline:
        body = item.get("body") or ""
        if not _PREVIOUS_DELETION.match(body):
            continue
        fingerprint = _root_fingerprint(item, finding["severity"])
        if not fingerprint or canonical_finding_body(body) != claim:
            continue
        if match or fingerprint in reserved:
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
    args = parser.parse_args()
    report = json.loads(args.report.read_text())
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
    )
    review_events.record("publication", complete=record["complete"])
    args.output.write_text(json.dumps(record, indent=2) + "\n")
    for error in record["errors"]:
        print(f"::warning::{error}")


if __name__ == "__main__":
    main()
