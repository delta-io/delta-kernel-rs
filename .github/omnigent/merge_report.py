"""Publish and update one privacy-preserving merge request result."""

from __future__ import annotations

import os
import re
import sys

from finding_publication import GitHub
from verdict_state import capture, context, latest

MARKER = "<!-- merge-command-result -->"
STATUSES = {"Passed", "Failed", "Pending", "Unavailable", "Not checked", "Stale"}


def safe_status(value, default="Unavailable"):
    return value if value in STATUSES else default


def verdict_row(status, url, repo):
    status = safe_status(status)
    if url and re.fullmatch(rf"https://github\.com/{re.escape(repo)}/(?:pull|issues)/[0-9]+#[A-Za-z0-9-]+", url):
        return f"{status} · [Last verdict]({url})"
    return status


def current_verdict(github, repo, number, login):
    """Recheck a completed verdict before reporting it as current."""
    if not login:
        return {"status": "unavailable", "url": ""}
    try:
        _, _, head, base = context(github)
        current = capture(github, repo, number, head, base)
        return latest(github, repo, number, login, head, base, current)
    except (KeyError, TypeError, ValueError, RuntimeError):
        return {"status": "unavailable", "url": ""}


def format_result(outcome, authorization, human, ci, ai, repo, number, run_url):
    headings = {"queued": "🚢 Added to the merge queue.",
                "already_queued": "🚢 Already in the merge queue."}
    heading = headings.get(outcome, "❌ Merge request stopped.")
    authorization, human, ci, ai = [safe_status(value) for value in (authorization, human, ci, ai)]
    if outcome in headings:
        next_step = ""
    elif human == "Failed":
        next_step = "Obtain the required human approvals, then post `/merge` again."
    elif authorization == "Failed":
        next_step = "Check merge authorization, then post `/merge` again."
    elif ci in {"Failed", "Pending"}:
        next_step = "Wait for required CI to pass, then post `/merge` again."
    else:
        next_step = "Check the workflow run, then post `/merge` again."
    if ci not in {"Not checked", "Unavailable"}:
        ci += f" · [CI](https://github.com/{repo}/pull/{number}/checks)"
    lines = [
        MARKER, f"**{heading}**", "", "| Check | Result |", "| --- | --- |",
        f"| Merge Authorization | {authorization} |", f"| Human approvals | {human} |",
        f"| CI | {ci} |", f"| AI verdict | {ai} |", "",
    ]
    if next_step:
        lines.append(next_step)
    lines.append(f"[Workflow run]({run_url})")
    return "\n".join(lines)


def main():
    mode = sys.argv[1]
    github = GitHub()
    repo, number = os.environ["REPO"], os.environ["PR_NUMBER"]
    if mode == "create":
        human_result = os.environ.get("HUMAN_RESULT")
        prepare_result = os.environ.get("PREPARE_RESULT")
        enqueue_result = os.environ.get("ENQUEUE_RESULT")
        prefix = "ENQUEUE" if prepare_result == "success" and enqueue_result != "skipped" else (
            "PREPARE" if human_result == "success" and prepare_result != "skipped" else "HUMAN")
        authorization = os.environ.get(prefix + "_AUTH", "")
        human = os.environ.get(prefix + "_HUMAN", "")
        ci = os.environ.get(prefix + "_CI", "") if prefix != "HUMAN" else "Not checked"
        ai = "Pending" if os.environ.get("AI_ALLOWED") == "true" else "Not checked"
        outcome = os.environ.get("QUEUE_OUTCOME", "") if enqueue_result == "success" else ""
        body = format_result(outcome, authorization, human, ci, ai, repo, number, os.environ["RUN_URL"])
        comment = github.write("POST", f"repos/{repo}/issues/{number}/comments", {"body": body})
        comment_id = comment.get("id")
        if not isinstance(comment_id, int) or comment_id <= 0:
            raise ValueError("GitHub did not return the merge result comment ID")
        author = (comment.get("user") or {}).get("login", "")
        if author not in {"github-actions[bot]", os.environ.get("APP_SLUG", "") + "[bot]"}:
            raise ValueError("GitHub returned an unexpected merge result author")
        with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
            print(f"comment_id={comment_id}", file=stream)
            print(f"author={author}", file=stream)
    elif mode == "update":
        comment_id = os.environ["COMMENT_ID"]
        if not comment_id.isdecimal():
            raise ValueError("Invalid merge result comment ID")
        comment = github.read(f"repos/{repo}/issues/comments/{comment_id}")
        user = comment.get("user") or {}
        bot = (user.get("login") or "").casefold()
        expected = os.environ.get("APP_SLUG", "").casefold()
        if (user.get("type") != "Bot" or
                bot not in {"github-actions[bot]", expected + "[bot]"} or
                not (comment.get("body") or "").startswith(MARKER + "\n")):
            raise ValueError("Merge result comment is not trusted")
        results = {"passed": "Passed", "failed": "Failed", "pending": "Pending",
                   "stale": "Stale", "unavailable": "Unavailable", "missing": "Unavailable"}
        if os.environ.get("AI_ALLOWED") == "true" or os.environ.get("AI_STATUS"):
            latest_status = current_verdict(github, repo, number, os.environ.get("APP_SLUG", ""))
            status = results.get(latest_status["status"], "Unavailable")
            url = latest_status["url"] or os.environ.get("AI_URL", "")
        else:
            status = "Not checked"
            url = os.environ.get("AI_URL", "")
        value = verdict_row(status, url, repo)
        body, replaced = re.subn(r"(?m)^\| AI verdict \| [^\n]* \|$", f"| AI verdict | {value} |", comment["body"])
        if replaced != 1:
            raise ValueError("Merge result comment has no unique AI verdict row")
        github.write("PATCH", f"repos/{repo}/issues/comments/{comment_id}", {"body": body})
    else:
        raise ValueError("Unknown merge result mode")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, ValueError, RuntimeError) as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
