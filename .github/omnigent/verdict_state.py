"""Track trusted, revision-bound verdict attempts independently of merge decisions."""

from __future__ import annotations

import json
import os
import re
import sys

from finding_publication import GitHub
from review_scope import declared_parent_number
from verdict import (fingerprint, newest_review, read_comments, review_covers,
                     trusted_logins, unresolved_threads)

MARKER = "<!-- ai-verdict-state -->"
SHA = re.compile(r"^[0-9a-f]{40}$")
HASH = re.compile(r"^[0-9a-f]{64}$")


def emit(**values):
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        for name, value in values.items():
            print(f"{name}={value}", file=stream)


def capture(github, repo, number, head, base):
    """Capture substantive discussion and unresolved-thread state at a specific revision."""
    pr = github.read(f"repos/{repo}/pulls/{number}")
    if pr["head"]["sha"] != head or pr["base"]["sha"] != base:
        raise ValueError("PR revision changed while capturing verdict inputs")
    trusted = trusted_logins()
    comments = read_comments(github, repo, number, trusted)
    threads = sorted(unresolved_threads(repo, number), key=lambda item: json.dumps(item, sort_keys=True))
    parent_number = declared_parent_number(pr.get("body") or "", repo, int(number))
    parent = None
    if parent_number is not None:
        value = github.read(f"repos/{repo}/pulls/{parent_number}")
        parent = {"number": parent_number, "merged_at": value.get("merged_at"),
                  "head": (value.get("head") or {}).get("sha")}
    return fingerprint({"title": pr["title"], "body": pr.get("body") or "",
                        "trusted_logins": sorted(trusted), "parent": parent,
                        "comments": comments, "unresolved": threads})


def review_needed(github, repo, number, head, base):
    comments = read_comments(github, repo, number, trusted_logins())
    review = newest_review(comments, trusted_logins())
    return not review_covers(review, head, base)


def latest(github, repo, number, login, head, base, current):
    """Select the newest trusted attempt by its GitHub run creation time, not completion time."""
    if not login:
        return {"status": "missing", "fresh": False, "url": ""}
    attempts = []
    malformed = False
    for page in github.pages(f"repos/{repo}/issues/{number}/comments?per_page=100"):
        if not isinstance(page, list):
            raise ValueError("Invalid verdict comment page")
        for comment in page:
            user = comment.get("user") or {}
            body = comment.get("body") or ""
            if (user.get("type") != "Bot" or
                    (user.get("login") or "").casefold() != (login + "[bot]").casefold() or
                    not body.startswith(MARKER + "\n")):
                continue
            try:
                line = body.split("\n", 2)[1]
                if not line.startswith("<!-- ") or not line.endswith(" -->"):
                    malformed = True
                    continue
                metadata = json.loads(line[5:-4])
                order = (metadata["created_at"], int(metadata["run_id"]), int(metadata["attempt"]))
                if not isinstance(order[0], str) or not order[0] or order[1] < 1 or order[2] < 1:
                    malformed = True
                    continue
                if metadata["status"] not in {"pending", "passed", "failed", "unavailable", "stale"}:
                    malformed = True
                    continue
                url = comment["html_url"]
                if not url.startswith(f"https://github.com/{repo}/"):
                    malformed = True
                    continue
                attempts.append((order, int(comment["id"]), metadata, url))
            except (KeyError, TypeError, ValueError):
                malformed = True
                continue
    if malformed:
        return {"status": "stale", "fresh": False, "url": ""}
    if not attempts:
        return {"status": "missing", "fresh": False, "url": ""}
    _, _, record, url = max(attempts, key=lambda item: (item[0], item[1]))
    fresh = (record.get("status") in {"passed", "failed"} and
             record.get("head") == head and record.get("base") == base and
             record.get("fingerprint") == current)
    same_revision = record.get("head") == head and record.get("base") == base
    displayable = fresh or (same_revision and record["status"] in {"pending", "unavailable"})
    status = record["status"] if displayable else "stale"
    return {"status": status, "fresh": fresh, "url": url}


def write_record(github, repo, number, data, comment_id=None):
    body = MARKER + "\n<!-- " + json.dumps(data, sort_keys=True, separators=(",", ":")) + " -->"
    body += f"\n\nAI verdict: **{data['status']}**. [Workflow run]({os.environ['RUN_URL']})"
    if comment_id:
        return github.write("PATCH", f"repos/{repo}/issues/comments/{comment_id}", {"body": body})
    return github.write("POST", f"repos/{repo}/issues/{number}/comments", {"body": body})


def context(github, require_open=False):
    repo, number = os.environ["REPO"], os.environ["PR_NUMBER"]
    pr = github.read(f"repos/{repo}/pulls/{number}")
    if require_open and (pr.get("state") != "open" or pr.get("draft") is not False):
        raise ValueError("PR must be open and ready for review")
    head, base = pr["head"]["sha"], pr["base"]["sha"]
    if not SHA.fullmatch(head) or not SHA.fullmatch(base):
        raise ValueError("GitHub returned an invalid revision")
    return repo, number, head, base


def main():
    mode = sys.argv[1]
    github = GitHub()
    repo, number, head, base = context(github, require_open=mode in {"inspect", "start"})
    if mode == "inspect":
        current = capture(github, repo, number, head, base)
        state = latest(github, repo, number, os.environ["FINAL_REVIEW_APP_LOGIN"], head, base, current)
        force = os.environ.get("FORCE_VERDICT") == "true"
        review_missing = review_needed(github, repo, number, head, base)
        needed = force or not state["fresh"] or review_missing
        emit(head=head, base=base, needed=str(needed).lower(),
             review_needed=str(needed and review_missing).lower(),
             status=state["status"], url=state["url"])
    elif mode == "start":
        run = github.read(f"repos/{repo}/actions/runs/{os.environ['GITHUB_RUN_ID']}")
        record = {"created_at": run["created_at"], "run_id": int(os.environ["GITHUB_RUN_ID"]),
                  "attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]), "head": head, "base": base,
                  "fingerprint": "", "status": "pending"}
        comment = write_record(github, repo, number, record)
        if not isinstance(comment.get("id"), int):
            raise ValueError("Unable to create verdict status comment")
        emit(comment_id=comment["id"])
    elif mode == "capture":
        emit(fingerprint=capture(github, repo, number, head, base))
    elif mode == "finish":
        comment_id = os.environ["STATE_COMMENT_ID"]
        if not comment_id.isdecimal():
            raise ValueError("Invalid verdict status comment ID")
        comment = github.read(f"repos/{repo}/issues/comments/{comment_id}")
        login = os.environ["FINAL_REVIEW_APP_LOGIN"] + "[bot]"
        if ((comment.get("user") or {}).get("type") != "Bot" or
                ((comment.get("user") or {}).get("login") or "").casefold() != login.casefold() or
                not (comment.get("body") or "").startswith(MARKER + "\n")):
            raise ValueError("Verdict status comment is not trusted")
        line = comment["body"].split("\n", 2)[1]
        if not line.startswith("<!-- ") or not line.endswith(" -->"):
            raise ValueError("Invalid verdict status metadata")
        record = json.loads(line[5:-4])
        if str(record["run_id"]) != os.environ["GITHUB_RUN_ID"]:
            raise ValueError("Verdict status belongs to another run")
        input_head, input_base = os.environ.get("VERDICT_HEAD", ""), os.environ.get("VERDICT_BASE", "")
        expected = os.environ.get("VERDICT_INPUT", "")
        if not HASH.fullmatch(expected):
            status, expected = "unavailable", ""
        elif (input_head != head or input_base != base or
                capture(github, repo, number, head, base) != expected or
                review_needed(github, repo, number, head, base)):
            status, expected = "stale", ""
        elif os.environ.get("VERDICT_UNAVAILABLE") == "true":
            status, expected = "unavailable", ""
        elif os.environ.get("VERDICT_APPROVED") == "true":
            status = "passed"
        elif os.environ.get("VERDICT_WITHHELD") == "true":
            status = "failed"
        else:
            status, expected = "unavailable", ""
        record.update(head=head, base=base, fingerprint=expected, status=status)
        updated = write_record(github, repo, number, record, comment_id)
        url = updated.get("html_url") or comment.get("html_url") or ""
        if not url.startswith(f"https://github.com/{repo}/"):
            raise ValueError("Unable to resolve the verdict comment URL")
        emit(status=status, url=url)
    else:
        raise ValueError("Unknown verdict status mode")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, ValueError, RuntimeError) as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
