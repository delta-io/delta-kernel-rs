"""Authorize a merge request and verify its point-in-time prerequisites."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys

from finding_publication import GitHub

SHA = re.compile(r"^[0-9a-f]{40}$")
WRITE = {"admin", "maintain", "write"}
QUEUE_QUERY = """query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) { id mergeQueueEntry { id } }
  }
}"""
ENQUEUE = """mutation($id: ID!, $head: GitObjectID!) {
  enqueuePullRequest(input: {pullRequestId: $id, expectedHeadOid: $head}) {
    mergeQueueEntry { id }
  }
}"""


class CIError(ValueError):
    def __init__(self, message, status="Unavailable"):
        super().__init__(message)
        self.status = status


def output(**values):
    with open(os.environ["GITHUB_OUTPUT"], "a") as stream:
        for name, value in values.items():
            print(f"{name}={value}", file=stream)


def status_output(**values):
    if os.environ.get("GITHUB_OUTPUT"):
        output(**values)


def allowed_list(value, actor):
    try:
        entries = json.loads(value or "[]")
    except (TypeError, ValueError):
        return False
    return (isinstance(entries, list) and all(isinstance(item, str) for item in entries)
            and bool(actor) and any(item.casefold() == actor.casefold() for item in entries))


def permission(github, repo, login):
    response = github.read(f"repos/{repo}/collaborators/{login}/permission")
    value = response.get("permission")
    if value not in WRITE | {"read", "triage", "none"}:
        raise ValueError("GitHub returned an unknown repository permission")
    return value in WRITE


def authorized(github, repo, actor, allowlist):
    return permission(github, repo, actor) or allowed_list(allowlist, actor)


def human_approvals(github, repo, number, author_id):
    """Count distinct currently authorized humans with an active GitHub approval."""
    if not isinstance(author_id, int) or author_id <= 0:
        raise ValueError("GitHub did not return the PR author's identity")
    reviews = []
    for page in github.pages(f"repos/{repo}/pulls/{number}/reviews?per_page=100"):
        if not isinstance(page, list):
            raise ValueError("GitHub returned invalid review data")
        reviews.extend(page)
    latest = {}
    for review in reviews:
        user = review.get("user") or {}
        state = review.get("state")
        if user.get("type") != "User" or user.get("id") == author_id:
            continue
        if state not in {"APPROVED", "CHANGES_REQUESTED", "DISMISSED"}:
            continue
        if not isinstance(user.get("id"), int) or not user.get("login"):
            raise ValueError("GitHub returned a review without a reviewer identity")
        stamp = (review.get("submitted_at") or "", review.get("id", 0))
        if not stamp[0] or not isinstance(stamp[1], int):
            raise ValueError("GitHub returned an undated review")
        if user["id"] not in latest or stamp > latest[user["id"]][0]:
            latest[user["id"]] = (stamp, state, user["login"])
    count = 0
    for _, state, login in latest.values():
        if state == "APPROVED" and permission(github, repo, login):
            count += 1
    return count


def required_checks(repo, number, configured):
    """Match configured required checks against GitHub's PR-associated required checks."""
    try:
        required = json.loads(configured)
    except (TypeError, ValueError) as error:
        raise CIError("MERGE_REQUIRED_CHECKS must be a nonempty JSON array") from error
    if (not isinstance(required, list) or not required
            or any(not isinstance(item, dict) or set(item) != {"workflow", "name"}
                   or not all(isinstance(item[key], str) and item[key] for key in item)
                   for item in required)):
        raise CIError("MERGE_REQUIRED_CHECKS must contain workflow/name objects")
    expected = {(item["workflow"], item["name"]) for item in required}
    if len(expected) != len(required):
        raise CIError("MERGE_REQUIRED_CHECKS contains duplicates")
    try:
        result = subprocess.run(
            ["gh", "pr", "checks", str(number), "--repo", repo, "--required", "--json",
             "workflow,name,state,bucket,link"], capture_output=True, text=True, timeout=60,
            check=False)
    except (OSError, subprocess.TimeoutExpired) as error:
        raise CIError("Unable to discover required PR checks") from error
    try:
        checks = json.loads(result.stdout)
    except ValueError as error:
        raise CIError("Required PR checks are unavailable") from error
    if not isinstance(checks, list) or not all(isinstance(check, dict) for check in checks):
        raise CIError("Invalid required PR checks")
    if result.returncode:
        buckets = {check.get("bucket") for check in checks if isinstance(check, dict)}
        status = "Failed" if "fail" in buckets else "Pending" if "pending" in buckets else "Unavailable"
        raise CIError("Required PR checks are pending, failing, or unavailable", status)
    observed = {}
    for check in checks:
        key = (check.get("workflow"), check.get("name"))
        if key in observed:
            raise CIError("Ambiguous required PR check")
        observed[key] = check
    if set(observed) != expected:
        raise CIError("Required PR checks differ from MERGE_REQUIRED_CHECKS or are missing")
    buckets = {check.get("bucket") for check in observed.values()}
    if buckets - {"pass", "skipping"}:
        status = "Failed" if "fail" in buckets else "Pending" if "pending" in buckets else "Unavailable"
        raise CIError("Required PR checks are pending or failing", status)


def pr_identity(github, repo, number):
    pr = github.read(f"repos/{repo}/pulls/{number}")
    if pr.get("state") != "open" or pr.get("draft") is not False:
        raise ValueError("PR must be open and ready for review")
    head, base = pr["head"]["sha"], pr["base"]["sha"]
    if not SHA.fullmatch(head) or not SHA.fullmatch(base):
        raise ValueError("Invalid PR revision")
    return pr, head, base


def pr_revision(github, repo, number):
    pr, head, base = pr_identity(github, repo, number)
    if pr.get("mergeable") is not True:
        raise ValueError("PR is conflicting or GitHub has not computed mergeability yet")
    # The PR check association can refer to GitHub's synthesized test merge, not the head.
    merge = pr.get("merge_commit_sha")
    if not merge or not SHA.fullmatch(merge):
        raise ValueError("GitHub has not prepared the PR test merge")
    commit = github.read(f"repos/{repo}/git/commits/{merge}")
    parents = [p["sha"] for p in commit.get("parents", [])]
    if len(parents) != 2 or not SHA.fullmatch(parents[0]) or parents[1] != head:
        raise ValueError("PR test merge does not match the current head")
    return pr, head, base


def required_human_approvals():
    """Return the fixed number of human approvals required for a merge."""
    return 2


def prerequisites(github, repo, number, actor, allowlist, checks):
    if not authorized(github, repo, actor, allowlist):
        raise ValueError("Commenter is not authorized to request a merge")
    pr, head, base = pr_revision(github, repo, number)
    if human_approvals(github, repo, number, pr["user"]["id"]) < required_human_approvals():
        raise ValueError("Two distinct human write-access approvals are required")
    required_checks(repo, number, checks)
    _, checked_head, checked_base = pr_revision(github, repo, number)
    if (head, base) != (checked_head, checked_base):
        raise ValueError("PR revision changed while checking CI; request /merge again")
    return head, base


def queue_state(github, repo, number):
    owner, name = repo.split("/")
    result = github.write("POST", "graphql", {"query": QUEUE_QUERY, "variables": {
        "owner": owner, "name": name, "number": int(number)}})
    if result.get("errors"):
        raise ValueError("Unable to read merge queue state")
    pr = result["data"]["repository"]["pullRequest"]
    if not pr or not pr.get("id"):
        raise ValueError("Unable to find the PR in the merge queue")
    return pr


def enqueue(github, pr_id, head):
    result = github.write("POST", "graphql", {"query": ENQUEUE, "variables": {
        "id": pr_id, "head": head}})
    if result.get("errors") or not result.get("data", {}).get("enqueuePullRequest", {}).get("mergeQueueEntry"):
        raise ValueError("GitHub rejected the merge queue request")


def main():
    mode = sys.argv[1]
    repo, number, actor = (os.environ[key] for key in ("REPO", "PR_NUMBER", "ACTOR"))
    if not number.isdecimal() or not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError("Invalid repository or PR number")
    if not re.fullmatch(r"[A-Za-z0-9-]+", actor):
        raise ValueError("Invalid GitHub actor")
    if os.environ.get("COMMENT_BODY", "").strip() != "/merge":
        raise ValueError("Use /merge on a line by itself, without options")
    github = GitHub()
    if mode == "human":
        has_write = permission(github, repo, actor)
        allowlisted = allowed_list(os.environ.get("AI_REVIEW_ALLOWLIST", ""), actor)
        if not has_write and not allowlisted:
            status_output(authorization="Failed", human="Not checked")
            raise ValueError("Commenter is not authorized to request a merge")
        pr, head, base = pr_identity(github, repo, number)
        if human_approvals(github, repo, number, pr["user"]["id"]) < required_human_approvals():
            status_output(authorization="Passed" if has_write else "Failed", human="Failed")
            raise ValueError("Two distinct human write-access approvals are required")
        output(head=head, base=base, authorization="Passed", human="Passed")
        return
    try:
        head, base = prerequisites(github, repo, number, actor,
                                   os.environ.get("AI_REVIEW_ALLOWLIST", ""),
                                   os.environ.get("MERGE_REQUIRED_CHECKS", ""))
    except CIError as error:
        status_output(authorization="Passed", human="Passed", ci=error.status)
        raise
    except (KeyError, TypeError, ValueError, RuntimeError, subprocess.TimeoutExpired):
        status_output(authorization="Unavailable", human="Unavailable", ci="Not checked")
        raise
    if mode == "prepare":
        if head != os.environ["HUMAN_HEAD"] or base != os.environ["HUMAN_BASE"]:
            status_output(authorization="Unavailable", human="Unavailable", ci="Unavailable")
            raise ValueError("PR revision changed after human approval check; request /merge again")
        output(head=head, base=base, authorization="Passed", human="Passed", ci="Passed")
    elif mode == "enqueue":
        if head != os.environ["EXPECTED_HEAD"] or base != os.environ["EXPECTED_BASE"]:
            status_output(authorization="Unavailable", human="Unavailable", ci="Unavailable")
            raise ValueError("PR revision changed; request /merge again")
        status_output(authorization="Passed", human="Passed", ci="Passed")
        state = queue_state(github, repo, number)
        if state.get("mergeQueueEntry"):
            print("PR is already in the merge queue.")
            status_output(result="already_queued")
        else:
            enqueue(github, state["id"], head)
            print("PR added to the merge queue.")
            status_output(result="queued")
    else:
        raise ValueError("Unknown merge command mode")


if __name__ == "__main__":
    try:
        main()
    except (KeyError, TypeError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        print(f"::error::{error}", file=sys.stderr)
        sys.exit(1)
