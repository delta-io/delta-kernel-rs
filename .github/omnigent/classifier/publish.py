"""Publish one current recommendation, serialized per PR by the verdict workflow.

    stale revision, scope or discussion -> leave the previous report and labels alone
    missing or invalid assessment      -> explain why and clear the count
    valid assessment                   -> update the report and reconcile the label
"""

import json
import re
import subprocess
import unicodedata
from urllib.parse import quote

from finding_publication import GitHub, PublicationError
from verdict import CLASSIFICATION_MARKER, fingerprint

from .evidence import Superseded, collect, current_pr, lines_changed
from .record import (
    FAILURES, RUN_MARKER, InvalidReport, new_record, read_assessment, report, summary,
)

LABELS = {count: f"human-reviewers: {count}" for count in range(3)}
CRITERIA = {
    "complexity": "Complexity", "risk": "Risk", "uncertainty": "Uncertainty",
    "additive_api": "Additive public API", "breaking_api": "Breaking public API",
    "persisted_data": "Persisted data changes", "security": "Security concerns",
    "size": "Change size",
    # Cite author access only when the change itself would need fewer reviewers.
    "author": "Author write access",
}
SCORES = {
    "complexity": ["Mechanical", "Simple", "Within one component", "Interacting", "Architectural"],
    "risk": ["Negligible", "Minor", "Moderate", "Serious", "Critical"],
    "uncertainty": ["Very low", "Low", "Moderate", "Significant", "Impact unclear"],
}


def _assessment(record, key):
    if key == "size":
        lines = lines_changed(record["sources"])
        return f"{lines:,} changed line{'s' if lines != 1 else ''}"
    if key == "author":
        return {True: "Yes", False: "No", None: "Unverified"}[record["author_write_access"]]
    change = record["change"]
    if key in SCORES:
        score = change[key]
        return f"{score}/5 · {SCORES[key][score - 1]}"
    if key == "security":
        return {"none": "None identified", "sensitive": "Sensitive",
                "uncertain": "Uncertain"}[change[key]]
    applies = (change[key] if key == "persisted_data"
               else change["public_api"] == key.removesuffix("_api"))
    return "Yes" if applies else "No"


def _inputs(record):
    # The discussion digest includes the PR head, target and scoped base. A policy or model
    # change can legitimately produce a new count even when the PR itself did not change.
    return fingerprint([record["digests"], record["versions"], record["policy"],
                        record["sources"]["author"], record["author_write_access"]])


def _overlap(record, previous):
    """An ordinary repeat saw the report at assessment time. An overlapping run missed it."""
    if (record["status"] != "ok" or not previous.get("source")
            or previous.get("inputs") != _inputs(record)):
        return False
    if previous["run"] == record["revision"]["run"]:
        # A publisher retry must preserve the original result behind an advanced marker.
        return previous["run"] != previous["source"]
    return previous["run"] != record["prior_run"]


def _author_explanation(record, old, policy_url):
    """Explain a binding author minimum or its removal without asking the model about access."""
    count = record["reviewer_count"]
    access = record["author_write_access"]
    change_count = max(n for key, n in record["minimums"].items() if key != "author")
    change = ("The change alone qualifies for zero reviewers" if change_count == 0
              else "The change alone calls for one reviewer")
    policy = f"[the classification policy]({policy_url})"
    if count == 0:
        reason = ("the author has repository write access" if access
                  else "the author minimum is zero")
        text = f"{change} and {policy} allows zero because {reason}"
    else:
        reason = ("the author lacks repository write access" if access is False
                  else "the author's repository write access could not be verified")
        reviewers = "one human reviewer" if count == 1 else "two human reviewers"
        text = f"{change}, but {policy} requires {reviewers} because {reason}"
    if old is not None and old != count:
        text += f" (changed from {old} to {count})"
    return text + "."


def _size_explanation(record, old, policy_url):
    """Use the same inclusive limits for the explanation and the deterministic size row."""
    count = record["reviewer_count"]
    policy = record["policy"]
    limit = policy["max_lines_for_one" if count == 2 else "max_lines_for_zero"]
    size = _assessment(record, "size")
    comparison = "above" if count else "within"
    reviewers = "one reviewer" if count == 2 else "zero reviewers"
    text = f"The PR has {size}, {comparison} the [limit of {limit:,}]({policy_url}) for {reviewers}"
    if old is not None and old != count:
        text += f" (changed from {old} to {count})"
    return text + "."


def _explanation(record, previous, policy_url):
    count = record["reviewer_count"]
    old = previous.get("count")
    key = next(key for key in CRITERIA if record["minimums"][key] == count)
    # A positive count needs a citation for a current winner. At zero the former winner
    # explains which restriction disappeared.
    if old and count == 0:
        key = previous.get("decisive", key)
    if key == "author":
        return _author_explanation(record, old, policy_url)
    if key == "size":
        return _size_explanation(record, old, policy_url)
    if key == "security":
        citation = record["kaizen"]["security"]["evidence"][0]
    else:
        citation = record["evidence"]["public_api" if key.endswith("_api") else key]
    url = citation["url"] or record["sources"]["files"][citation["path"]]
    # Link only to checked GitHub sources. Model text cannot add Markdown, mentions or HTML.
    reason = " ".join("".join(c if not unicodedata.category(c).startswith("C") else " "
                              for c in citation["reason"]).split())
    reason = re.split(r"(?<=[.!?])\s+", reason, maxsplit=1)[0][:220].rstrip(".!?")
    if not any(c.isalnum() for c in reason):
        reason = CRITERIA[key]
    escaped = "".join(c if c.isalnum() or c == " " else f"&#{ord(c)};" for c in reason)
    label = CRITERIA[key]
    criterion = label[0].lower() + label[1:]
    if key in SCORES:
        criterion += f" {record['change'][key]}/5"
    if count == 0:
        criterion += ", all criteria qualify for zero"
    if old is not None and old != count:
        criterion = f"{criterion}, changed from {old} to {count}"
    return f"[{escaped}](<{url}>) ({criterion})."


def render(record, previous):
    revision = record["revision"]
    repo = f"https://github.com/{revision['repository']}"
    head, run = revision["head"], revision["run"]
    policy = (f"{repo}/blob/{revision['workflow_sha']}/.github/omnigent/reviewer/README.md"
              "#classification-policy")
    links = (f"[Classification policy]({policy}) · Assessed commit "
             f"[{head[:7]}]({repo}/commit/{head}) · "
             f"[Workflow run]({repo}/actions/runs/{run['id']}/attempts/{run['attempt']})")
    count = record["reviewer_count"]
    state = {"run": run, "count": count, "source": previous.get("source")}
    heading = "## [Experimental] Kaptain Kernel Classification: "
    if count is None:
        heading += "Reviewer count unavailable"
        explanation = FAILURES[record["reason"]]
        rows = []
    else:
        heading += f"{count} human reviewer{'s' if count != 1 else ''} required"
        explanation = _explanation(record, previous, policy)
        rows = ["| Criterion | Assessment | Reviewers |", "| --- | --- | ---: |"]
        state["source"] = run
        state["inputs"] = _inputs(record)
        for key, label in CRITERIA.items():
            minimum = record["minimums"][key]
            cells = [label, _assessment(record, key), str(minimum)]
            if minimum == count and count > 0:
                state.setdefault("decisive", key)
                cells = [f"**{cell}**" for cell in cells]
            rows.append("| " + " | ".join(cells) + " |")
        rows.append(f"| **Final classification** | **Highest applicable count** | **{count}** |")
        rows.append("")
    visible = "\n".join([
        CLASSIFICATION_MARKER, heading, "", explanation, "",
        "<details>", "<summary>Show evaluation</summary>", "", *rows, links, "",
        "Informational only. GitHub merge rules are unchanged.", "", "</details>",
        "",
    ])
    return visible + _marker(dict(state, report_digest=fingerprint(visible)))


def _marker(state):
    return f"{RUN_MARKER}{json.dumps(state)} -->"


def publish(github, current):
    """Return the published assessment, or None if a complete overlapping result stands."""
    revision = current["revision"]
    repo, number = revision["repository"], revision["pr_number"]
    issue = f"repos/{repo}/issues/{number}"
    item, previous = report(github, revision)
    record = read_assessment(current)
    # A marker and a matching label can survive an edit that removed the explanation.
    visible = item["body"].rpartition(RUN_MARKER)[0] if item else ""
    retain = (_overlap(record, previous)
              and previous.get("report_digest") == fingerprint(visible)
              and _count_labels(github, issue) == {LABELS.get(previous.get("count"))})
    record = _recheck(github, current, record)
    if item is not None:
        endpoint = f"repos/{repo}/issues/comments/{item['id']}"
        if retain and record["status"] == "ok":
            # Advance the ordering marker even when keeping another run's answer. Otherwise
            # an intervening run could replace that answer after this duplicate finishes.
            run = revision["run"]
            if previous["run"] != run:
                body = visible + _marker(dict(previous, run=run))
                github.write("PATCH", endpoint, {"body": body})
            if _count_labels(github, issue) == {LABELS[previous["count"]]}:
                return None
            # A manual edit interrupted publication. Only our validated artifact can repair it.
        github.write("PATCH", endpoint, {"body": render(record, previous)})
    else:
        github.write("POST", f"{issue}/comments", {"body": render(record, previous)})

    # Persist the ordering decision before changing labels so a failed update still blocks
    # older runs. Reconcile against labels read after the potentially slow evidence checks.
    _reconcile_labels(github, issue, record["reviewer_count"])
    return record


def _recheck(github, current, record):
    """Discard stale results. A missing patch on the same revision makes the count unavailable."""
    revision = current["revision"]
    pr = current_pr(github, revision)
    if "digests" not in record:
        return record
    try:
        _, sources, digests = collect(github, revision, pr,
                                      expected_scope=record["revision"]["scoped_base"])
    except (PublicationError, subprocess.SubprocessError, OSError, KeyError, TypeError, ValueError):
        record = dict(current, reason="evidence")
    else:
        if record["digests"]["discussion"] != digests["discussion"]:
            raise Superseded()
        if record["status"] == "ok" and (record["digests"] != digests
                                         or record["sources"] != sources):
            record = dict(current, reason="mismatch")

    # Reading a large diff and paginated discussion can take several requests. Check for a
    # push, edit, draft conversion or close after those requests, immediately before writing.
    live = current_pr(github, revision)
    if (live["title"], live.get("body")) != (pr["title"], pr.get("body")):
        raise Superseded()
    return record


def _count_labels(github, issue):
    return {label["name"] for page in github.pages(f"{issue}/labels?per_page=100")
            for label in page if label["name"] in LABELS.values()}


def _reconcile_labels(github, issue, count):
    """Retry a partial update once, preserving all labels outside the classifier."""
    labels = _count_labels(github, issue)
    desired = LABELS.get(count)
    expected = {desired} if desired else set()
    if labels == expected:
        return
    for _ in range(2):
        try:
            if desired and desired not in labels:
                github.write("POST", f"{issue}/labels", {"labels": [desired]})
            for label in labels - expected:
                github.write("DELETE", f"{issue}/labels/{quote(label, safe='')}", {})
        except PublicationError:
            # GitHub may have accepted a write even when its response was lost.
            pass
        labels = _count_labels(github, issue)
        if labels == expected:
            return
    raise RuntimeError("Count label update was not confirmed")


def main():
    current = new_record()
    try:
        record = publish(GitHub(), current)
    except InvalidReport:
        summary(current, "Cannot verify the existing report's publication order. No updates.")
        raise SystemExit("Invalid classification report ordering metadata.") from None
    except Superseded:
        summary(current, "Skipped a superseded, closed or draft PR.")
    except Exception:
        summary(current, "Publication failed. Check the report and labels before retrying.")
        raise SystemExit("Classification publication failed.") from None
    else:
        if record is None:
            summary(current, "Kept the first complete assessment of identical inputs.")
            return
        message = "Published the report and reconciled the count label."
        if record["status"] != "ok":
            message = "Cleared the count. " + FAILURES[record["reason"]]
        summary(record, message)


if __name__ == "__main__":
    main()
