"""Recheck the read-only assessment and reconcile one report and the three count labels."""

import json
import os
from pathlib import Path
import re
import unicodedata
from urllib.parse import quote

from finding_publication import GitHub
from verdict import CLASSIFICATION_MARKER, fingerprint

from .evidence import Superseded, collect, current_pr
from .policy import Policy
from .record import (
    FAILURES, MAX_RECORD_BYTES, RUN_MARKER, new_record, report, summary, validate_record,
)

LABELS = {count: f"human-reviewers: {count}" for count in range(3)}
CRITERIA = {
    "complexity": "Complexity", "risk": "Risk", "uncertainty": "Uncertainty",
    "additive_api": "Additive public API", "breaking_api": "Breaking public API",
    "persisted_data": "Persisted data changes", "security": "Security concerns",
}
SCORES = {
    "complexity": ["Mechanical", "Simple", "Within one component", "Interacting", "Architectural"],
    "risk": ["Negligible", "Minor", "Moderate", "Serious", "Critical"],
    "uncertainty": ["Very low", "Low", "Moderate", "Significant", "Impact unclear"],
}


def _assessment(change, key):
    if key in SCORES:
        score = change[key]
        return f"{score}/5 · {SCORES[key][score - 1]}"
    if key == "security":
        return {"none": "None identified", "sensitive": "Sensitive",
                "uncertain": "Uncertain"}[change[key]]
    applies = (change[key] if key == "persisted_data"
               else change["public_api"] == key.removesuffix("_api"))
    return "Yes" if applies else "No"


def _explanation(record, previous):
    count = record["reviewer_count"]
    old = previous.get("count")
    key = next(key for key in CRITERIA if record["minimums"][key] == count)
    # A positive count needs a citation for a current winner. At zero the former winner
    # explains which restriction disappeared.
    if old and count == 0:
        key = previous["decisive"]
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
        explanation = _explanation(record, previous)
        rows = ["| Criterion | Assessment | Reviewers |", "| --- | --- | ---: |"]
        state["source"] = run
        for key, label in CRITERIA.items():
            minimum = record["minimums"][key]
            cells = [label, _assessment(record["change"], key), str(minimum)]
            if minimum == count and count > 0:
                state.setdefault("decisive", key)
                cells = [f"**{cell}**" for cell in cells]
            rows.append("| " + " | ".join(cells) + " |")
        rows.append(f"| **Final classification** | **Highest applicable count** | **{count}** |")
        rows.append("")
    return "\n".join([
        CLASSIFICATION_MARKER, heading, "", explanation, "",
        "<details>", "<summary>Show evaluation</summary>", "", *rows, links, "",
        "Informational only. GitHub merge rules are unchanged.", "", "</details>",
        f"{RUN_MARKER}{json.dumps(state)} -->",
    ])


def _read_record(github, current, pr):
    revision = current["revision"]
    try:
        path = Path(os.environ["ASSESSMENT_PATH"])
        if os.environ["DOWNLOAD"] != "success" or path.stat().st_size > MAX_RECORD_BYTES:
            return current
        record = json.loads(path.read_bytes())
        if record["status"] == "unavailable":
            expected = dict(revision, scoped_base=record["revision"]["scoped_base"])
            if (type(record["schema_version"]) is not int or record["schema_version"] != 1
                    or record["versions"] != current["versions"]
                    or fingerprint(record["revision"]) != fingerprint(expected)
                    or record["reviewer_count"] is not None or record["reason"] not in FAILURES):
                return current
            current["reason"] = record["reason"]
            if "digests" not in record:
                return current
        else:
            validate_record(record, revision, current["versions"], Policy())
        packet, sources, digests = collect(github, revision, pr)
        if (record["revision"]["scoped_base"] != packet["pr"]["scoped_base"]
                or record["digests"]["discussion"] != digests["discussion"]):
            raise Superseded()
        if record["status"] != "ok":
            return current
        if record["digests"] != digests or record["sources"] != sources:
            return current
        return record
    except (OSError, KeyError, TypeError, ValueError, AttributeError, RecursionError):
        return current


def publish(github, current):
    revision = current["revision"]
    repo, number = revision["repository"], revision["pr_number"]
    issue = f"repos/{repo}/issues/{number}"

    def count_labels():
        return {label["name"] for page in github.pages(f"{issue}/labels?per_page=100")
                for label in page if label["name"] in LABELS.values()}

    comment_id, previous = report(github, revision)
    pr = current_pr(github, revision)
    record = _read_record(github, current, pr)
    labels = count_labels()
    body = render(record, previous)
    live = current_pr(github, revision)
    if (live["title"], live.get("body")) != (pr["title"], pr.get("body")):
        raise Superseded()
    # Write the ordering information first. Even if a label request fails, an older workflow
    # must never restore its own count on a later retry.
    if comment_id is None:
        github.write("POST", f"{issue}/comments", {"body": body})
    else:
        github.write("PATCH", f"repos/{repo}/issues/comments/{comment_id}", {"body": body})
    desired = LABELS.get(record["reviewer_count"])
    if desired and desired not in labels:
        github.write("POST", f"{issue}/labels", {"labels": [desired]})
    for label in labels - {desired}:
        github.write("DELETE", f"{issue}/labels/{quote(label, safe='')}", {})
    expected = {desired} if desired else set()
    if labels != expected and count_labels() != expected:
        raise RuntimeError("Count label update was not confirmed")
    return record


def main():
    current = new_record()
    try:
        record = publish(GitHub(), current)
    except Superseded:
        summary(current, "Skipped a superseded, closed or draft PR.")
    except Exception:
        summary(current, "Publication failed. Check the report and labels before retrying.")
        raise SystemExit("Classification publication failed.") from None
    else:
        message = "Published the report and reconciled the count label."
        if record["status"] != "ok":
            message = "Cleared the count. " + FAILURES[record["reason"]]
        summary(record, message)


if __name__ == "__main__":
    main()
