"""Assess the verified PR with a read-only token. Only the publisher can update the PR.

    approve or report
           |
    full scoped diff + human feedback
           |
           +-- unchanged inputs -------> use the validated assessment
           +-- new discussion ---------> refresh work and security
           +-- new change or rubric ---> assess the full change

    assessment + current policy --> assessment.json --> classifier_publish.py

The publisher rechecks the evidence and recomputes the count before it writes.
"""

from copy import deepcopy
from dataclasses import asdict
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
from zipfile import BadZipFile, ZipFile

from classifier_evidence import Superseded, add_context, collect, current_pr
from classifier_golden import summarize_tests
from classifier_policy import (
    POLICY_VERSION, RETRY, RUBRIC, RUBRIC_VERSION, SCHEMA, Policy, UnclearReadiness,
    reviewer_count, reviewer_minimums, validate,
)
from finding_publication import GitHub, PublicationError
from verdict import fingerprint, is_classification_report, run_model

MAX_PACKET_BYTES = 1_750_000
MAX_RECORD_BYTES = 2_000_000
RUN_MARKER = "<!-- classification-run "
FAILURES = {
    "evidence": "The full change or human discussion could not be verified.",
    "model": "The assessment model failed or timed out.",
    "invalid": "The assessment failed validation.",
    "artifact": "The assessment artifact was missing or invalid.",
}


def new_record():
    """Bind each attempt to workflow inputs. The model cannot select a publication destination."""
    revision = {
        "repository": os.environ["GITHUB_REPOSITORY"], "pr_number": int(os.environ["PR_NUMBER"]),
        "base": os.environ["BASE_SHA"], "head": os.environ["HEAD_SHA"], "scoped_base": None,
        "workflow_sha": os.environ["GITHUB_SHA"],
        "run": {key: int(os.environ[f"GITHUB_RUN_{key.upper()}"])
                for key in ("number", "id", "attempt")},
    }
    versions = {"model": os.environ["MODEL"], "rubric": RUBRIC_VERSION, "policy": POLICY_VERSION}
    return {"schema_version": 1, "status": "unavailable", "revision": revision,
            "versions": versions, "reviewer_count": None, "model_calls": 0,
            "completeness": {"files": False, "patches": False, "discussion": False},
            "reuse": "none", "reason": "artifact"}


def report(github, revision):
    """Find the workflow's report and reject late retries before model calls or writes."""
    endpoint = f"repos/{revision['repository']}/issues/{revision['pr_number']}/comments"
    reports = [item for page in github.pages(endpoint + "?per_page=100") for item in page
               if is_classification_report("conversation", item)]
    if not reports:
        return None, {}
    item, = reports
    marker = next(line for line in item["body"].splitlines() if line.startswith(RUN_MARKER))
    previous = json.loads(marker.removeprefix(RUN_MARKER).removesuffix(" -->"))
    old, new = previous["run"], revision["run"]
    if (old["number"] > new["number"] or (old["number"] == new["number"]
            and (old["id"] != new["id"] or old["attempt"] > new["attempt"]))):
        raise Superseded()
    return item["id"], previous


def validate_record(record, revision, versions, policy):
    """Verify the artifact independently of its filename, including every displayed minimum."""
    expected = dict(revision, scoped_base=record["revision"]["scoped_base"])
    if (type(record["schema_version"]) is not int or record["schema_version"] != 1
            or record["status"] != "ok" or fingerprint(record["revision"]) != fingerprint(expected)
            or not re.fullmatch("[0-9a-f]{40}", expected["scoped_base"])
            or fingerprint(record["versions"]) != fingerprint(versions)
            or any(record["completeness"][k] is not True for k in ("files", "patches", "discussion"))
            or record["digests"].keys() != {"diff", "discussion", "guidance"}
            or not all(re.fullmatch("[0-9a-f]{64}", d) for d in record["digests"].values())
            or record["policy"] != asdict(policy) or Policy(**record["policy"]) != policy):
        raise ValueError("Mismatched assessment")
    change = record["change"].copy()
    if change.pop("security") != record["kaizen"]["security"]["status"]:
        raise ValueError("Inconsistent security assessment")
    checked = validate({"change": change, "evidence": record["evidence"],
                        "kaizen": deepcopy(record["kaizen"])}, record["sources"])
    if (checked["kaizen"] != record["kaizen"]
            or fingerprint(record["minimums"]) != fingerprint(
                reviewer_minimums(record["change"], policy))
            or type(record["reviewer_count"]) is not int
            or record["reviewer_count"] != reviewer_count(record["change"], policy)):
        raise ValueError("Inconsistent classification")


def _download(github, repo, number, run):
    # The comment points to a previous run. Confirm its workflow and ref with GitHub before
    # trusting any artifact, including one with the expected name from a fork or preview.
    prefix = f"repos/{repo}/actions"
    path = f"{prefix}/runs/{run['id']}"
    info = github.read(f"{path}/attempts/{run['attempt']}")
    if (info["path"] != ".github/workflows/ai-verdict.yml"
            or info["repository"]["full_name"] != repo
            or info["head_repository"]["full_name"] != repo
            or info["head_branch"] != os.environ["DEFAULT_BRANCH"]
            or info["event"] not in ("issue_comment", "workflow_dispatch")
            or info["run_number"] != run["number"] or info["run_attempt"] != run["attempt"]
            or info["id"] != run["id"]):
        raise ValueError("Unexpected workflow")
    name = f"classification-pr-{number}-{run['id']}-{run['attempt']}"
    item, = github.read(f"{path}/artifacts?name={name}")["artifacts"]
    if item["name"] != name or item["expired"] or item["size_in_bytes"] > MAX_RECORD_BYTES:
        raise ValueError("Missing history")
    endpoint = f"{prefix}/artifacts/{int(item['id'])}/zip"
    response = subprocess.run(["gh", "api", endpoint], capture_output=True, check=True, timeout=60)
    with ZipFile(BytesIO(response.stdout)) as archive:
        entry, = archive.infolist()
        if entry.filename != "assessment.json" or entry.file_size > MAX_RECORD_BYTES:
            raise ValueError("Invalid history")
        return json.loads(archive.read(entry)), info["head_sha"]


def cached_assessment(github, current, previous):
    """Revalidate the last report under its original policy before reusing any judgment."""
    run = previous.get("source")
    if not run:
        return None
    revision = current["revision"]
    try:
        old, sha = _download(github, revision["repository"], revision["pr_number"], run)
        expected = dict(revision, run=run, workflow_sha=sha, head=old["revision"]["head"])
        versions = dict(current["versions"], policy=old["versions"]["policy"])
        digests = dict(current["digests"], discussion=old["digests"]["discussion"])
        validate_record(old, expected, versions, Policy(**old["policy"]))
        if (old["revision"]["scoped_base"] != revision["scoped_base"]
                or old["digests"] != digests
                or old["sources"]["files"].keys() != current["sources"]["files"].keys()):
            return None
        return old
    except (PublicationError, subprocess.SubprocessError, BadZipFile, OSError, ValueError,
            KeyError, TypeError, AttributeError, RuntimeError):
        return None


def _assess(github, record, packet, old):
    sources = record["sources"]
    if old:
        record["reused_from"] = old["revision"]["run"]
        if old["digests"] == record["digests"] and old["sources"] == sources:
            record["reuse"] = "full"
            return {k: old[k] for k in ("change", "evidence", "kaizen")}

    def call(prompt, data, schema):
        if len(json.dumps(data).encode()) > MAX_PACKET_BYTES:
            raise ValueError("Oversized evidence")
        record["reason"] = "model"
        record["model_calls"] += 1
        result = run_model(prompt, data, schema)
        result.check_returncode()
        record["reason"] = "invalid"
        output = json.loads(result.stdout)
        if output["is_error"] is not False:
            raise ValueError("Model error")
        return output["structured_output"]

    add_context(github, packet, record["revision"]["repository"])
    packet["files"], packet["test_findings"] = summarize_tests(packet["files"], call)
    try:
        answer = validate(call(RUBRIC, packet, SCHEMA), sources)
    except UnclearReadiness:
        answer = validate(call(RUBRIC + RETRY, packet, SCHEMA), sources)
    if old:
        # Replies can settle work or substantiate a security concern. Keep the other judgments
        # tied to the unchanged patch, even if the new model response scored it differently.
        record["reuse"] = "change"
        answer["change"] = old["change"].copy()
        answer["change"].pop("security")
        answer["evidence"] = deepcopy(old["evidence"])
        paths = {url: path for path, url in old["sources"]["files"].items()}
        for citation in answer["evidence"].values():
            if citation["url"]:
                citation["url"] = sources["files"][paths[citation["url"]]]
        validate(answer, sources)
    answer["change"]["security"] = answer["kaizen"]["security"]["status"]
    answer["kaizen"]["limitations"].extend(packet["gaps"])
    return answer


def classify(github, record, policy):
    revision = record["revision"]
    record["reason"] = "evidence"
    pr = current_pr(github, revision)
    _, previous = report(github, revision)
    packet, sources, digests = collect(github, revision, pr, record["completeness"])
    revision["scoped_base"] = packet["pr"]["scoped_base"]
    record.update(sources=sources, digests=digests)
    old = cached_assessment(github, record, previous)
    answer = _assess(github, record, packet, old)
    change = answer["change"]
    record.update(answer, status="ok", policy=asdict(policy),
                  minimums=reviewer_minimums(change, policy),
                  reviewer_count=reviewer_count(change, policy))
    record.pop("reason")


def summary(record, outcome):
    revision = record["revision"]
    text = (f"### Kaptain Kernel Classification for #{revision['pr_number']} "
            f"at `{revision['head'][:7]}`\n\n{outcome}\n")
    if "VERDICT" in os.environ:
        text += (f"\nVerdict {os.environ['VERDICT']}. Model calls {record['model_calls']}. "
                 f"Reuse {record['reuse']}. Policy v{POLICY_VERSION}.\n")
    if record["status"] == "ok":
        text += (f"\nReviewer count **{record['reviewer_count']}**\n\n"
                 f"`{json.dumps(record['minimums'])}`\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
        output.write(text)


def main():
    record = new_record()
    try:
        classify(GitHub(), record, Policy())
        if len(json.dumps(record)) > MAX_RECORD_BYTES:
            raise ValueError("Oversized record")
    except Superseded:
        summary(record, "Skipped a superseded, closed or draft PR.")
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            output.write("skip=true\n")
        return
    except Exception:
        # Model responses, patches and API errors can include arbitrary PR text.
        failure = dict(new_record(), reason=record.get("reason", "invalid"),
                       model_calls=record["model_calls"], reuse=record["reuse"])
        failure["completeness"] = record["completeness"]
        if "digests" in record:
            failure.update(revision=record["revision"], digests=record["digests"])
        record = failure
    Path(os.environ["ASSESSMENT_PATH"]).write_text(json.dumps(record))
    summary(record, "Assessment saved." if record["status"] == "ok" else FAILURES[record["reason"]])


if __name__ == "__main__":
    main()
