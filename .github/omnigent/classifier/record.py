"""Bind assessments to workflow attempts and validate both published and cached results.

    previous report --> trusted workflow run --> validated history --> assess
    current run     --> exact artifact       --> validated record  --> publish

Only history can be absent without invalidating the current assessment.
"""

from copy import deepcopy
from dataclasses import asdict
from io import BytesIO
import json
import os
import re
import subprocess
from zipfile import BadZipFile, ZipFile

from finding_publication import PublicationError
from verdict import fingerprint, is_classification_report

from .evidence import Superseded
from .policy import (
    POLICY_VERSION, RUBRIC_VERSION, Policy, reviewer_count, reviewer_minimums, validate,
)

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
        "run": {
            "number": int(os.environ["GITHUB_RUN_NUMBER"]), "id": int(os.environ["GITHUB_RUN_ID"]),
            "attempt": int(os.environ["ASSESSMENT_ATTEMPT"]),
        },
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
            or any(record["completeness"][k] is not True
                   for k in ("files", "patches", "discussion"))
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
