"""Bind assessments to workflow attempts and validate both published and cached results.

    previous report --> trusted workflow run --> validated history --> assess
    current run     --> exact artifact       --> validated record  --> publish

Only history can be absent without invalidating the current assessment.
"""

from dataclasses import asdict, dataclass
from io import BytesIO
import json
import os
from pathlib import Path
import re
import subprocess
from zipfile import BadZipFile, ZipFile
import zlib

from finding_publication import PublicationError
from reviewer_result import decode_json
from verdict import fingerprint, is_classification_report

from .evidence import Superseded, author_identity, lines_changed
from .policy import POLICY_VERSION, Policy, recommendation
from .rubric import RUBRIC_VERSION, policy_inputs, validate

MAX_RECORD_BYTES = 2_000_000
RUN_MARKER = "<!-- classification-run "
FAILURES = {
    "evidence": "The full change or human discussion could not be verified.",
    "model": "The assessment model failed or timed out.",
    "deadline": "The assessment ran out of time.",
    "conflict": "The retry disagreed on a reviewer-count input.",
    "record_size": "The assessment exceeded the saved record size limit.",
    "invalid": "The assessment failed validation.",
    "artifact": "The assessment artifact was missing or invalid.",
    "mismatch": "The assessment did not match the current PR evidence.",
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


class InvalidReport(ValueError):
    """The order of prior publications cannot be established."""


def _valid_run(run):
    return (isinstance(run, dict) and run.keys() == {"number", "id", "attempt"}
            and all(type(n) is int and n > 0 for n in run.values()))


def report(github, revision):
    """Read the unique bot report. Only a verifiable run permits another publication."""
    endpoint = f"repos/{revision['repository']}/issues/{revision['pr_number']}/comments"
    reports = [item for page in github.pages(endpoint + "?per_page=100") for item in page
               if is_classification_report("conversation", item)]
    if not reports:
        return None, {}
    try:
        item, = reports
        marker, = (line for line in item["body"].splitlines() if line.startswith(RUN_MARKER))
        if not marker.endswith(" -->"):
            raise InvalidReport()
        previous = decode_json(marker.removeprefix(RUN_MARKER).removesuffix(" -->"))
        old = previous["run"]
        if not _valid_run(old):
            raise InvalidReport()
    except (ValueError, TypeError, KeyError, RecursionError):
        raise InvalidReport() from None
    new = revision["run"]
    if (old["number"] > new["number"] or (old["number"] == new["number"]
            and (old["id"] != new["id"] or old["attempt"] > new["attempt"]))):
        raise Superseded()
    # Only the source locates reusable history. A duplicate can advance run independently.
    if not _valid_run(previous.get("source")):
        previous["source"] = None
    return item, previous


def mark_report(visible, record, previous, decisive):
    """Link the visible report to the attempt behind its count and the latest accepted run."""
    run = record["revision"]["run"]
    count = record["reviewer_count"]
    state = {"run": run, "count": count, "source": previous.get("source")}
    if count is not None:
        state.update(source=run, inputs=_inputs(record))
        if decisive:
            state["decisive"] = decisive
    return visible + _marker(dict(state, report_digest=fingerprint(visible)))


@dataclass(frozen=True)
class RetainedReport:
    """An intact comment and the count its visible assessment supports."""

    body: str
    count: int
    is_source_retry: bool


def retained_report(item, previous, record) -> RetainedReport | None:
    """Keep an intact report for a retry or overlapping assessment of the same inputs."""
    if (not item or record["status"] != "ok" or not previous.get("source")
            or previous.get("inputs") != _inputs(record)):
        return None
    visible = item["body"].rpartition(RUN_MARKER)[0]
    if (previous.get("report_digest") != fingerprint(visible)
            or type(previous.get("count")) is not int or previous["count"] not in (0, 1, 2)):
        return None
    run = record["revision"]["run"]
    # A retry of an overlap can match the ordering marker while the visible count still
    # belongs to another attempt. Only the source can repair its label from this record.
    is_source_retry = previous["source"] == run
    if previous["run"] == run:
        if is_source_retry and previous["count"] != record["reviewer_count"]:
            return None
        body = item["body"]
    elif previous["run"] == record["prior_run"]:
        # An ordinary repeat already saw this report at assessment time.
        return None
    else:
        # Keep the first complete answer but stop any intervening run from replacing it.
        body = visible + _marker(dict(previous, run=run))
    return RetainedReport(body, previous["count"], is_source_retry)


def _inputs(record):
    # The discussion digest includes the PR head, target and scoped base.
    return fingerprint([record["digests"], record["versions"], record["policy"],
                        record["sources"]["author"], record["author_write_access"]])


def _marker(state):
    return f"{RUN_MARKER}{json.dumps(state)} -->"


def unavailable(record, reason):
    """Keep only workflow metadata and evidence identifiers on failure."""
    failure = dict(new_record(), reason=reason, model_calls=record["model_calls"],
                   completeness=record["completeness"], reuse=record["reuse"])
    if "digests" in record:
        failure.update(revision=record["revision"], digests=record["digests"])
    return failure


def save_assessment(record):
    """Apply the limit to the exact bytes the publisher will read."""
    data = json.dumps(record).encode()
    if len(data) > MAX_RECORD_BYTES:
        record = unavailable(record, "record_size")
        data = json.dumps(record).encode()
    Path(os.environ["ASSESSMENT_PATH"]).write_bytes(data)
    return record


def read_assessment(current):
    """Return this attempt's validated result, defaulting to unavailable on artifact failure."""
    try:
        path = Path(os.environ["ASSESSMENT_PATH"])
        if os.environ["DOWNLOAD"] != "success" or path.stat().st_size > MAX_RECORD_BYTES:
            return current
        record = decode_json(path.read_text(encoding="utf-8"))
        _validate_record(record, current["revision"], current["versions"], Policy())
        return record
    except (OSError, KeyError, TypeError, ValueError, AttributeError, RecursionError):
        return current


def _validate_record(record, revision, versions, policy):
    """Bind both outcomes to the expected attempt. Recompute every displayed value on success."""
    expected = dict(revision, scoped_base=record["revision"]["scoped_base"])
    if (type(record["schema_version"]) is not int or record["schema_version"] != 1
            or fingerprint(record["revision"]) != fingerprint(expected)
            or fingerprint(record["versions"]) != fingerprint(versions)):
        raise ValueError("Mismatched assessment")
    if (type(record["model_calls"]) is not int or record["model_calls"] < 0
            or record["reuse"] not in ("full", "none")
            or record["completeness"].keys() != {"files", "patches", "discussion"}
            or not all(type(v) is bool for v in record["completeness"].values())):
        raise ValueError("Invalid assessment metadata")
    # A failure before evidence collection has no scoped base or digests to recheck.
    if record["status"] == "ok" or "digests" in record:
        if (not re.fullmatch("[0-9a-f]{40}", expected["scoped_base"])
                or record["digests"].keys() != {"diff", "discussion", "guidance"}
                or not all(re.fullmatch("[0-9a-f]{64}", d) for d in record["digests"].values())):
            raise ValueError("Invalid evidence identifiers")
    if record["status"] == "unavailable":
        if record["reviewer_count"] is not None or record["reason"] not in FAILURES:
            raise ValueError("Invalid failure record")
        return
    if (record["status"] != "ok" or Policy(**record["policy"]) != policy
            or (record["prior_run"] is not None and not _valid_run(record["prior_run"]))
            or record["policy"] != asdict(policy)
            or not all(record["completeness"].values())):
        raise ValueError("Incomplete assessment")
    author = record["sources"]["author"]
    if (author != author_identity(author)
            or (author is None and record["author_write_access"] is not None)):
        raise ValueError("Invalid author identity")
    answer = {key: record[key] for key in ("change", "evidence", "kaizen")}
    checked = validate(answer, record["sources"])
    expected = recommendation(policy_inputs(checked), policy,
                              author_write_access=record["author_write_access"],
                              lines_changed=lines_changed(record["sources"]))
    decision = {key: record[key] for key in expected}
    if checked["kaizen"] != record["kaizen"] or fingerprint(decision) != fingerprint(expected):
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
    response = subprocess.run(["gh", "api", endpoint], capture_output=True, check=True,
                              timeout=github.timeout(60))
    with ZipFile(BytesIO(response.stdout)) as archive:
        entry, = archive.infolist()
        if entry.filename != "assessment.json" or entry.file_size > MAX_RECORD_BYTES:
            raise ValueError("Invalid history")
        return decode_json(archive.read(entry).decode()), info["head_sha"]


def cached_assessment(github, current, previous):
    """Return a validated assessment only for the same revision, evidence, model and rubric."""
    run = previous.get("source")
    if not _valid_run(run):
        return None
    revision = current["revision"]
    try:
        old, sha = _download(github, revision["repository"], revision["pr_number"], run)
        # Validate the saved count under its original policy. The caller applies the current
        # thresholds and author permissions even when the model judgments are reusable.
        expected = dict(revision, run=run, workflow_sha=sha)
        versions = dict(current["versions"], policy=old["versions"]["policy"])
        _validate_record(old, expected, versions, Policy(**old["policy"]))
        # A reviewer can identify a missed behavior without changing a line of code.
        # Keep the judgments and their citations together, including on discussion edits.
        if (old["status"] != "ok" or old["revision"]["scoped_base"] != revision["scoped_base"]
                or old["digests"] != current["digests"] or old["sources"] != current["sources"]):
            return None
        return old
    except (PublicationError, subprocess.SubprocessError, BadZipFile, EOFError, zlib.error,
            OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError):
        return None


def summary(record, outcome):
    revision = record["revision"]
    text = (f"### Kaptain Kernel Classification for #{revision['pr_number']} "
            f"at `{revision['head'][:7]}`\n\n{outcome}\n")
    if "VERDICT" in os.environ:
        text += (f"\nVerdict {os.environ['VERDICT']}. Model calls {record['model_calls']}. "
                 f"Reuse {record['reuse']}. Policy v{POLICY_VERSION}.\n")
    if record["status"] == "ok":
        counts = record["sources"]["line_counts"]
        breakdown = ", ".join(f"{n} {kind}" for kind, n in counts.items())
        raised = "yes" if record["size_raised_count"] else "no"
        text += (f"\nReviewer count **{record['reviewer_count']}**\n\n"
                 f"Changed lines **{lines_changed(record['sources'])}** ({breakdown}). "
                 f"Size raised the count: **{raised}**.\n\n"
                 f"`{json.dumps(record['minimums'])}`\n")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
        output.write(text)
