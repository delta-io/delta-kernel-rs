"""Assess the verified PR with a read-only token. Only the publisher can update the PR.

    approve or report
           |
    full scoped diff + human feedback
           |
           +-- unchanged inputs -------> use the validated assessment
           +-- new discussion ---------> refresh work and security
           +-- new change or rubric ---> assess the full change

    assessment + author access + change size --> assessment.json --> classifier.publish

The publisher rechecks the evidence and recomputes the count before it writes.
"""

from copy import deepcopy
from dataclasses import asdict
import json
import os
from pathlib import Path

from finding_publication import GitHub
from verdict import run_model

from .evidence import (
    Superseded, add_context, author_write_access, collect, current_pr, lines_changed,
)
from .golden import summarize_tests
from .policy import (
    RETRY, RUBRIC, SCHEMA, Policy, UnclearReadiness, recommendation, validate,
)
from .record import FAILURES, MAX_RECORD_BYTES, cached_assessment, new_record, report, summary

MAX_PACKET_BYTES = 1_750_000


def classify(github, record, policy):
    """Assess the verified revision and apply the current policy to new or reusable judgments."""
    revision = record["revision"]
    record["reason"] = "evidence"
    pr = current_pr(github, revision)
    _, previous = report(github, revision)
    packet, sources, digests = collect(github, revision, pr, record["completeness"])
    revision["scoped_base"] = packet["pr"]["scoped_base"]
    record.update(sources=sources, digests=digests, prior_run=previous.get("run"))
    old = cached_assessment(github, record, previous)
    if record["reuse"] == "full":
        answer = {key: old[key] for key in ("change", "evidence", "kaizen")}
    else:
        answer = _assess(github, record, packet)
        if old:
            _reuse_change(answer, old, sources)

    # Cached judgments describe the change. Access can change without a push or reply.
    access = author_write_access(github, revision["repository"], sources["author"])
    decision = recommendation(answer["change"], policy, author_write_access=access,
                              lines_changed=lines_changed(sources))
    record.update(answer, status="ok", author_write_access=access,
                  policy=asdict(policy), **decision)
    record.pop("reason")


def _assess(github, record, packet):
    """Assess the complete PR. Retry only a contradictory judgment about remaining work."""
    sources = record["sources"]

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
    answer["change"]["security"] = answer["kaizen"]["security"]["status"]
    answer["kaizen"]["limitations"].extend(packet["gaps"])
    return answer


def _reuse_change(answer, old, sources):
    """Keep the unchanged patch's judgments while refreshing remaining work and security."""
    answer["change"] = dict(old["change"], security=answer["change"]["security"])
    answer["evidence"] = deepcopy(old["evidence"])
    # An amended commit can have the same patch but different blob URLs. Rebind citations
    # by path so a link to a removed file still points into the comparison's merge base.
    paths = {url: path for path, url in old["sources"]["files"].items()}
    for citation in answer["evidence"].values():
        if citation["url"]:
            citation["url"] = sources["files"][paths[citation["url"]]]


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
