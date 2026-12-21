"""Read the verified PR and save the assessment without writing to GitHub.

    approve or report
           |
    revision + scoped diff + guidance + human feedback
           |
           +-- matching assessment ---> reuse all model judgments
           +-- otherwise -------------> assess the full change

    assessment + author access + change size --> assessment.json
"""

from dataclasses import asdict
import json
import os
import subprocess
from time import monotonic

from finding_publication import GitHub
from reviewer_result import decode_json
from verdict import run_model

from .evidence import (
    Superseded, add_context, author_write_access, collect, current_pr, lines_changed,
)
from .golden import summarize_tests
from .policy import Policy, recommendation
from .record import (
    FAILURES, InvalidReport, cached_assessment, new_record, report, save_assessment, summary,
    unavailable,
)
from .rubric import ConflictingJudgments, judge, policy_inputs
from .schema import EvidenceError, InvalidJudgment

MAX_PACKET_BYTES = 1_750_000
ASSESSMENT_SECONDS = 13 * 60


def main():
    deadline = monotonic() + ASSESSMENT_SECONDS

    def remaining():
        seconds = deadline - monotonic()
        if seconds <= 0:
            raise AssessmentFailure("deadline")
        return seconds

    record = new_record()
    try:
        classify(GitHub(remaining=remaining), record, Policy(), remaining)
    except (Superseded, InvalidReport) as error:
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            output.write("skip=true\n")
        if isinstance(error, InvalidReport):
            summary(record, "Cannot verify the existing report's publication order. No updates.")
            raise SystemExit("Invalid classification report ordering metadata.") from None
        summary(record, "Skipped a superseded, closed or draft PR.")
        return
    except Exception as error:
        # GitHub errors may contain the full patch or human discussion.
        reason = str(error) if isinstance(error, AssessmentFailure) else "evidence"
        record = unavailable(record, "deadline" if monotonic() >= deadline else reason)
    record = save_assessment(record)
    summary(record, "Assessment saved." if record["status"] == "ok" else FAILURES[record["reason"]])


def classify(github, record, policy, remaining):
    """Apply the current policy and author access even when the model answer is reusable."""
    revision = record["revision"]
    pr = current_pr(github, revision)
    _, previous = report(github, revision)
    packet, sources, digests = collect(github, revision, pr, record["completeness"])
    revision["scoped_base"] = packet["pr"]["scoped_base"]
    record.update(sources=sources, digests=digests, prior_run=previous.get("run"))
    access = author_write_access(github, revision["repository"], sources["author"])
    old = cached_assessment(github, record, previous)
    remaining()
    if old is None:
        add_context(github, packet, revision["repository"])
        answer = _assess(record, packet, remaining)
        remaining()
    else:
        record.update(reuse="full", reused_from=old["revision"]["run"])
        answer = {key: old[key] for key in ("change", "evidence", "remaining_work")}

    decision = recommendation(policy_inputs(answer), policy, author_write_access=access,
                              lines_changed=lines_changed(sources))
    record.update(answer, status="ok", author_write_access=access,
                  policy=asdict(policy), **decision)
    record.pop("reason")


def _assess(record, packet, remaining):
    """Share one budget across test batches, the assessment and any readiness retry."""
    def call(prompt, data, schema):
        if len(json.dumps(data)) > MAX_PACKET_BYTES:
            raise EvidenceError("Oversized evidence")
        timeout = min(300, remaining())
        record["model_calls"] += 1
        try:
            result = run_model(prompt, data, schema, timeout=timeout)
            result.check_returncode()
        except (subprocess.SubprocessError, OSError):
            raise AssessmentFailure("model") from None
        output = decode_json(result.stdout)
        if output["is_error"] is not False:
            raise ValueError("Model error")
        return output["structured_output"]

    try:
        packet["files"], packet["test_findings"] = summarize_tests(packet["files"], call)
        return judge(packet, record["sources"], call)
    except EvidenceError:
        raise AssessmentFailure("evidence") from None
    except ConflictingJudgments:
        raise AssessmentFailure("conflict") from None
    except InvalidJudgment as error:
        # Only validator-authored diagnostics are safe to log. Decoder and CLI errors can
        # contain model output, PR text or other untrusted data.
        print(f"Rejected assessment: {error}")
        raise AssessmentFailure("invalid") from None
    except (ValueError, KeyError, TypeError, RecursionError):
        raise AssessmentFailure("invalid") from None


class AssessmentFailure(Exception):
    """Carry only a fixed diagnostic category across the model boundary."""


if __name__ == "__main__":
    main()
