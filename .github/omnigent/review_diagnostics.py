"""Record review limits and errors without persisting source text or exception messages."""

from __future__ import annotations

import argparse
import json
import os
import warnings
from collections import Counter
from pathlib import Path
from typing import Any

EVENT_PATH_ENV = "AI_REVIEW_DIAGNOSTICS_PATH"
SECTION_MARKER = "<!-- ai-review-run-diagnostics -->"

_EVENTS = {
    "history_comments": "Older Conversation comments were outside the history fetch window.",
    "history_reviews": "Older reviews were outside the history fetch window.",
    "history_review_comments": "Inline comments were outside a review's history fetch window.",
    "history_inline_locations": (
        "Inline-location lookup reached its page limit; older locations may be omitted."
    ),
    "history_fetch_error": "Previous review history could not be fetched.",
    "history_locations_error": "Previous inline-comment locations could not be fetched.",
    "history_entry_chars": "A previous review entry was shortened.",
    "history_total_chars": "Older review entries were omitted from reviewer context.",
    "source_file_bytes": (
        "A source-file read was rejected because the file exceeded the byte limit."
    ),
    "source_line_chars": "A source line could not fit in a tool response.",
    "source_page_chars": (
        "A source response reached its character limit and returned a continuation cursor."
    ),
    "source_page_lines": (
        "A source response reached its requested line count and returned a continuation cursor."
    ),
    "source_output_chars": "Source-tool output was shortened at the response character limit.",
    "source_error": "A source-tool request failed; its error was returned to the reviewer.",
    "source_missing": "A requested source file or directory did not exist.",
    "source_permission": "A source-tool request encountered a filesystem permission error.",
    "source_access_denied": "A source-tool request tried to leave its permitted source tree.",
    "source_binary": "A source-file read was rejected because the file is binary.",
    "source_request_lines": "A source read requested more lines than the tool permits.",
    "search_query_chars": "A source search query exceeded the character limit.",
    "search_request_results": "A source search requested more results than the tool permits.",
    "list_request_entries": "A file listing requested more entries than the tool permits.",
    "search_file_bytes": "Search skipped a file that exceeded the per-file byte limit.",
    "search_scan_bytes": "Search reached its scanned-byte budget; narrower searches may be needed.",
    "search_scan_files": "Search reached its file-count budget; narrower searches may be needed.",
    "search_results": "Search reached its result limit; further matches may exist.",
    "search_match_chars": "A matching source line was shortened in search output.",
    "list_entries": "A file listing reached its entry limit; more entries may exist.",
    "review_preparation_error": "Review preparation failed before the model run.",
    "review_run_error": (
        "The model/reviewer run failed; see the workflow log for the provider or harness error."
    ),
    "review_incomplete": "The reviewer reported an incomplete review.",
    "review_model_error": "The reviewer reported a model or gateway failure.",
    "review_tool_error": "The reviewer reported a tool failure.",
    "review_timeout": "The reviewer reported a timeout.",
    "review_dispatch_error": "The reviewer reported a dispatch failure.",
    "review_reviewer_error": "The reviewer reported an unavailable or failed reviewer.",
    "review_checker_error": "The reviewer reported a failed findings-checking gate.",
    "review_dispatch_limit": "A reviewer dispatch was denied by the per-turn dispatch limit.",
    "review_validation_error": "The review output failed validation.",
    "review_output_chars": "The review exceeded the publication character limit.",
    "review_cancelled": (
        "The job was cancelled or reached a runner time limit; recording may be incomplete."
    ),
    "publication_error": (
        "Review publication encountered an error; delivery details are shown in the report."
    ),
    "diagnostics_unavailable": "Some run diagnostics are unavailable or malformed.",
}


def initialize(path: Path) -> None:
    """Start a private event log for one workflow run."""
    descriptor = os.open(
        path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0), 0o600
    )
    os.close(descriptor)
    path.chmod(0o600)
    Path(str(path) + ".failed").unlink(missing_ok=True)


def record_event(
    code: str, *, count: int = 1, observed: int | None = None, limit: int | None = None,
) -> None:
    """Append a fixed-code event when workflow diagnostics are enabled.

    Events contain only numeric measurements and a checked-in code. They never contain file
    contents, paths, credentials, or exception messages. One append write keeps concurrent
    reviewer processes from interleaving JSON records on the runner's local filesystem.
    """
    event = _validate_event({"code": code, "count": count, "observed": observed, "limit": limit})
    path = os.environ.get(EVENT_PATH_ENV)
    if not path:
        return
    try:
        descriptor = os.open(
            path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_NOFOLLOW", 0), 0o600
        )
        try:
            encoded = (json.dumps(event, separators=(",", ":")) + "\n").encode("utf-8")
            if os.write(descriptor, encoded) != len(encoded):
                raise OSError("incomplete diagnostics write")
        finally:
            os.close(descriptor)
    except OSError:
        try:
            descriptor = os.open(
                path + ".failed", os.O_WRONLY | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600
            )
            os.close(descriptor)
        except OSError:
            pass
        warnings.warn("AI review diagnostics could not be recorded.", RuntimeWarning, stacklevel=2)


def collect_events(path: Path) -> dict[str, Any]:
    """Aggregate the event log, marking missing or invalid records explicitly."""
    counts: Counter[str] = Counter()
    observed: dict[str, int] = {}
    limits: dict[str, tuple[int, int]] = {}
    try:
        with path.open(encoding="utf-8") as events:
            for line in events:
                try:
                    event = _validate_event(json.loads(line))
                except (ValueError, TypeError):
                    counts["diagnostics_unavailable"] += 1
                    continue
                code = event["code"]
                counts[code] += event["count"]
                if event["observed"] is not None:
                    observed[code] = max(observed.get(code, 0), event["observed"])
                if event["limit"] is not None:
                    low, high = limits.get(code, (event["limit"], event["limit"]))
                    limits[code] = min(low, event["limit"]), max(high, event["limit"])
    except (OSError, UnicodeError):
        counts["diagnostics_unavailable"] += 1
    if Path(str(path) + ".failed").exists():
        counts["diagnostics_unavailable"] += 1
    return {"events": [
        {"code": code, "count": count, "limit": limits.get(code, (None, None))[1],
         "minimum_limit": limits.get(code, (None, None))[0], "observed": observed.get(code)}
        for code, count in sorted(counts.items())
    ]}


def load_report(path: Path) -> dict[str, Any]:
    """Read a report, replacing unavailable or invalid data with an explicit diagnostic."""
    try:
        report = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(report, dict) or not isinstance(report.get("events"), list):
            raise ValueError("invalid diagnostics report")
        return {"events": [_validate_event(event) for event in report["events"]]}
    except (OSError, ValueError, TypeError):
        return _unavailable_report()


def _unavailable_report() -> dict[str, Any]:
    return {"events": [{"code": "diagnostics_unavailable", "count": 1,
                        "observed": None, "limit": None}]}


def format_section(report: dict[str, Any], run_url: str, *, publication_errors: int = 0) -> str:
    """Render a collapsible section using only checked-in labels and validated counts."""
    events = [_validate_event(event) for event in report["events"]]
    if publication_errors:
        events.append(_validate_event({"code": "publication_error", "count": publication_errors}))
    rows = []
    for event in events:
        measurements = [f"{event['count']:,} occurrence(s)"]
        if event["limit"] is not None:
            low, high = event["minimum_limit"], event["limit"]
            measurements.append(f"limits {low:,} to {high:,}" if low is not None and low != high
                                else f"limit {high:,}")
        if event["observed"] is not None:
            measurements.append(f"maximum observed {event['observed']:,}")
        rows.append(f"- {_EVENTS[event['code']]} ({'; '.join(measurements)})")
    body = "\n".join(rows) if rows else "No limits or exceptions were recorded."
    return (
        f"{SECTION_MARKER}\n<details><summary>Limits and exceptions</summary>\n\n{body}\n\n"
        "Continuation cursors indicate pagination, not necessarily omitted context. "
        "Provider-internal retries or recovered reviewer failures may not be observable. "
        "Abrupt runner termination can prevent reporting.\n\n"
        f"[Workflow log]({run_url})\n\n</details>"
    )


def record_history_windows(document: Any, inline_comments: Any) -> None:
    """Record history pages that GitHub identifies as incomplete."""
    if isinstance(inline_comments, list) and len(inline_comments) >= 100:
        record_event("history_inline_locations", observed=len(inline_comments), limit=100)
    if not isinstance(document, dict):
        return
    pull_request = ((document.get("data") or {}).get("repository") or {}).get("pullRequest")
    if not isinstance(pull_request, dict):
        return
    for name, code, limit in (("comments", "history_comments", 30),
                              ("reviews", "history_reviews", 30)):
        connection = pull_request.get(name) or {}
        if (connection.get("pageInfo") or {}).get("hasPreviousPage"):
            record_event(code, observed=connection.get("totalCount"), limit=limit)
    for review in (pull_request.get("reviews") or {}).get("nodes", []):
        connection = review.get("comments") or {}
        if (connection.get("pageInfo") or {}).get("hasNextPage"):
            record_event("history_review_comments", observed=connection.get("totalCount"), limit=50)


def observed_spawn_bounds(**arguments):
    """Keep Omnigent's dispatch guard and record its limit denials."""
    from omnigent.policies.builtins.orchestration import spawn_bounds

    evaluate = spawn_bounds(**arguments)

    def _evaluate(event):
        decision = evaluate(event)
        if decision.get("result") == "DENY":
            record_event("review_dispatch_limit", limit=arguments.get("max_dispatches_per_turn"))
        return decision

    reset_turn = getattr(evaluate, "reset_turn", None)
    if reset_turn is not None:
        _evaluate.reset_turn = reset_turn
    return _evaluate


def _validate_event(event: Any) -> dict[str, Any]:
    if not isinstance(event, dict) or event.get("code") not in _EVENTS:
        raise ValueError("unknown diagnostics event")
    count = event.get("count", 1)
    if type(count) is not int or count <= 0:
        raise ValueError("invalid diagnostics count")
    result = {"code": event["code"], "count": count}
    for key in ("observed", "limit", "minimum_limit"):
        value = event.get(key)
        if value is not None and (type(value) is not int or value < 0):
            raise ValueError("invalid diagnostics measurement")
        result[key] = value
    return result


def main() -> None:
    """Initialize, record, collect, or render diagnostics for workflow steps."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    initialize_parser = commands.add_parser("init")
    initialize_parser.add_argument("path", type=Path)
    record_parser = commands.add_parser("record")
    record_parser.add_argument("code", choices=_EVENTS)
    collect_parser = commands.add_parser("collect")
    collect_parser.add_argument("--output", type=Path, required=True)
    collect_parser.add_argument("--publication", type=Path)
    for name in ("context-outcome", "review-outcome", "validation-outcome", "job-status",
                 "review-status", "publication-outcome"):
        collect_parser.add_argument(f"--{name}", default="")
    append_parser = commands.add_parser("append")
    append_parser.add_argument("--summary", type=Path, required=True)
    append_parser.add_argument("--report", type=Path, required=True)
    append_parser.add_argument("--output", type=Path, required=True)
    append_parser.add_argument("--run-url", required=True)
    args = parser.parse_args()
    if args.command == "init":
        initialize(args.path)
    elif args.command == "record":
        record_event(args.code)
    elif args.command == "collect":
        if args.context_outcome == "failure":
            record_event("review_preparation_error")
        if args.review_outcome == "failure" or args.review_status not in ("", "0"):
            record_event("review_run_error")
        if args.validation_outcome == "failure":
            record_event("review_validation_error")
        if args.job_status == "cancelled":
            record_event("review_cancelled")
        path = os.environ.get(EVENT_PATH_ENV)
        report = collect_events(Path(path)) if path else _unavailable_report()
        errors = 0
        if args.publication and args.publication.exists():
            try:
                errors = len(json.loads(args.publication.read_text())["errors"])
            except (OSError, ValueError, TypeError, KeyError):
                errors = 1
        if args.publication_outcome == "failure":
            errors = max(1, errors)
        if errors:
            report["events"].append(_validate_event({"code": "publication_error", "count": errors}))
        args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    else:
        summary = args.summary.read_text(encoding="utf-8")
        section = format_section(load_report(args.report), args.run_url)
        args.output.write_text(summary.rstrip() + "\n\n" + section + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
