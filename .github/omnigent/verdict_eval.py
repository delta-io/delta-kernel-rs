"""Replay frozen verdict cases locally without posting comments or approving PRs."""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import os
import re
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import verdict

ROOT = Path(__file__).resolve().parent
VERDICT_CORPUS = ROOT / "evaluations/verdict"
CREDENTIAL_PATTERNS = (
    r"(?i)authorization\s*[:=]\s*(?:bearer\s+)?\S+",
    r"(?i)(?:(?:x-)?api[-_ ]?key|access[-_ ]?token)\s*[:=]\s*\S+",
    r"(?i)(?:token|key|sig|signature)=[^&\s]+",
)


def digest(value: Any) -> str:
    """Return a stable SHA-256 digest for JSON-compatible evaluation inputs."""
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def source_tree(root: Path, files: dict[str, str]) -> None:
    """Materialize only ordinary relative source paths, without labels or Git history."""
    for name, content in files.items():
        path = Path(name)
        if path.is_absolute() or ".." in path.parts or ".git" in path.parts:
            raise ValueError(f"invalid source path: {name}")
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)


def build_diff(before: dict[str, str], after: dict[str, str]) -> str:
    """Construct a unified diff between frozen before/after source snapshots."""
    parts = []
    for name in sorted(before.keys() | after.keys()):
        if before.get(name) == after.get(name):
            continue
        parts.append(f"diff --git a/{name} b/{name}\n")
        for line in difflib.unified_diff(
            before.get(name, "").splitlines(keepends=True),
            after.get(name, "").splitlines(keepends=True),
            fromfile=f"a/{name}" if name in before else "/dev/null",
            tofile=f"b/{name}" if name in after else "/dev/null",
        ):
            parts.append(line if line.endswith("\n") else line + "\n\\ No newline at end of file\n")
    return "".join(parts)


class FrozenGitHub:
    """Serve frozen PR metadata, comments, and review threads in memory; forbid writes."""

    def __init__(self, case: dict[str, Any]) -> None:
        self.repo = case.get("repo", "delta-io/delta-kernel-rs")
        self.number = str(case.get("pr_number", 1))
        self.case = case

    def read(self, path: str) -> Any:
        prefix = f"repos/{self.repo}/pulls/"
        if path == f"{prefix}{self.number}":
            return self.case["pr"]
        parent = self.case.get("parent_pr")
        if parent and path == f"{prefix}{parent['number']}":
            return parent
        raise ValueError(f"unexpected frozen GitHub read: {path}")

    def pages(self, path: str, *args: str) -> list[Any]:
        if path == "graphql":
            return [{
                "data": {"repository": {"pullRequest": {"reviewThreads": {
                    "nodes": self.case.get("review_threads", []),
                    "pageInfo": {"hasNextPage": False, "endCursor": None},
                }}}}
            }]
        prefix = f"repos/{self.repo}/"
        mapping = {
            f"{prefix}issues/{self.number}/comments?per_page=100": "issue_comments",
            f"{prefix}pulls/{self.number}/reviews?per_page=100": "reviews",
            f"{prefix}pulls/{self.number}/comments?per_page=100": "review_comments",
        }
        if path in mapping:
            return [self.case.get(mapping[path], [])]
        raise ValueError(f"unexpected frozen GitHub paged read: {path}")

    def write(self, method: str, path: str, payload: dict[str, Any]) -> Any:
        raise RuntimeError(f"verdict evaluation forbids GitHub writes: {method} {path}")


@contextmanager
def _patched_env(updates: dict[str, str]):
    previous = {key: os.environ.get(key) for key in updates}
    os.environ.update(updates)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def _verdict_code_digest() -> str:
    files = (
        "verdict.py",
        "finding_publication.py",
        "inline_review.py",
        "markdown_utils.py",
        "review_events.py",
        "review_history.py",
        "review_publish.py",
        "review_scope.py",
        "source_context.py",
    )
    return digest({name: (ROOT / name).read_text() for name in files})


def run_case(
    case: dict[str, Any],
    *,
    output: Path,
    model: str,
    runtime: str,
    labels: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run one frozen verdict case through real verdict.verify() and retain raw evidence."""
    output.mkdir(parents=True, exist_ok=False)
    output = output.resolve()
    diff = build_diff(case["before"], case["after"])
    (output / "input.json").write_text(json.dumps(case, indent=2) + "\n")
    (output / "diff.txt").write_text(diff)

    pr = case["pr"]
    repo = case.get("repo", "delta-io/delta-kernel-rs")
    number = str(case.get("pr_number", 1))
    head = pr["head"]["sha"]
    base = pr["base"]["sha"]
    record: dict[str, Any] = {
        "case_id": case["id"],
        "input_digest": digest(case),
        "verdict_digest": _verdict_code_digest(),
        "model": model,
        "runtime": runtime,
        "status": "failed",
        "llm_called": False,
        "outcome": None,
        "fingerprint": None,
        "withhold_body": None,
        "decisions": None,
        "problems": None,
    }
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="kernel-verdict-eval-") as directory:
        workspace = Path(directory)
        source_root = workspace / "source"
        source_root.mkdir()
        source_tree(source_root, case["after"])
        diff_path = workspace / "diff.txt"
        diff_path.write_text(diff)

        original_github = verdict.GitHub
        original_assess = verdict.assess
        original_problems = verdict.verification_problems
        llm_calls: list[dict[str, Any]] = []
        captured: dict[str, Any] = {}

        def tracked_assess(discussion: dict[str, Any], patch: str) -> Any:
            llm_calls.append({"comments": len(discussion.get("comments", []))})
            return original_assess(discussion, patch)

        def tracked_problems(comments: Any, evidence: Any, decisions: Any) -> list[str]:
            problems = original_problems(comments, evidence, decisions)
            captured["decisions"] = decisions
            captured["problems"] = problems
            return problems

        env_updates = {
            "PR_SOURCE_ROOT": str(source_root),
            "PR_DIFF_PATH": str(diff_path),
            "MODEL": model,
            "RUN_URL": "https://github.com/delta-io/delta-kernel-rs/actions/runs/0",
        }
        try:
            verdict.GitHub = lambda: FrozenGitHub(case)
            verdict.assess = tracked_assess
            verdict.verification_problems = tracked_problems
            with _patched_env(env_updates):
                outputs = verdict.verify(repo, number, head, base)
            record["llm_called"] = bool(llm_calls)
            record["decisions"] = captured.get("decisions")
            record["problems"] = captured.get("problems")
            if "fingerprint" in outputs:
                record["outcome"] = "approved"
                record["fingerprint"] = outputs["fingerprint"]
            elif "withhold_body" in outputs:
                record["outcome"] = "withheld"
                record["withhold_body"] = json.loads(outputs["withhold_body"])
            else:
                raise ValueError(f"unexpected verdict outputs: {sorted(outputs)}")
            record["seconds"] = round(time.monotonic() - started, 3)
            record["status"] = "complete"
            if labels is not None:
                record["score"] = score(labels, record)
        except Exception as error:
            record["status"] = "failed"
            record["error"] = f"{type(error).__name__}: {error}"
        finally:
            verdict.GitHub = original_github
            verdict.assess = original_assess
            verdict.verification_problems = original_problems
            record["seconds"] = round(time.monotonic() - started, 3)
            (output / "run.json").write_text(json.dumps(record, indent=2) + "\n")
    return record


MALFORMED_PROBLEM_MARKERS = (
    "missing or malformed verifier decision",
    "returned no decisions",
    "decision for an unknown entry",
)


def score(labels: dict[str, Any], run: dict[str, Any]) -> dict[str, Any]:
    """Score a completed verdict replay run against digest-bound expected labels."""
    if run["status"] != "complete":
        raise ValueError("incomplete verdict runs cannot be scored")
    if labels["case_id"] != run["case_id"]:
        raise ValueError("labels case_id does not match this run")
    if labels["input_digest"] != run["input_digest"]:
        raise ValueError("labels do not match this frozen input")
    expected_outcome = labels["expected_outcome"]
    if expected_outcome not in {"approved", "withheld"}:
        raise ValueError(f"invalid expected_outcome: {expected_outcome}")
    expected_llm = labels["expected_llm_called"]
    if not isinstance(expected_llm, bool):
        raise ValueError("expected_llm_called must be a boolean")

    body = run.get("withhold_body") or ""
    missing = [text for text in labels.get("expected_substrings", []) if text not in body]
    unexpected = [text for text in labels.get("forbidden_substrings", []) if text in body]
    problems = run.get("problems") or []
    malformed = [
        p for p in problems if any(marker in p for marker in MALFORMED_PROBLEM_MARKERS)
    ]
    decision_mismatches = []
    expected_decisions = labels.get("expected_decisions") or {}
    if expected_decisions:
        by_id: dict[str, list[str]] = {}
        for item in run.get("decisions") or []:
            if isinstance(item, dict) and isinstance(item.get("id"), str):
                by_id.setdefault(item["id"], []).append(str(item.get("status")))
        for cid, expected_status in expected_decisions.items():
            actual = by_id.get(cid, [])
            if actual != [expected_status]:
                decision_mismatches.append(f"{cid}: expected [{expected_status}], got {actual}")
    outcome_match = run["outcome"] == expected_outcome
    llm_match = run["llm_called"] == expected_llm
    passed = (
        outcome_match
        and llm_match
        and not missing
        and not unexpected
        and not malformed
        and not decision_mismatches
    )
    return {
        "case_id": run["case_id"],
        "passed": passed,
        "outcome_match": outcome_match,
        "llm_called_match": llm_match,
        "expected_outcome": expected_outcome,
        "actual_outcome": run["outcome"],
        "expected_llm_called": expected_llm,
        "actual_llm_called": run["llm_called"],
        "missing_substrings": missing,
        "unexpected_substrings": unexpected,
        "malformed_problems": malformed,
        "decision_mismatches": decision_mismatches,
        "seconds": run["seconds"],
    }


def verify_artifacts(directory: Path, secret: str) -> None:
    """Withhold an artifact bundle containing the runtime key or credential-like output."""
    if not directory.is_dir() or not any(directory.iterdir()):
        raise ValueError("No replay evidence is available for upload")
    for path in directory.rglob("*"):
        if path.is_file():
            text = path.read_text(errors="replace")
            if (secret and secret in text) or any(
                re.search(pattern, text) for pattern in CREDENTIAL_PATTERNS
            ):
                raise ValueError("Replay evidence contains credential-like output; upload withheld")


def format_summary(records: list[dict[str, Any]]) -> str:
    """Render a concise Markdown table of verdict replay outcomes for GITHUB_STEP_SUMMARY."""
    lines = [
        "## AI PR Verdict Behavioral Replay",
        "",
        "| Case | Status | Outcome | LLM called | Score | Seconds |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for rec in records:
        scored = rec.get("score")
        score_text = "-" if scored is None else ("PASS" if scored["passed"] else "FAIL")
        lines.append(
            f"| `{rec['case_id']}` | {rec['status']} | {rec.get('outcome') or '-'} | "
            f"{rec.get('llm_called')} | {score_text} | {rec.get('seconds', '-')} |"
        )
    return "\n".join(lines) + "\n"


def discover_cases(corpus: Path = VERDICT_CORPUS) -> list[str]:
    """Return sorted case names that have a frozen .input.json in the verdict corpus."""
    return sorted(p.name.removesuffix(".input.json") for p in corpus.glob("*.input.json"))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run")
    run.add_argument("case", help="Path to a .input.json file, case name in corpus, or 'all'")
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--model", required=True)
    run.add_argument("--runtime", required=True)
    run.add_argument("--check-labels", action="store_true")
    scoring = commands.add_parser("score")
    scoring.add_argument("labels", type=Path)
    scoring.add_argument("run", type=Path)
    args = parser.parse_args()

    if args.action == "score":
        result = score(
            json.loads(args.labels.read_text()),
            json.loads(args.run.read_text()),
        )
        print(json.dumps(result, indent=2))
        return 0 if result["passed"] else 1

    if args.case == "all":
        targets = [VERDICT_CORPUS / f"{name}.input.json" for name in discover_cases()]
        if not targets:
            raise ValueError("no frozen verdict cases found")
    else:
        candidate = Path(args.case)
        if not candidate.is_file():
            candidate = VERDICT_CORPUS / f"{args.case}.input.json"
        if not candidate.is_file():
            raise ValueError(f"unknown verdict evaluation case: {args.case}")
        targets = [candidate]

    records = []
    for target in targets:
        case = json.loads(target.read_text())
        labels_path = target.with_name(target.name.replace(".input.json", ".labels.json"))
        if args.check_labels:
            if not labels_path.is_file():
                raise FileNotFoundError(f"missing labels file for --check-labels: {labels_path}")
            labels = json.loads(labels_path.read_text())
        else:
            labels = None
        case_out = args.output / case["id"] if len(targets) > 1 else args.output
        records.append(
            run_case(case, output=case_out, model=args.model, runtime=args.runtime, labels=labels)
        )

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a") as summary:
            summary.write(format_summary(records))

    print(json.dumps(records if len(records) > 1 else records[0], indent=2))
    all_ok = all(
        r["status"] == "complete" and (r.get("score") is None or r["score"]["passed"])
        for r in records
    )
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
