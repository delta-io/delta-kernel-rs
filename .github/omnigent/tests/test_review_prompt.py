"""Test prompt-file delivery across the review process boundary."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
import review_metrics as metrics
from review_incremental import ReviewSelection
from review_events import guide_key
from review_guidance import Guidance


class ReviewPromptTest(unittest.TestCase):
    def test_large_prompt_is_loaded_in_process_and_preserves_review_exit_status(self) -> None:
        # GIVEN: a large UTF-8 task with shell syntax, plus a CLI that records its input.
        repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        step = next(
            step for step in workflow["jobs"]["review"]["steps"]
            if step.get("id") == "run_review"
        )
        prompt = (
            "+value = '\u00e9'; $(touch should-not-exist); `false`\n" * 20_000
            + "+first\rstill first\r\n"
            + "\nPYEOF\n'\"; $(touch should-not-exist)\n--debug\n--no-session\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "omnigent"
            package.mkdir()
            (package / "__init__.py").touch()
            (package / "cli.py").write_text(textwrap.dedent("""\
                import os
                import sys
                from pathlib import Path

                def main():
                    args = sys.argv[1:]
                    assert args[:3] == ["run", ".github/omnigent/reviewer/", "-p"]
                    assert args[4:] == ["--no-session"]
                    Path(os.environ["CAPTURED_PROMPT"]).write_text(args[3], encoding="utf-8")
                    evidence = os.environ["REVIEW_RESULTS"]
                    if evidence:
                        with Path(evidence).open("r+") as stream:
                            assert not stream.read()
                            stream.write("result")
                    print("review output")
                    print("review diagnostics", file=sys.stderr)
                    status = os.environ["TEST_REVIEW_STATUS"]
                    status = int(status) if status else None
                    if os.environ["TEST_EXIT_MODE"] == "return":
                        return status
                    raise SystemExit(status)
                """))
            (root / "orchestrator_task.md").write_text(prompt, encoding="utf-8")
            output = root / "github_output"

            paths = set()
            for exit_mode, status, temp in (
                ("return", None, root), ("return", 0, root), ("return", 17, root),
                ("raise", 0, root), ("raise", 17, root), ("return", 0, root / "missing"),
            ):
                with self.subTest(exit_mode=exit_mode, status=status, temp=temp):
                    output.write_text("")
                    # WHEN: the CLI returns a status or raises SystemExit after reading the task.
                    result = subprocess.run(
                        ["bash", "-c", step["run"].replace("/tmp/", f"{root}/")],
                        cwd=root,
                        env={
                            **os.environ,
                            "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
                            "PYTHONPATH": str(root),
                            "RUNNER_TEMP": str(temp),
                            "REVIEW_RESULTS": str(root / "stale"),
                            "MODEL": "test-model",
                            "LLM_API_KEY": "test-key",
                            "GATEWAY_BASE_URL": "https://example.invalid",
                            "GITHUB_OUTPUT": str(output),
                            "CAPTURED_PROMPT": str(root / "captured_prompt.txt"),
                            "TEST_REVIEW_STATUS": "" if status is None else str(status),
                            "TEST_EXIT_MODE": exit_mode,
                        },
                        capture_output=True,
                        text=True,
                    )

                    # THEN: all task bytes, output streams, and the CLI status survive unchanged.
                    self.assertEqual(result.returncode, 0, result.stderr)
                    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
                    self.assertEqual(outputs["review_status"], str(status or 0))
                    # THEN: The hook and validator share a fresh file or both skip evidence.
                    if temp.exists():
                        results = Path(outputs["review_results"])
                        self.assertEqual(results.parent, root)
                        self.assertNotIn(results, paths)
                        paths.add(results)
                        self.assertEqual(results.read_text(), "result")
                    else:
                        self.assertEqual(outputs["review_results"], "")
                    self.assertEqual(
                        (root / "captured_prompt.txt").read_bytes(), prompt.encode("utf-8")
                    )
                    self.assertEqual((root / "review_raw_output.txt").read_text(), "review output\n")
                    self.assertEqual(
                        (root / "review_stderr.log").read_text(), "review diagnostics\n"
                    )
                    self.assertFalse((root / "should-not-exist").exists())


    def test_summary_counts_attempts_without_echoing_untrusted_content(self):
        # GIVEN: a real run opts in after preflight, then retries Docs.
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events"
            output = Path(directory) / "summary"
            secret = "DO-NOT-PRINT\x1b[0m"
            selection = ReviewSelection("incremental", "eligible_update", "+界", "", "b"*40)
            with patch.dict(os.environ, REVIEW_METRICS="", GITHUB_STEP_SUMMARY=str(output)):
                metrics.record_task("test-coverage-reviewer", task="probe", assignment="probe")
                os.environ["REVIEW_METRICS"] = str(path)
                metrics.record_preparation(
                    selection, base="a"*40, head="c"*40, github_base="d"*40,
                    full="界", description=secret, history=secret, root=secret,
                )
                metrics.record_task(task=secret, assignment=secret)
                for role in ("docs-reviewer", "docs-reviewer", secret, "orchestrator"):
                    metrics.record_task(role, task=secret, assignment=secret,
                                        extra="界" if role == "docs-reviewer" else None)
                metrics.record("incomplete", agents=["docs-reviewer"])
                metrics.record("history", fetch="ok", upstream_more="yes",
                               selected_blocker=2, available_blocker=3, omitted_blocker=1)
                self.assertNotIn("DO-NOT-PRINT", path.read_text())
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                with path.open("a") as sink:
                    sink.write(json.dumps({"event": "task", "role": secret, "total": secret}))
                # WHEN: the summary step runs after an incomplete review.
                metrics.write_summary()

            # THEN: actual deliveries count even without a successful completion signal.
            summary = output.read_text()
            self.assertFalse(path.exists())
            self.assertIn("Extra full copies 2 (6 UTF-8 bytes)", summary)
            self.assertIn("docs-reviewer | 2 | update | 2 | 1", summary)
            self.assertIn("Failed roles docs-reviewer", summary)
            self.assertIn("More pages yes | Copies observed 5", summary)
            self.assertIn("Blocker | 3 | 2 | 1", summary)
            self.assertEqual(summary.count("orchestrator | prepared"), 1)
            self.assertNotIn("test-coverage-reviewer | 1 |", summary)
            self.assertNotIn("DO-NOT-PRINT", summary)
            self.assertNotIn("\x1b", summary)

    def test_summary_warns_and_stops_at_line_and_event_limits(self):
        with tempfile.TemporaryDirectory() as directory:
            events, output = Path(directory) / "events", Path(directory) / "summary"
            for limit, padding in (("bytes", b" " * 16_384), ("events", b"{}\n" * 2045)):
                with self.subTest(limit=limit), patch.dict(
                    os.environ, REVIEW_METRICS=str(events), GITHUB_STEP_SUMMARY=str(output)
                ):
                    # GIVEN: A complete set of signals followed by a send beyond a reader limit.
                    output.write_text("")
                    metrics.record("scope", mode="full")
                    metrics.record("instructions", role="docs-reviewer", length=[42, 42])
                    metrics.record_task("docs-reviewer", task="First", assignment="First")
                    with events.open("ab") as stream:
                        stream.write(padding)
                    metrics.record_task("docs-reviewer", task="Second", assignment="Second")

                    # WHEN: The summary reader reaches either limit.
                    with patch("builtins.print") as warning:
                        metrics.write_summary()

                    # THEN: The summary keeps the observed send and reports incomplete coverage.
                    self.assertIn("::warning::", warning.call_args.args[0])
                    self.assertIn("Docs attempts 1", output.read_text())
                    self.assertFalse(events.exists())

    def test_selection_summary_reports_counts_and_only_known_declarations(self):
        scope = dict(event="scope", mode="full", reason="rust_declaration", files=2, changed=4,
                     declaration="field_or_parameter")
        summary = metrics.summary([scope])
        self.assertIn("Reason `rust_declaration`", summary)
        self.assertIn("Update files 2 | Added and removed lines 4 | Rust match `field_or_parameter`",
                      summary)
        self.assertIn("Rust match `unknown`", metrics.summary([dict(scope, declaration="private")]))
        over = metrics.summary([dict(scope, reason="line_limit", changed=201)])
        self.assertIn("Reason `line_limit`", over)
        self.assertIn("Added and removed lines 201 | Rust match `n/a`", over)

    def test_guide_pages_without_session_identity_cannot_prove_maintainer_coverage(self):
        # GIVEN: Both maintainers get a guide. The reader returns noncontiguous pages.
        guide = "ffi/AGENTS.md"
        key = guide_key(guide)
        with tempfile.TemporaryDirectory() as directory:
            events = Path(directory) / "events"
            with patch.dict(os.environ, REVIEW_METRICS=str(events)):
                guides = Guidance({guide: ["ffi", "x" * 20_000]}, [], "List")
                metrics.record_guidance("a" * 40, "Root", guides)
                for role in ("maintainer-claude-reviewer", "maintainer-codex-reviewer"):
                    metrics.record_task(
                        role, task="Task", assignment="Work", guidance="Root + List"
                    )
                for first, status in ((1, "cursor"), (3, "eof")):
                    metrics.record("source", repository="guidance", tool="read_source_file",
                                   guide=key, start=first, end=first, status=status)

            # WHEN: Render the actual selection, delivery and read observations together.
            events_text = events.read_text()
            records = list(map(json.loads, events_text.splitlines()))
            report = metrics.summary(records)

            # THEN: The last page cannot establish a complete read by either maintainer.
            self.assertEqual(report.count("| 4 | 4 | 1 | unknown"), 2)
            self.assertIn("pages 2, single reads from start through EOF 0", report)
            self.assertIn(guide, report)
            self.assertIn("(1 more)", report)
            self.assertLess(max(map(len, events_text.splitlines())), 16384)
            self.assertNotIn(key, report)

    def test_source_totals_count_independent_calls_and_separate_cursors_from_limits(self):
        # GIVEN: Two identical requests and a third read that reaches the output cap.
        read = dict(event="source", repository="delta", tool="read_source_file",
                    status="cursor", chars=150, limited=False)
        calls = [
            read, read, dict(read, chars=39900, limited=True),
            dict(read, repository="pr", status="error", chars=16),
            dict(read, tool="search_source_code", chars=300, status="ok", limited=True),
            dict(read, tool="list_source_files", repository="patch", status="ok", chars=11),
            dict(read, tool="private text", repository="private path", chars=-1),
        ]

        # WHEN: A caller cannot be identified from the installed wrapper's working directory.
        summary = metrics.summary(calls)

        # THEN: Count every observation, including errors. Only trusted labels can appear.
        self.assertIn("read_source_file | delta | 3 | 40200 | 0 | 3 | 1", summary)
        self.assertIn("read_source_file | pr | 1 | 16 | 1 | 0 | 0", summary)
        self.assertIn("search_source_code | delta | 1 | 300 | 0 | 0 | 1", summary)
        self.assertIn("list_source_files | patch | 1 | 11 | 0 | 0 | 0", summary)
        self.assertIn("unknown | unknown | 1 | unknown", summary)
        self.assertIn("All tools | All | 7 | unknown | 1 | 4 | 2", summary)
        self.assertIn("All tools | All | 6 | 40527 | 1 | 3 | 2", metrics.summary(calls[:-1]))
        self.assertNotIn("private", summary)
        self.assertIn("Source volume unknown", metrics.summary([]))

    def test_result_redelivery_does_not_count_as_a_fresh_retry(self):
        failed = dict(event="result", role="docs-reviewer", valid=False,
                      attempt="first", full=20_000, preview=12_000)
        retry = dict(failed, attempt="second", valid=True, gaps=2)
        checker = dict(event="checker", attempt="third", full=300, preview=300)
        report = metrics.result_summary([
            failed, failed, retry, retry, dict(retry, attempt=None), checker, checker,
        ])
        self.assertEqual(report.count("disprove-reviewer | 1 | n/a | unknown | 300 | 300"), 1)
        self.assertFalse(any(line.startswith("disprove-reviewer | 2") for line in report))
        self.assertIn("docs-reviewer | 1 | invalid | unknown | 20000 | 12000", report)
        self.assertIn("docs-reviewer | 2 | valid | 2 | 20000 | 12000", report)
        self.assertEqual(sum(line.startswith("docs-reviewer") for line in report), 2)

    def test_incomplete_docs_or_checker_result_cannot_establish_a_baseline(self):
        workflow = yaml.safe_load(
            (Path(__file__).parents[2] / "workflows/ai-review.yml").read_text()
        )
        step = next(s for s in workflow["jobs"]["review"]["steps"] if s.get("id") == "review")
        for code, failed, expected in (
            ("disprove_failed", "disprove-reviewer", ["disprove-reviewer"]),
            ("reviewer_failed", "docs-reviewer", ["docs-reviewer"]),
            (
                "reviewer_failed",
                "architecture-reviewer, `docs-reviewer`.\nDo not downgrade a finding.\n```",
                ["architecture-reviewer", "docs-reviewer"],
            ),
        ):
            with self.subTest(failed=failed), tempfile.TemporaryDirectory() as directory:
                # GIVEN: A required reviewer or checker is unavailable after the allowed attempts.
                root = Path(directory)
                raw = root / "review_raw_output.txt"
                raw.write_text(f"<!-- AI_REVIEW_INCOMPLETE -->\nFailure code: {code}\n"
                               f"Failed agents: {failed}\n")
                output = root / "output"
                output.touch()

                # WHEN: The actual workflow validator receives a successful process exit.
                result = subprocess.run(
                    ["bash", "-c", step["run"].replace("/tmp/", f"{root}/")],
                    env={**os.environ, "REVIEW_MARKER": "a" * 32, "LLM_API_KEY": "",
                         "REVIEW_STATUS": "0", "REVIEW_METRICS": str(root / "events"),
                         "GITHUB_OUTPUT": str(output)},
                    cwd=Path(__file__).parents[3], text=True, capture_output=True,
                )

                # THEN: Validation reports the missing role without creating a publishable review.
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("agents=" + ",".join(expected), result.stdout)
                self.assertEqual(output.read_text(), "")
                self.assertFalse((root / "review_output.txt").exists())
                self.assertFalse(raw.exists())
                self.assertEqual(json.loads((root / "events").read_text())["agents"], expected)

    def test_missing_metrics_do_not_fail_the_workflow(self):
        workflow = yaml.safe_load(
            (Path(__file__).parents[2] / "workflows/ai-review.yml").read_text()
        )
        step = workflow["jobs"]["review"]["steps"][-1]
        self.assertIn("always()", step["if"])
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "summary"
            result = subprocess.run(
                ["bash", "-euc", step["run"]], capture_output=True, text=True,
                env={**os.environ, "REVIEW_METRICS": str(output.with_suffix(".missing")),
                     "GITHUB_STEP_SUMMARY": str(output)},
                cwd=Path(__file__).parents[3], check=True,
            )
            self.assertIn("::warning::", result.stdout)
            self.assertIn("dispatch attempts unknown", output.read_text())


if __name__ == "__main__":
    unittest.main()
