"""Exercise diagnostic capture, concurrent recording, and PR/Check publication."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
from review_diagnostics import (
    EVENT_PATH_ENV, collect_events, format_section, initialize, load_report, record_event,
    record_history_windows, observed_spawn_bounds,
)
import review_history
import review_diagnostics
import source_context
from test_publication_workflow import _install_fake_github


class ReviewDiagnosticsTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.log = self.root / "events.jsonl"
        initialize(self.log)
        environment = patch.dict(os.environ, {EVENT_PATH_ENV: str(self.log)})
        environment.start()
        self.addCleanup(environment.stop)

    def events(self):
        return {event["code"]: event for event in collect_events(self.log)["events"]}

    def test_concurrent_processes_keep_all_events(self):
        # GIVEN: independent reviewer processes append to the same initialized log.
        module_dir = str(Path(__file__).parents[1])
        command = [sys.executable, "-c", "from review_diagnostics import record_event; "
                   "[record_event('source_error') for _ in range(40)]"]
        # WHEN: all processes record events concurrently.
        processes = [subprocess.Popen(command, env={**os.environ, "PYTHONPATH": module_dir})
                     for _ in range(6)]
        for process in processes:
            self.assertEqual(process.wait(timeout=30), 0)
        # THEN: aggregation retains every event and the file is private to the runner user.
        self.assertEqual(self.events()["source_error"]["count"], 240)
        self.assertEqual(self.log.stat().st_mode & 0o777, 0o600)

    def test_history_omissions_and_fetch_windows_are_recorded(self):
        # GIVEN: GitHub reports incomplete pages and previous review text exceeds both budgets.
        document = {"data": {"repository": {"pullRequest": {
            "comments": {"totalCount": 45, "pageInfo": {"hasPreviousPage": True}},
            "reviews": {"totalCount": 40, "pageInfo": {"hasPreviousPage": True}, "nodes": [
                {"comments": {"totalCount": 60, "pageInfo": {"hasNextPage": True}}}
            ]},
        }}}}
        # WHEN: history preparation uses the available pages and bounded prior-review text.
        record_history_windows(document, [{}] * 100)
        with patch.object(review_history, "_bot_review_entries", return_value=["x" * 8000] * 3):
            text = review_history.format_review_history({})
        # THEN: every omitted-context boundary has a count and its configured limit.
        self.assertLessEqual(len(text), 12_000)
        events = self.events()
        self.assertEqual(events["history_comments"]["observed"], 45)
        self.assertEqual(events["history_reviews"]["limit"], 30)
        self.assertEqual(events["history_review_comments"]["limit"], 50)
        self.assertEqual(events["history_inline_locations"]["limit"], 100)
        self.assertEqual(events["history_entry_chars"]["limit"], 6000)
        self.assertEqual(events["history_total_chars"]["count"], 2)

    def test_source_limits_errors_and_pagination_are_distinct(self):
        # GIVEN: source files exercise paging, blocked reads, search clipping and invalid requests.
        environment = patch.dict(os.environ, {"PR_SOURCE_ROOT": str(self.root)})
        with environment:
            (self.root / "short.rs").write_text("first\nsecond\n")
            (self.root / "wide.rs").write_text("x" * 40_001)
            (self.root / "large.rs").write_bytes(b"x" * 2_000_001)
            # WHEN: source tools encounter these limits while serving model requests.
            self.assertIn("Next line: 2", source_context.read_source_file("pr", "short.rs", 1, 1))
            self.assertIn("Error:", source_context.read_source_file("pr", "wide.rs"))
            self.assertIn("Error:", source_context.read_source_file("pr", "large.rs"))
            self.assertIn("Error:", source_context.read_source_file("pr", "SECRET-missing.rs"))
            source_context.list_source_files("pr", max_entries=1)
            source_context.search_source_code("pr", "x", path="wide.rs", max_results=1)
            source_context.search_source_code("pr", "x", path="large.rs")
            source_context.read_source_file("pr", "short.rs", line_count=1001)
            source_context.search_source_code("pr", "x" * 201)
            source_context.search_source_code("pr", "x", max_results=501)
            source_context.list_source_files("pr", max_entries=1001)
        # THEN: diagnostics identify each boundary without recording paths or source contents.
        self.assertTrue({
            "source_page_lines", "source_line_chars", "source_file_bytes", "source_missing",
            "list_entries", "search_match_chars", "search_results", "search_file_bytes",
            "source_request_lines", "search_query_chars", "search_request_results",
            "list_request_entries",
        } <= self.events().keys())
        self.assertNotIn("SECRET", self.log.read_text())
        self.assertNotIn("first", self.log.read_text())

    def test_search_budgets_and_response_shortening_are_recorded(self):
        # GIVEN: small test budgets make a search stop before covering its source tree.
        (self.root / "a.rs").write_text("match\n")
        (self.root / "b.rs").write_text("match\n")
        with patch.dict(os.environ, {"PR_SOURCE_ROOT": str(self.root)}):
            # WHEN: the file and byte scan budgets, then the response budget, are reached.
            with patch.object(source_context, "_MAX_SCANNED_FILES", 1):
                source_context.search_source_code("pr", "match")
            with patch.object(source_context, "_MAX_SCANNED_BYTES", 1):
                source_context.search_source_code("pr", "match")
            with patch.object(source_context, "_MAX_OUTPUT_CHARS", 5):
                source_context.list_source_files("pr")
        # THEN: each independent limit is represented in the run report.
        self.assertTrue({"search_scan_files", "search_scan_bytes", "source_output_chars"}
                        <= self.events().keys())

    def test_missing_and_malformed_diagnostics_never_claim_a_clean_run(self):
        # GIVEN: a missing report or a corrupt event containing arbitrary private text.
        self.log.write_text('{"code":"SECRET-token-should-not-appear"}\n')
        # WHEN: aggregation and loading encounter that data.
        reports = (collect_events(self.log), load_report(self.root / "missing.json"))
        # THEN: rendered output reports unavailable diagnostics and never echoes private text.
        for report in reports:
            with self.subTest(report=report):
                text = format_section(report, "https://github.com/example/project/actions/runs/1")
                self.assertIn("unavailable or malformed", text)
                self.assertNotIn("No limits or exceptions", text)
                self.assertNotIn("SECRET", text)

    def test_empty_log_is_reported_without_promising_complete_observation(self):
        text = format_section(
            collect_events(self.log), "https://github.com/example/project/actions/runs/1"
        )
        self.assertIn("No limits or exceptions were recorded", text)
        self.assertIn("Provider-internal retries", text)

    def test_different_page_sizes_aggregate_without_dropping_occurrences(self):
        # GIVEN: source requests reach many different caller-selected page sizes.
        for limit in range(1, 1001):
            record_event("source_page_lines", limit=limit, observed=2000)
        # WHEN: the report groups events by their checked-in category.
        report = collect_events(self.log)
        text = format_section(report, "https://github.com/example/project/actions/runs/1")
        # THEN: one row preserves the count and limit range; the artifact keeps all raw events.
        self.assertEqual(len(report["events"]), 1)
        self.assertEqual(report["events"][0]["count"], 1000)
        self.assertIn("limits 1 to 1,000", text)
        self.assertEqual(len(self.log.read_text().splitlines()), 1000)

    def test_recording_failure_does_not_abort_the_review_or_claim_clean_diagnostics(self):
        # GIVEN: the event log cannot accept a write.
        with patch.object(review_diagnostics.os, "write", side_effect=OSError("PRIVATE")):
            # WHEN: a tool records a limit hit.
            with self.assertWarnsRegex(RuntimeWarning, "could not be recorded"):
                record_event("source_error")
        # THEN: the caller can continue, but the run report exposes the recording gap.
        self.assertIn("diagnostics_unavailable", self.events())
        self.assertNotIn("PRIVATE", json.dumps(collect_events(self.log)))

    def test_dispatch_observer_preserves_decisions_state_updates_and_turn_reset(self):
        # GIVEN: Omnigent supplies its existing guard with a per-turn reset callback.
        decisions = iter([{"result": "ALLOW", "state_updates": [{"value": 1}]},
                          {"result": "DENY", "state_updates": [{"value": 1}]}])
        resets = []

        def evaluate(event):
            return next(decisions)

        evaluate.reset_turn = lambda: resets.append(True)
        module = SimpleNamespace(spawn_bounds=lambda **arguments: evaluate)
        with patch.dict(sys.modules, {"omnigent.policies.builtins.orchestration": module}):
            observer = observed_spawn_bounds(max_dispatches_per_turn=6, dispatch_tools=["send"])
        # WHEN: allowed and denied dispatches flow through the observer and a turn resets.
        allowed, denied = observer({}), observer({})
        observer.reset_turn()
        # THEN: the guard's behavior is retained while only the denial is recorded.
        self.assertEqual(allowed, {"result": "ALLOW", "state_updates": [{"value": 1}]})
        self.assertEqual(denied, {"result": "DENY", "state_updates": [{"value": 1}]})
        self.assertEqual(resets, [True])
        self.assertEqual(self.events()["review_dispatch_limit"]["count"], 1)

    def test_character_pagination_and_unexpected_tool_exceptions_are_recorded(self):
        # GIVEN: a response cannot fit every requested line, and another read fails unexpectedly.
        (self.root / "lines.rs").write_text("a" * 30 + "\n" + "b" * 30 + "\n")
        with patch.dict(os.environ, {"PR_SOURCE_ROOT": str(self.root)}):
            # WHEN: the reader paginates at its character budget or propagates an exception.
            with patch.object(source_context, "_MAX_OUTPUT_CHARS", 55):
                page = source_context.read_source_file("pr", "lines.rs")
            with patch.object(source_context, "_read_text", side_effect=RuntimeError("PRIVATE")):
                with self.assertRaises(RuntimeError):
                    source_context.read_source_file("pr", "lines.rs")
        # THEN: the cursor and exception behavior survive, and both events omit private details.
        self.assertIn("Next line: 2", page)
        self.assertEqual(self.events()["source_page_chars"]["count"], 1)
        self.assertEqual(self.events()["source_error"]["count"], 1)
        self.assertNotIn("PRIVATE", self.log.read_text())


class DiagnosticsWorkflowTest(unittest.TestCase):
    def setUp(self):
        self.repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((self.repository / ".github/workflows/ai-review.yml").read_text())
        self.steps = {step["name"]: step for step in workflow["jobs"]["review"]["steps"]}
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.log = self.root / "events.jsonl"
        initialize(self.log)
        self.state = _install_fake_github(self.root)
        (self.root / "python3").symlink_to(sys.executable)
        self.env = {
            **os.environ, EVENT_PATH_ENV: str(self.log),
            "PATH": f"{self.root}:{os.environ['PATH']}",
            "FAKE_STATE": str(self.state), "HEAD_SHA": "a" * 40, "PR_NUMBER": "1",
            "REPO": "example/project",
            "RUN_URL": "https://github.com/example/project/actions/runs/1",
            "BOT_TOKEN": "", "GH_TOKEN": "test-token", "REVIEW_READY": "false",
            "JOB_CANCELLED": "false", "CONTEXT_OUTCOME": "success", "REVIEW_OUTCOME": "success",
            "VALIDATION_OUTCOME": "success", "REVIEW_STATUS": "0", "JOB_STATUS": "success",
            "PUBLICATION_OUTCOME": "skipped",
        }

    def run_step(self, name, **env):
        result = subprocess.run(
            ["bash", "-c", self.steps[name]["run"].replace("/tmp/", f"{self.root}/")],
            cwd=self.repository, env={**self.env, **env}, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_successful_review_carries_limit_hits_into_the_main_comment_and_check(self):
        # GIVEN: an otherwise successful review encountered a source-file limit.
        with patch.dict(os.environ, {EVENT_PATH_ENV: str(self.log)}):
            record_event("source_file_bytes", observed=2_000_001, limit=2_000_000)
        (self.root / "review_output.txt").write_text("## Summary\nNo blocking issues.\n")
        (self.root / "inline_findings.json").write_text("[]")
        for name in ("pr_diff.txt", "github_pr_diff.txt"):
            (self.root / name).write_text("")
        (self.root / "trusted_bot_logins.json").write_text('["github-actions"]')
        # WHEN: the actual workflow collects diagnostics and publishes the completed review.
        self.run_step("Collect review diagnostics")
        self.run_step("Publish review findings and summary")
        self.run_step("Finalize review diagnostics", PUBLICATION_OUTCOME="success")
        self.run_step("Publish non-blocking PR check", REVIEW_READY="true")
        # THEN: the successful main comment and neutral check expose the encountered limit.
        rows = json.loads(self.state.read_text())
        main = next(row["body"] for row in rows if "body" in row)
        check = next(row["output"]["summary"] for row in rows if "output" in row)
        for text in (main, check):
            self.assertIn("Limits and exceptions", text)
            self.assertIn("source-file read was rejected", text)
            self.assertIn("2,000,000", text)
            self.assertNotIn("No limits or exceptions were recorded", text)

    def test_failed_run_and_publication_exception_remain_visible_without_model_output(self):
        # GIVEN: the run failed and publication did not produce a usable record.
        # WHEN: always-run collection and status publication handle those failures.
        self.run_step("Collect review diagnostics", REVIEW_STATUS="17",
                      VALIDATION_OUTCOME="failure")
        self.run_step("Finalize review diagnostics", PUBLICATION_OUTCOME="failure")
        self.run_step("Publish non-blocking PR check")
        # THEN: the unavailable-review comment and Check contain both failure categories.
        rows = json.loads(self.state.read_text())
        for row in rows:
            text = row.get("body") or row["output"]["summary"]
            self.assertIn("Limits and exceptions", text)
            self.assertIn("model/reviewer run failed", text)
            self.assertIn("output failed validation", text)
            self.assertIn("publication encountered an error", text)

    def test_publication_length_failure_is_reported_without_echoing_model_output(self):
        # GIVEN: marked model output exceeds the publication cap.
        marker = "1" * 32
        validation = self.steps["Validate review output"]["run"].rsplit(
            "python3 - <<'PYEOF'\n", 1
        )[1].split("\nPYEOF", 1)[0]
        (self.root / "review_raw_output.txt").write_text(
            f"<!-- AI_REVIEW_START_{marker} -->\n" + "PRIVATE" * 10_001
            + f"\n<!-- AI_REVIEW_END_{marker} -->"
        )
        # WHEN: actual output validation rejects it and the workflow publishes failure details.
        rejected = subprocess.run(
            [sys.executable, "-c", validation.replace("/tmp/", f"{self.root}/")],
            cwd=self.repository, env={**self.env, "REVIEW_MARKER": marker},
            capture_output=True, text=True,
        )
        self.assertNotEqual(rejected.returncode, 0)
        self.run_step("Collect review diagnostics", VALIDATION_OUTCOME="failure")
        self.run_step("Publish non-blocking PR check")
        # THEN: the PR comment and Check name the limit without publishing the model's raw text.
        for row in json.loads(self.state.read_text()):
            text = row.get("body") or row["output"]["summary"]
            self.assertIn("publication character limit", text)
            self.assertIn("60,000", text)
            self.assertNotIn("PRIVATE", text)


if __name__ == "__main__":
    unittest.main()
