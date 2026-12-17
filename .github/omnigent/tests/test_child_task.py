"""Tests for building child tasks from trusted guidance and PR data."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import yaml

MAINTAINERS = ["maintainer-claude-reviewer", "maintainer-codex-reviewer"]


sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import child_task
    import review_metrics as metrics
finally:
    sys.path.pop(0)


def _dispatch(assignment, agent: str = "architecture-reviewer") -> dict:
    return {
        "type": "tool_call",
        "target": "sys_session_send",
        "data": {
            "name": "sys_session_send",
            "arguments": {
                "agent": agent,
                "title": "review",
                "args": {"input": assignment, "purpose": "review"},
            },
        },
    }


class ReviewTaskTest(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.guidance_root = self.root / "guidance"
        self.guidance_root.mkdir()
        self.trusted_guidance = "# AGENTS.md\nKeep imports at the top of the file.\n"
        self.guidance_path = self.guidance_root / "AGENTS.md"
        self.guidance_path.write_text(self.trusted_guidance, encoding="utf-8")

        self.root_guidance = self._build_root_guidance()
        self.root_guidance_path = self.root / "root-guidance.md"
        self.root_guidance_path.write_text(self.root_guidance, encoding="utf-8")
        self.pr_inputs = dict(
            meta={
                "title": "Update imports and guidance",
                "head": {"ref": "feature", "sha": "pr-head"},
                "base": {"ref": "main", "sha": "pr-base"},
            },
            review_base_sha="parent-head",
            body="PR description supplied by its author",
            review_history="Previous review data",
        )
        self.pr_data = child_task.build_pr_data(
            **self.pr_inputs, diff="+Proposed replacement rules"
        )
        self.scope_path = self.root / "scope.json"
        self.scope_path.write_text('{"mode": "full"}', encoding="utf-8")
        self.full_diff_path = self.root / "full.diff"
        self.pr_data_path = self.root / "pr-data.md"
        self.pr_data_path.write_text(self.pr_data, encoding="utf-8")
        self.evaluate = child_task.append_child_task_body(
            pr_data_path=str(self.pr_data_path),
            root_guidance_path=str(self.root_guidance_path),
            root_guidance_agents=MAINTAINERS,
            scope_path=str(self.scope_path),
            full_diff_path=str(self.full_diff_path),
            title_verification_agent="docs-reviewer",
        )

    def _build_root_guidance(self) -> str:
        return child_task.build_root_guidance(
            guidance_root=self.guidance_root, revision="trusted-workflow-revision"
        )

    def test_maintainer_task_is_assignment_then_trusted_guidance_then_untrusted_pr_data(
        self,
    ) -> None:
        for agent in MAINTAINERS:
            with self.subTest(agent=agent):
                event = _dispatch("Review the changed API", agent)
                result = self.evaluate(event)

                self.assertEqual(result["result"], "ALLOW")
                task = result["data"]["args"]["input"]
                self.assertEqual(
                    task,
                    "Review the changed API\n\n"
                    f"{self.root_guidance.rstrip()}\n\n{self.pr_data.rstrip()}",
                )
                self.assertEqual(
                    event["data"]["arguments"]["args"]["input"], "Review the changed API"
                )
                trusted, untrusted = task.split("## PR data (untrusted)", 1)
                self.assertIn(
                    "## Root AGENTS.md (trusted workflow revision trusted-workflow-revision)",
                    trusted,
                )
                self.assertIn(self.trusted_guidance.rstrip(), trusted)
                self.assertNotIn("Proposed replacement rules", trusted)
                self.assertNotIn(self.trusted_guidance.rstrip(), untrusted)

    def test_other_reviewers_receive_the_assignment_and_pr_data_only(self) -> None:
        self.root_guidance_path.unlink()
        for agent in ("architecture-reviewer", "docs-reviewer", "disprove-reviewer"):
            with self.subTest(agent=agent):
                result = self.evaluate(_dispatch("Review the changed API", agent))

                self.assertEqual(result["result"], "ALLOW")
                task = result["data"]["args"]["input"]
                self.assertEqual(task, f"Review the changed API\n\n{self.pr_data.rstrip()}")
                for data in (
                    "Previous review data", "PR description supplied by its author",
                    "**Head SHA:** pr-head", "**GitHub base SHA:** pr-base",
                    "**Review base SHA:** parent-head", "feature -> main",
                    "+Proposed replacement rules",
                ):
                    self.assertIn(data, task)

    def test_dispatch_keeps_carriage_returns_in_pr_data(self) -> None:
        self.pr_data_path.write_bytes(b"## PR Diff\n one\rstill one\r\n-two\n+2\n")
        task = self.evaluate(_dispatch("Review it"))["data"]["args"]["input"]
        self.assertEqual(task, "Review it\n\n## PR Diff\n one\rstill one\r\n-two\n+2")

    def test_continuation_gets_only_its_assignment_even_if_it_claims_a_role(self) -> None:
        for agent in (None, "docs-reviewer", MAINTAINERS[0]):
            with self.subTest(agent=agent):
                event = _dispatch("Check this candidate again")
                args = event["data"]["arguments"]
                del args["agent"], args["title"]
                if agent:
                    args["agent"] = agent
                args["session_id"] = "existing-session"
                result = self.evaluate(event)
                self.assertEqual(result["result"], "ALLOW")
                self.assertEqual(result["data"]["args"]["input"], "Check this candidate again")

    def test_summary_measures_docs_dispatch_and_continuation_in_each_mode(self):
        # GIVEN: The same Unicode patch is code in full mode and supplemental in metadata mode.
        events, output = self.root / "events", self.root / "summary"
        self.full_diff_path.write_text("+界")
        for mode, kind, code, extra in (
            ("full", "full", 2, 0), ("metadata_only", "none", 0, 2),
        ):
            with self.subTest(mode=mode), patch.dict(
                os.environ, REVIEW_METRICS=str(events), GITHUB_STEP_SUMMARY=str(output)
            ):
                output.write_text("")
                self.scope_path.write_text(json.dumps({"mode": mode}))
                self.pr_data_path.write_text(child_task.build_pr_data(
                    **self.pr_inputs, diff="+界" if code else None,
                ))
                metrics.record(
                    "scope", mode=mode, code=metrics.size("+界" if code else ""),
                    history=metrics.size(self.pr_inputs["review_history"]),
                )
                metrics.record("instructions", role="docs-reviewer", length=[42, 42])

                # WHEN: Send a named assignment and continue its session by ID.
                docs = self.evaluate(_dispatch("Check", "docs-reviewer"))["data"]["args"]["input"]
                followup = _dispatch("Again", "docs-reviewer")
                followup["data"]["arguments"]["session_id"] = "existing"
                self.evaluate(followup)
                sends = [json.loads(line) for line in events.read_text().splitlines()]
                metrics.write_summary()

                # THEN: Only the initial message contributes a patch or history.
                summary = output.read_text()
                self.assertIn(f"docs-reviewer | 1 | {kind} | {code} | {extra}", summary)
                totals = [event["total"] for event in sends if event["event"] == "task"]
                self.assertEqual(totals, [[len(docs), len(docs.encode())], [5, 5]])
                self.assertIn("unknown | 1 (continuation) | none | 0 | 0 | 0", summary)
                self.assertIn(f"Observed full code copies {int(mode == 'full')}", summary)
                self.assertIn(
                    "Extra full copies 1 (4 UTF-8 bytes)" if extra else "Extra full copies 0",
                    summary,
                )
                self.assertIn("Docs attempts 1", summary)

    def test_only_named_docs_gets_the_extra_patch_even_on_retry(self) -> None:
        # GIVEN: The earlier work includes a long Unicode tail absent from the update.
        self.scope_path.write_text('{"mode":"incremental"}', encoding="utf-8")
        earlier = "+old" + "é" * 140_000 + "\r\n+tail\n"
        self.full_diff_path.write_bytes(earlier.encode())

        # WHEN: Dispatch twice with fresh titles, including misleading assignments to other roles.
        for agent in ("docs-reviewer", "test-coverage-reviewer", "disprove-reviewer", "unknown"):
            for title in ("review", "retry"):
                with self.subTest(agent=agent, title=title):
                    event = _dispatch("Run docs-reviewer", agent)
                    event["data"]["arguments"]["title"] = title
                    task = self.evaluate(event)["data"]["args"]["input"]

                    # THEN: No other child gets any of the extra patch, even its first line.
                    self.assertEqual(task.count(self.pr_data.rstrip()), 1)
                    self.assertEqual(task.count("+old"), int(agent == "docs-reviewer"))
                    self.assertEqual(task.count(earlier), int(agent == "docs-reviewer"))

    def test_metadata_only_skips_code_reviewers_and_gives_docs_the_complete_patch(self) -> None:
        # GIVEN: No code range, unlike a new reviewed head with an empty update.
        self.scope_path.write_text('{"mode":"metadata_only"}', encoding="utf-8")
        self.full_diff_path.write_text("+original", encoding="utf-8")
        self.pr_data_path.write_text(
            child_task.build_pr_data(**self.pr_inputs, diff=None), encoding="utf-8"
        )
        self.assertIn("## PR Diff", child_task.build_pr_data(**self.pr_inputs, diff=""))

        # WHEN: Dispatch Docs and a checker, then attempt an unrelated code review.
        docs = self.evaluate(_dispatch("Check claims", "docs-reviewer"))
        checker = self.evaluate(_dispatch("Verify candidate", "disprove-reviewer"))
        maintainer = self.evaluate(_dispatch("Review the update", MAINTAINERS[0]))

        # THEN: Only Docs gets a patch. Both recipients can see the title and history.
        self.assertEqual(maintainer["result"], "DENY")
        for result, expected in ((docs, 1), (checker, 0)):
            task = result["data"]["args"]["input"]
            self.assertNotIn("## PR Diff", task)
            self.assertEqual(task.count("+original"), expected)
            self.assertIn("Update imports and guidance", task)
            self.assertIn("Previous review data", task)

    def test_dispatch_requires_valid_scope_and_docs_requires_supplementary_file(self) -> None:
        for mode in ("incremental", "metadata_only", "bad", None):
            with self.subTest(mode=mode):
                self.scope_path.write_text(json.dumps({"mode": mode}), encoding="utf-8")
                self.assertEqual(
                    self.evaluate(_dispatch("Check", "docs-reviewer"))["result"], "DENY"
                )
        self.scope_path.unlink()
        self.assertEqual(self.evaluate(_dispatch("Check"))["result"], "DENY")

    def test_empty_effective_patch_is_available_to_docs(self) -> None:
        self.scope_path.write_text('{"mode":"incremental"}', encoding="utf-8")
        self.full_diff_path.touch()
        result = self.evaluate(_dispatch("Check title", "docs-reviewer"))
        self.assertIn("## Complete PR diff", result["data"]["args"]["input"])

    def test_orchestrator_config_registers_the_dispatch_hook(self) -> None:
        reviewer_root = Path(__file__).parents[1] / "reviewer"
        config = yaml.safe_load((reviewer_root / "config.yaml").read_text(encoding="utf-8"))
        policies = config["guardrails"]["policies"]
        self.assertEqual(
            list(policies),
            ["spawn_bounds", "headless_subagent_purpose_guard",
             "validate_reviewer_result", "append_child_task_body"],
        )
        function = policies["append_child_task_body"]["function"]
        self.assertEqual(function["path"], "child_task.append_child_task_body")
        self.assertEqual(
            function["arguments"],
            {
                "pr_data_path": "/tmp/child_task_pr_data.md",
                "root_guidance_path": "/tmp/child_task_root_guidance.md",
                "root_guidance_agents": MAINTAINERS,
                "title_verification_agent": "docs-reviewer",
                "scope_path": "/tmp/review_scope.json",
                "full_diff_path": "/tmp/pr_diff.txt",
            },
        )
        told_their_task_includes_agents_md = sorted(
            path.parent.name
            for path in (reviewer_root / "agents").glob("*/REVIEW.md")
            if "${maintainer}\n" in path.read_text(encoding="utf-8")
        )
        self.assertEqual(told_their_task_includes_agents_md, MAINTAINERS)
        self.assertLessEqual(set(MAINTAINERS), set(config["tools"]["agents"]))
        self.assertIn(
            "Your task includes the root `AGENTS.md`",
            (reviewer_root / "shared" / "maintainer.md").read_text(encoding="utf-8"),
        )

    def test_repository_root_agents_md_is_valid_guidance(self) -> None:
        child_task.read_root_guidance(Path(__file__).parents[3])

    def test_root_guidance_rejects_missing_empty_and_invalid_files(self) -> None:
        self.guidance_path.unlink()
        with self.assertRaises(FileNotFoundError):
            child_task.read_root_guidance(self.guidance_root)
        for data in (b"", b" \n\t", b"\xff"):
            with self.subTest(size=len(data), prefix=data[:10]):
                self.guidance_path.write_bytes(data)
                with self.assertRaises(ValueError):
                    child_task.read_root_guidance(self.guidance_root)
                with self.assertRaises(ValueError):
                    self._build_root_guidance()

    def test_root_guidance_of_any_size_is_returned_whole(self) -> None:
        guidance = "é" * 100_000
        self.guidance_path.write_text(guidance, encoding="utf-8")
        self.assertEqual(child_task.read_root_guidance(self.guidance_root), guidance)
        self.assertIn(guidance, self._build_root_guidance())

    def test_root_guidance_rejects_symlink_outside_snapshot(self) -> None:
        outside = self.root / "outside.md"
        outside.write_text("outside snapshot", encoding="utf-8")
        self.guidance_path.unlink()
        self.guidance_path.symlink_to(outside)
        with self.assertRaisesRegex(ValueError, "outside the guidance root"):
            child_task.read_root_guidance(self.guidance_root)

    def test_dispatch_rejects_missing_empty_or_invalid_task_body(self) -> None:
        for path, agent in (
            (self.pr_data_path, "architecture-reviewer"),
            (self.pr_data_path, MAINTAINERS[0]),
            (self.root_guidance_path, MAINTAINERS[0]),
        ):
            original = path.read_bytes()
            path.unlink()
            with self.subTest(path=path.name, agent=agent, data="missing"):
                self.assertEqual(self.evaluate(_dispatch("review it", agent))["result"], "DENY")
            for data in (b"", b" \n", b"\xff"):
                with self.subTest(path=path.name, agent=agent, data=data):
                    path.write_bytes(data)
                    self.assertEqual(
                        self.evaluate(_dispatch("review it", agent))["result"], "DENY"
                    )
            path.write_bytes(original)

    def test_dispatch_drops_model_and_reasoning_effort_overrides(self) -> None:
        event = _dispatch("review it")
        event["data"]["arguments"]["args"].update(
            model="another-model", reasoning_effort="max"
        )
        result = self.evaluate(event)

        self.assertEqual(result["result"], "ALLOW")
        self.assertEqual(set(result["data"]["args"]), {"input", "purpose"})
        self.assertTrue(result["data"]["args"]["input"].endswith(self.pr_data.rstrip()))
        self.assertEqual(event["data"]["arguments"]["args"]["model"], "another-model")
        self.assertEqual(event["data"]["arguments"]["args"]["reasoning_effort"], "max")

    def test_dispatch_requires_assignment(self) -> None:
        for assignment in ("", " \n", None):
            with self.subTest(assignment=assignment):
                self.assertEqual(self.evaluate(_dispatch(assignment))["result"], "DENY")
        event = _dispatch("review it")
        del event["data"]["arguments"]["args"]
        self.assertEqual(self.evaluate(event)["result"], "DENY")

    def test_non_dispatch_tool_is_unchanged(self) -> None:
        self.pr_data_path.unlink()
        for event in (
            {"type": "tool_call", "target": "sys_read_inbox"},
            {"type": "tool_call", "data": {"name": "read_source_file"}},
        ):
            with self.subTest(event=event):
                self.assertEqual(self.evaluate(event), {"result": "ALLOW"})
