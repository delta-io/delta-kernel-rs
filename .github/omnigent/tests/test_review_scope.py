"""Tests for reviewing only an individual stacked PR's changes."""

from __future__ import annotations

import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from child_task import append_child_task_body, build_root_guidance
    from review_guidance import discover_guidance
finally:
    sys.path.pop(0)

REPOSITORY = "delta-io/delta-kernel-rs"
PR_URL = f"https://github.com/{REPOSITORY}/pull"
GITHUB_BASE = "a" * 40
PARENT = "b" * 40
HEAD = "c" * 40
FORK = "d" * 40
MERGE = "e" * 40
ADVANCED = "f" * 40


def _load_module():
    path = Path(__file__).parents[1] / "review_scope.py"
    spec = importlib.util.spec_from_file_location("review_scope", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.pop(0)
    return module


def _metadata(body: str = "") -> dict:
    return {
        "number": 2,
        "title": "feat: child change",
        "body": body,
        "base": {"sha": GITHUB_BASE, "ref": "main", "repo": {"full_name": REPOSITORY}},
        "head": {
            "sha": HEAD,
            "ref": "stack/child",
            "repo": {"full_name": "contributor/delta-kernel-rs"},
        },
    }


def _stack_body(parent: str | None = None, boundary: str | None = None) -> str:
    lines = ["## Stacked PR"]
    indent = ""
    if parent is not None:
        lines.append(f"- {parent}")
        indent = "  "
    current = f"{indent}- [**stack/child**]({PR_URL}/2)"
    if boundary is not None:
        current += f" [[Files changed]({PR_URL}/2/files/{boundary}..{HEAD})]"
    lines.append(current + " <- _this PR_")
    lines.append(f"{indent}  - [stack/grandchild]({PR_URL}/3)")
    return "\n".join(lines)


def _comparison(base: str, status: str = "ahead") -> dict:
    return {"status": status, "merge_base_commit": {"sha": base}}


def _dispatch_children(temp: Path):
    """Dispatch to every configured child using the fixture's task files."""
    reviewer = Path(__file__).parents[1] / "reviewer"
    config = yaml.safe_load((reviewer / "config.yaml").read_text())
    policy = config["guardrails"]["policies"]["append_child_task_body"]
    arguments = policy["function"]["arguments"]
    for key, value in arguments.items():
        if key.endswith("_path"):
            arguments[key] = str(temp / Path(value).name)
    evaluate = append_child_task_body(**arguments)
    for role in config["tools"]["agents"]:
        result = evaluate({
            "type": "tool_call",
            "data": {
                "name": "sys_session_send",
                "arguments": {
                    "agent": role,
                    "title": "Fixture",
                    "args": {"input": "Check the contract.", "purpose": "review"},
                },
            },
        })
        yield role, result


class ReviewScopeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = _load_module()
        self.responses = {
            f"repos/{REPOSITORY}/pulls/1": {"head": {"sha": PARENT}, "merged_at": None},
            f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}": _comparison(PARENT),
            f"repos/{REPOSITORY}/compare/{GITHUB_BASE}...{HEAD}": _comparison(FORK, "diverged"),
            f"repos/{REPOSITORY}/compare/{GITHUB_BASE}...{PARENT}": _comparison(FORK, "diverged"),
            f"repos/{REPOSITORY}/compare/{MERGE}...{HEAD}": _comparison(FORK, "diverged"),
        }
        self.get_json = Mock(side_effect=self.responses.__getitem__)

    def resolve(self, body: str) -> str:
        return self.module.resolve_review_base(_metadata(body), REPOSITORY, self.get_json)

    def test_description_cleanup_removes_complete_generated_navigation(self) -> None:
        link = "https://github.com/example/project/pull/1"
        header = (
            "## 🥞 Stacked PR\n"
            f"Use this [link]({link}/files) to review incremental changes.\n"
            "- [stack/parent](https://github.com/example/project/pull/2) "
            "[[Files changed](https://github.com/example/project/pull/2/files)] [MERGED]\n"
            f"  - [**stack/change**]({link}) [[Files changed]({link}/files)] ← _this PR_\n"
            "    - [stack/child](https://github.com/example/project/pull/3) "
            "[[Files changed](https://github.com/example/project/pull/3/files/abc123..def456)]\n"
            "      - stack/unpublished\n"
        )
        description = "## What changes?\n\nThe author explains the change.\n"
        cleanup = self.module.strip_stack_navigation
        cases = (
            ("← _this PR_", "incremental changes"),
            ("<- this PR", "incremental changes"),
            ("- _this PR_", "incremental changes"),
            ("_(this PR)_", "incremental changes"),
            ("- _this PR_", "this PR's incremental changes"),
        )
        for marker, incremental_text in cases:
            with self.subTest(marker=marker, incremental_text=incremental_text):
                navigation = header.replace("← _this PR_", marker).replace(
                    "review incremental changes.", f"review {incremental_text}."
                )
                self.assertEqual(cleanup(navigation + "\n---------\n" + description), description)
        crlf_body = (header + "\n---------\n" + description).replace("\n", "\r\n")
        self.assertEqual(cleanup(crlf_body), description.replace("\n", "\r\n"))
        for body in (
            "## Stacked PR\n---\n" + description,
            f"## Stacked PR\n- [stack/change]({link})\n---\n" + description,
            "## Stacked PR\n"
            f"Use this [link]({link}/files) to review incremental changes.\n---\n" + description,
            description,
            header + description,
            header + "Author explanation inside the block.\n---------\n" + description,
            "An introduction.\n" + header + "---------\n" + description,
            "```markdown\n" + header + "---------\n```\n" + description,
        ):
            with self.subTest(body=body):
                self.assertEqual(cleanup(body), body)

    def test_ordinary_pr_and_stack_root_keep_github_base_and_log_reason(self) -> None:
        for body, reason in (
            ("", "ordinary PR"),
            (_stack_body(), "stack root"),
            (_stack_body(boundary=HEAD), "stack root"),
        ):
            with self.subTest(reason=reason), self.assertLogs("review_scope", level="INFO") as logs:
                self.assertEqual(self.resolve(body), GITHUB_BASE)
                self.assertIn(reason, logs.output[0])
        self.get_json.assert_not_called()

    def test_parent_lookup_ignores_stale_malformed_and_empty_comparison_pins(self) -> None:
        for boundary in (PARENT, HEAD, "not-a-sha"):
            for pinned_head in (HEAD, FORK):
                body = _stack_body(f"[parent]({PR_URL}/1)", boundary)
                body = body.replace(f"..{HEAD}", f"..{pinned_head}")
                with self.subTest(boundary=boundary, pinned_head=pinned_head):
                    self.assertEqual(self.resolve(body), PARENT)
        self.assertEqual(self.get_json.call_args_list[0].args, (f"repos/{REPOSITORY}/pulls/1",))

    def test_parent_lookup_skips_siblings_and_uses_immediate_ancestor(self) -> None:
        body = (
            "## Stacked PR\n"
            f"- [root]({PR_URL}/4)\n"
            f"  - [parent]({PR_URL}/1)\n"
            f"    - [sibling]({PR_URL}/5)\n"
            f"    - [**renamed child**]({PR_URL}/2) <- _this PR_\n"
        )
        for listing in (body, body.replace("- ", "* ").replace("  ", "\t")):
            with self.subTest(listing=listing):
                self.assertEqual(self.resolve(listing), PARENT)

    def test_pr_targeting_parent_branch_uses_its_configured_base(self) -> None:
        self.responses[f"repos/{REPOSITORY}/pulls/1"]["head"]["sha"] = GITHUB_BASE
        self.assertEqual(self.resolve(_stack_body(f"[parent]({PR_URL}/1)")), GITHUB_BASE)
        self.get_json.assert_called_once_with(f"repos/{REPOSITORY}/pulls/1")

    def test_parent_and_child_heads_may_live_in_the_same_or_different_forks(self) -> None:
        for parent_repository in ("contributor/delta-kernel-rs", "other/delta-kernel-rs"):
            with self.subTest(parent_repository=parent_repository):
                self.responses[f"repos/{REPOSITORY}/pulls/1"]["head"].update(
                    repo={"full_name": parent_repository}, ref="stack/parent"
                )
                self.assertEqual(self.resolve(_stack_body(f"[parent]({PR_URL}/1)")), PARENT)

    def test_advanced_parent_requires_sync_when_histories_have_diverged(self) -> None:
        self.responses[f"repos/{REPOSITORY}/pulls/1"]["head"]["sha"] = ADVANCED
        self.responses[f"repos/{REPOSITORY}/compare/{ADVANCED}...{HEAD}"] = _comparison(
            PARENT, "diverged"
        )
        with self.assertRaisesRegex(ValueError, "diverged.*sync"):
            self.resolve(_stack_body(f"[parent]({PR_URL}/1)"))

    def test_child_merging_main_without_parent_stops_inflated_scope(self) -> None:
        self.responses[f"repos/{REPOSITORY}/compare/{GITHUB_BASE}...{HEAD}"] = _comparison(
            MERGE, "diverged"
        )
        with self.assertRaisesRegex(ValueError, "base-branch changes"):
            self.resolve(_stack_body(f"[parent]({PR_URL}/1)"))

    def test_squash_merged_parent_is_excluded_until_merge_result_is_inherited(self) -> None:
        self.responses[f"repos/{REPOSITORY}/pulls/1"].update(
            merged_at="2026-10-21T00:00:00Z", merge_commit_sha=MERGE
        )
        self.assertEqual(self.resolve(_stack_body(f"[parent]({PR_URL}/1)", PARENT)), PARENT)
        self.get_json.reset_mock()
        self.responses[f"repos/{REPOSITORY}/compare/{MERGE}...{HEAD}"] = _comparison(MERGE)
        self.responses[f"repos/{REPOSITORY}/compare/{MERGE}...{GITHUB_BASE}"] = _comparison(MERGE)
        self.assertEqual(self.resolve(_stack_body(f"[parent]({PR_URL}/1)", PARENT)), GITHUB_BASE)
        endpoints = [call.args[0] for call in self.get_json.call_args_list]
        self.assertNotIn(f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}", endpoints)

    def test_parent_merge_into_other_target_does_not_select_github_base(self) -> None:
        self.responses[f"repos/{REPOSITORY}/pulls/1"].update(
            merged_at="2026-10-21T00:00:00Z", merge_commit_sha=MERGE
        )
        self.responses[f"repos/{REPOSITORY}/compare/{MERGE}...{HEAD}"] = _comparison(MERGE)
        self.responses[f"repos/{REPOSITORY}/compare/{MERGE}...{GITHUB_BASE}"] = _comparison(
            FORK, "diverged"
        )
        self.assertEqual(self.resolve(_stack_body(f"[parent]({PR_URL}/1)")), PARENT)

    def test_rewritten_parent_with_only_base_branch_history_stops_review(self) -> None:
        self.responses[f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}"] = _comparison(
            FORK, "diverged"
        )
        self.responses[f"repos/{REPOSITORY}/compare/{GITHUB_BASE}...{FORK}"] = _comparison(
            FORK, "behind"
        )
        with self.assertRaisesRegex(ValueError, "diverged.*sync"):
            self.resolve(_stack_body(f"[parent]({PR_URL}/1)"))

    def test_parent_containing_child_head_stops_empty_review(self) -> None:
        self.responses[f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}"] = _comparison(
            HEAD, "behind"
        )
        with self.assertRaisesRegex(ValueError, "no child changes"):
            self.resolve(_stack_body(f"[parent]({PR_URL}/1)"))

    def test_stack_header_variants_and_horizontal_rule_are_supported(self) -> None:
        for header in ("## Stacked PR", "## Stacked PRs", "**Stacked PR**", "## 🔗 Stacked PR"):
            for rule in ("---------", "* * *", "___"):
                body = _stack_body(f"[parent]({PR_URL}/1)").replace("## Stacked PR", header)
                body += f"\n{rule}\n- [related]({PR_URL}/2)"
                with self.subTest(header=header, rule=rule):
                    self.assertEqual(self.resolve(body), PARENT)

    def test_unrelated_headings_and_fenced_examples_leave_ordinary_scope(self) -> None:
        for body in (
            "## Not a stacked PR",
            "## Stacked PR migration notes",
            f"```markdown\n{_stack_body()}\n```",
            f"~~~~markdown\n~~~\n{_stack_body()}\n~~~~",
        ):
            with self.subTest(body=body):
                self.assertEqual(self.resolve(body), GITHUB_BASE)
        self.get_json.assert_not_called()

    def test_fenced_example_does_not_override_real_stack(self) -> None:
        body = f"```markdown\n{_stack_body()}\n```\n" + _stack_body(f"[parent]({PR_URL}/1)")
        self.assertEqual(self.resolve(body), PARENT)

    def test_ambiguous_missing_and_unlinked_entries_stop_review(self) -> None:
        body = _stack_body(f"[parent]({PR_URL}/1)")
        cases = (
            (body.replace("  - [**stack/child", "- [**stack/child"), "ambiguous flat"),
            (body + "\n" + body, "multiple stack entries"),
            (body.replace(f"{PR_URL}/2)", f"{PR_URL}/20)"), "no entry"),
            (_stack_body("unlinked parent", PARENT), "no PR link"),
            ("```\n" + body, "unclosed code fence"),
        )
        for listing, message in cases:
            with self.subTest(message=message), self.assertRaisesRegex(ValueError, message):
                self.resolve(listing)
        self.get_json.assert_not_called()

    def test_resolve_review_scope_falls_back_only_when_opted_in(self) -> None:
        body = _stack_body(f"[parent]({PR_URL}/1)")
        for listing, expected in (
            (body.replace("  - [**stack/child", "- [**stack/child"), "ambiguous flat"),
            (body + "\n" + body, "multiple stack entries"),
            (body.replace(f"{PR_URL}/2)", f"{PR_URL}/20)"), "no entry"),
            (_stack_body("unlinked parent", PARENT), "no PR link"),
            ("```\n" + body, "unclosed code fence"),
        ):
            with self.subTest(expected=expected):
                with self.assertRaises(self.module.RecoverableScopeError):
                    self.module.resolve_review_scope(
                        _metadata(listing), REPOSITORY, self.get_json, fallback_to_base=False
                    )
                with self.assertLogs("review_scope", level="WARNING"):
                    scope = self.module.resolve_review_scope(
                        _metadata(listing), REPOSITORY, self.get_json, fallback_to_base=True
                    )
                self.assertEqual(scope.base_sha, GITHUB_BASE)
                self.assertIn(expected, scope.fallback_reason or "")
        self.get_json.assert_not_called()

        self.responses[f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}"] = _comparison(
            FORK, "diverged"
        )
        with self.assertLogs("review_scope", level="WARNING"):
            scope = self.module.resolve_review_scope(
                _metadata(body), REPOSITORY, self.get_json, fallback_to_base=True
            )
        self.assertEqual(scope.base_sha, GITHUB_BASE)
        self.assertIn("diverged", scope.fallback_reason or "")

        self.responses[f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}"] = _comparison(PARENT)
        self.responses[f"repos/{REPOSITORY}/compare/{GITHUB_BASE}...{HEAD}"] = _comparison(
            ADVANCED, "diverged"
        )
        with self.assertLogs("review_scope", level="WARNING"):
            scope = self.module.resolve_review_scope(
                _metadata(body), REPOSITORY, self.get_json, fallback_to_base=True
            )
        self.assertEqual(scope.base_sha, GITHUB_BASE)
        self.assertIn("base-branch changes", scope.fallback_reason or "")

    def test_resolve_review_scope_still_fails_on_hard_errors(self) -> None:
        self.responses[f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}"] = _comparison(
            HEAD, "behind"
        )
        with self.assertRaisesRegex(ValueError, "no child changes"):
            self.module.resolve_review_scope(
                _metadata(_stack_body(f"[parent]({PR_URL}/1)")),
                REPOSITORY,
                self.get_json,
                fallback_to_base=True,
            )
        bad_meta = _metadata()
        bad_meta["head"]["sha"] = "invalid"
        with self.assertRaisesRegex(ValueError, "invalid"):
            self.module.resolve_review_scope(
                bad_meta, REPOSITORY, self.get_json, fallback_to_base=True
            )
        failing_api = Mock(side_effect=subprocess.CalledProcessError(1, ["gh", "api"]))
        with self.assertRaises(subprocess.CalledProcessError):
            self.module.resolve_review_scope(
                _metadata(_stack_body(f"[parent]({PR_URL}/1)")),
                REPOSITORY,
                failing_api,
                fallback_to_base=True,
            )

    def test_repository_and_metadata_sha_guards_stop_before_api_calls(self) -> None:
        for repository, field, value in (
            ("../other/repo", "head", HEAD),
            (REPOSITORY, "head", "invalid"),
            (REPOSITORY, "base", None),
        ):
            metadata = _metadata()
            metadata[field]["sha"] = value
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "invalid"):
                self.module.resolve_review_base(metadata, repository, self.get_json)
        self.get_json.assert_not_called()

    def test_invalid_parent_and_comparison_responses_stop_review(self) -> None:
        for endpoint, response in (
            (f"repos/{REPOSITORY}/pulls/1", {"head": {"sha": "bad"}}),
            (f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}", {}),
            (f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}", _comparison("bad")),
            (f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}", _comparison(PARENT, "unknown")),
        ):
            with self.subTest(response=response):
                original = self.responses[endpoint]
                self.responses[endpoint] = response
                with self.assertRaises((ValueError, KeyError)):
                    self.resolve(_stack_body(f"[parent]({PR_URL}/1)"))
                self.responses[endpoint] = original

    def test_cli_formats_api_and_missing_field_errors(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "meta.json"
            path.write_text(json.dumps(_metadata(_stack_body(f"[parent]({PR_URL}/1)"))))
            arguments = ["review_scope.py", "--metadata", str(path), "--repository", REPOSITORY]
            for response in (
                {"side_effect": subprocess.CalledProcessError(1, ["gh", "api"])},
                {"return_value": {}},
            ):
                with self.subTest(response=response), patch.object(sys, "argv", arguments):
                    with patch.object(self.module, "_github_json", **response):
                        with self.assertRaisesRegex(SystemExit, "Cannot resolve PR review scope"):
                            self.module._main()

    def test_github_json_projections_preserve_the_required_api_fields(self) -> None:
        cases = (
            (
                f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}",
                {
                    "status": "ahead",
                    "merge_base_commit": {"sha": PARENT, "message": "parent change"},
                    "commits": [{"sha": HEAD}],
                    "files": [{"filename": "child.py", "patch": "+child_change()"}],
                },
                _comparison(PARENT),
            ),
            (
                f"repos/{REPOSITORY}/pulls/1",
                {
                    "head": {"sha": PARENT, "ref": "stack/parent"},
                    "merged_at": None,
                    "merge_commit_sha": MERGE,
                    "body": "Parent description",
                },
                {"head": {"sha": PARENT}, "merged_at": None, "merge_commit_sha": MERGE},
            ),
        )
        for endpoint, response, expected in cases:
            with self.subTest(endpoint=endpoint):
                with patch.object(
                    self.module.subprocess, "check_output", return_value=json.dumps(expected)
                ) as check_output:
                    self.assertEqual(self.module._github_json(endpoint), expected)
                command = check_output.call_args.args[0]
                self.assertEqual(command[:4], ["gh", "api", endpoint, "--jq"])
                self.assertTrue(check_output.call_args.kwargs["text"])
                projected = subprocess.check_output(
                    ["jq", command[4]], input=json.dumps(response), text=True
                )
                self.assertEqual(json.loads(projected), expected)

    def test_validated_review_reports_only_a_distinct_reviewed_range(self) -> None:
        # GIVEN: A deleted line can refer to the PR base or to the previous reviewed head.
        repo_root = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repo_root / ".github/workflows/ai-review.yml").read_text())
        validate_step = next(
            step
            for job in workflow["jobs"].values()
            for step in job["steps"]
            if step.get("name") == "Validate review output"
        )
        script = validate_step["run"].rsplit("python3 - <<'PYEOF'\n", 1)[1].split("\nPYEOF", 1)[0]
        marker = "1" * 32
        deleted = {"id": "Nit1", "path": "file.rs", "line": 1, "side": "LEFT", "body": "Claim."}
        review = {"assessment": "One deletion.", "findings": [deleted], "out_of_scope": []}
        for review_base in (GITHUB_BASE, PARENT):
            for mode, expected in (
                ("full", deleted),
                ("incremental", dict(
                    deleted, path=None, line=None, side=None, previous_location=["file.rs", 1],
                )),
            ):
                with (
                    self.subTest(review_base=review_base, mode=mode),
                    tempfile.TemporaryDirectory() as directory,
                ):
                    root = Path(directory)
                    (root / "review_raw_output.txt").write_text(
                        f"<!-- AI_REVIEW_START_{marker} -->\n{json.dumps(review)}\n"
                        f"<!-- AI_REVIEW_END_{marker} -->\n"
                    )
                    (root / "review_scope.json").write_text(json.dumps({"mode": mode}))
                    # WHEN: The workflow validates the report for an ordinary or stacked PR.
                    result = subprocess.run(
                        [sys.executable, "-c", script.replace("/tmp/", f"{root}/")],
                        cwd=repo_root,
                        env={
                            **os.environ,
                            "REVIEW_MARKER": marker,
                            "REVIEW_BASE_SHA": review_base,
                            "GITHUB_BASE_SHA": GITHUB_BASE,
                            "HEAD_SHA": HEAD,
                            "REPO": REPOSITORY,
                        },
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                    # THEN: Only stacked bases add a range. Only incremental deletions lose anchors.
                    prefix = (
                        f"Reviewed range: [`{review_base}...{HEAD}`]"
                        f"(https://github.com/{REPOSITORY}/compare/{review_base}...{HEAD}).\n\n"
                        if review_base != GITHUB_BASE
                        else ""
                    )
                    self.assertEqual(
                        json.loads((root / "review_report.json").read_text()),
                        dict(review, assessment=prefix + review["assessment"], findings=[expected]),
                    )

    def test_cli_fallback_flags_and_distinct_exit_codes(self) -> None:
        import contextlib
        import io

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            unlinked = root / "unlinked.json"
            ordinary = root / "ordinary.json"
            fallback_out = root / "fallback.txt"
            unlinked.write_text(json.dumps(_metadata(_stack_body("unlinked parent", PARENT))))
            ordinary.write_text(json.dumps(_metadata("")))

            # Recoverable without --fallback-to-base exits RECOVERABLE_EXIT_CODE (3).
            stderr = io.StringIO()
            with patch.object(
                sys, "argv", ["review_scope.py", "--metadata", str(unlinked), "--repository", REPOSITORY]
            ), contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as exc:
                self.module._main()
            self.assertEqual(exc.exception.code, self.module.RECOVERABLE_EXIT_CODE)
            self.assertIn("Couldn't isolate this PR's changes", stderr.getvalue())

            # Hard error (invalid head SHA) exits non-RECOVERABLE_EXIT_CODE.
            bad_meta = _metadata("")
            bad_meta["head"]["sha"] = "invalid"
            bad_path = root / "bad.json"
            bad_path.write_text(json.dumps(bad_meta))
            with patch.object(
                sys, "argv", ["review_scope.py", "--metadata", str(bad_path), "--repository", REPOSITORY]
            ), self.assertRaises(SystemExit) as hard_exc:
                self.module._main()
            self.assertNotEqual(hard_exc.exception.code, self.module.RECOVERABLE_EXIT_CODE)
            self.assertIn("Cannot resolve PR review scope: invalid PR head SHA", str(hard_exc.exception))

            # Recoverable with --fallback-to-base prints GitHub base and writes fallback reason.
            stdout = io.StringIO()
            with patch.object(
                sys, "argv", [
                    "review_scope.py", "--metadata", str(unlinked), "--repository", REPOSITORY,
                    "--fallback-to-base", "--fallback-output", str(fallback_out),
                ]
            ), contextlib.redirect_stdout(stdout):
                self.module._main()
            self.assertEqual(stdout.getvalue().strip(), GITHUB_BASE)
            self.assertIn("no PR link", fallback_out.read_text())

            # Ordinary PR with --fallback-output writes an empty file.
            stdout = io.StringIO()
            with patch.object(
                sys, "argv", [
                    "review_scope.py", "--metadata", str(ordinary), "--repository", REPOSITORY,
                    "--fallback-output", str(fallback_out),
                ]
            ), contextlib.redirect_stdout(stdout):
                self.module._main()
            self.assertEqual(stdout.getvalue().strip(), GITHUB_BASE)
            self.assertEqual(fallback_out.read_text(), "")

    def test_workflow_opt_in_fallback_and_validated_assessment_notice(self) -> None:
        # GIVEN: An unlinked-parent stacked PR run through context (opt-in) and validate steps.
        repo_root = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repo_root / ".github/workflows/ai-review.yml").read_text())
        context_step = next(
            step for job in workflow["jobs"].values() for step in job["steps"]
            if step.get("id") == "context"
        )
        validate_step = next(
            step for job in workflow["jobs"].values() for step in job["steps"]
            if step.get("name") == "Validate review output"
        )
        context_script = "read -r base_sha" + context_step["run"].split("read -r base_sha", 1)[1]
        validate_script = validate_step["run"].rsplit("python3 - <<'PYEOF'\n", 1)[1].split("\nPYEOF", 1)[0]

        for mode_case, has_history in (("full", False), ("incremental", True)):
            with self.subTest(mode=mode_case), tempfile.TemporaryDirectory() as directory:
                temp = Path(directory)
                guidance = temp / "guidance"
                guidance.mkdir()
                (guidance / "AGENTS.md").write_text("Test project rules.\n")
                (temp / "pr_meta.json").write_text(
                    json.dumps(_metadata(_stack_body("unlinked parent", PARENT)))
                )
                baseline = "9" * 40
                history = {"data": {"repository": {"pullRequest": {"reviews": {"nodes": [{
                    "author": {"login": "github-actions", "__typename": "Bot"},
                    "body": "<!-- ai-review-bot -->\nPrior finding.\n"
                            f"<!-- ai-review-revision base={GITHUB_BASE} head={baseline} -->",
                    "commit": {"oid": baseline}, "submittedAt": "2026-11-13T00:00:00Z",
                }]}}}}} if has_history else {}
                (temp / "pr_history.json").write_text(json.dumps(history))
                (temp / "github-output").touch()
                (temp / "python3").symlink_to(sys.executable)
                gh = temp / "gh"
                gh.write_text(
                    f"#!{sys.executable}\n"
                    "import json, sys\n"
                    "if 'Accept: application/vnd.github+json' in sys.argv:\n"
                    "    print(json.dumps(dict(status='ahead',\n"
                    f"        base_commit=dict(sha={baseline!r}),\n"
                    f"        merge_base_commit=dict(sha={baseline!r}),\n"
                    "        files=[dict(filename='kernel/src/a.rs', status='modified')],\n"
                    f"        total_commits=1, commits=[dict(sha={HEAD!r}, parents=[dict(sha={baseline!r})])])))\n"
                    "    raise SystemExit(0)\n"
                    "print('diff --git a/kernel/src/a.rs b/kernel/src/a.rs\\n"
                    "--- a/kernel/src/a.rs\\n+++ b/kernel/src/a.rs\\n@@ -1 +1 @@\\n-old\\n+new')\n"
                )
                gh.chmod(0o700)

                # WHEN: context step runs with IGNORE_STACK_SCOPE=true.
                ctx = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", context_script.replace("/tmp/", f"{temp}/")],
                    cwd=repo_root,
                    env={
                        **os.environ,
                        "PATH": f"{temp}:{os.environ['PATH']}",
                        "IGNORE_STACK_SCOPE": "true",
                        "FORCE_FULL_REVIEW": "false",
                        "GITHUB_OUTPUT": str(temp / "github-output"),
                        "GUIDANCE_SOURCE_ROOT": str(guidance),
                        "GITHUB_SHA": GITHUB_BASE,
                        "REPO": REPOSITORY,
                    },
                    capture_output=True,
                    text=True,
                )

                # THEN: fallback succeeds, warns, records fallback_reason, and adds prompt block.
                self.assertEqual(ctx.returncode, 0, ctx.stderr + ctx.stdout)
                self.assertIn("::warning::Stack scope fallback:", ctx.stdout)
                self.assertIn(f"review_base_sha={GITHUB_BASE}\n", (temp / "github-output").read_text())
                scope_json = json.loads((temp / "review_scope.json").read_text())
                self.assertEqual(scope_json["mode"], mode_case)
                self.assertIn("no PR link", scope_json["fallback_reason"])
                for task_name in ("orchestrator_task.md", "child_task_pr_data.md"):
                    task_text = (temp / task_name).read_text()
                    self.assertIn("Stack scope could not be resolved", task_text)
                    self.assertIn("mark uncertain attribution as uncertain", task_text)

                # AND WHEN: validate step runs with that review_scope.json.
                marker = "3" * 32
                raw_report = {"assessment": "Clean change.", "findings": [], "out_of_scope": []}
                (temp / "review_raw_output.txt").write_text(
                    f"<!-- AI_REVIEW_START_{marker} -->\n{json.dumps(raw_report)}\n"
                    f"<!-- AI_REVIEW_END_{marker} -->\n"
                )
                val = subprocess.run(
                    [sys.executable, "-c", validate_script.replace("/tmp/", f"{temp}/")],
                    cwd=repo_root,
                    env={
                        **os.environ,
                        "REVIEW_MARKER": marker,
                        "REVIEW_BASE_SHA": GITHUB_BASE,
                        "GITHUB_BASE_SHA": GITHUB_BASE,
                        "HEAD_SHA": HEAD,
                        "REPO": REPOSITORY,
                    },
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(val.returncode, 0, val.stderr + val.stdout)
                validated = json.loads((temp / "review_report.json").read_text())
                self.assertTrue(
                    validated["assessment"].startswith("Note: Could not scope review to stack parent")
                )
                self.assertIn(f"(review mode: {mode_case})", validated["assessment"])
                self.assertTrue(validated["assessment"].endswith("Clean change."))

        # AND: a hard failure (empty child diff) does NOT suggest /review ignore-stack under either setting.
        for ignore_flag in ("false", "true"):
            with self.subTest(hard_failure_ignore_stack=ignore_flag), tempfile.TemporaryDirectory() as directory:
                temp = Path(directory)
                (temp / "pr_meta.json").write_text(
                    json.dumps(_metadata(_stack_body(f"[parent]({PR_URL}/1)", PARENT)))
                )
                (temp / "github-output").touch()
                (temp / "python3").symlink_to(sys.executable)
                hard_responses = dict(self.responses)
                hard_responses[f"repos/{REPOSITORY}/compare/{PARENT}...{HEAD}"] = _comparison(
                    HEAD, "behind"
                )
                gh = temp / "gh"
                gh.write_text(
                    f"#!{sys.executable}\nimport json, sys\n"
                    f"print(json.dumps({hard_responses!r}[sys.argv[2]]))\n"
                )
                gh.chmod(0o700)
                hard = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", context_script.replace("/tmp/", f"{temp}/")],
                    cwd=repo_root,
                    env={
                        **os.environ,
                        "PATH": f"{temp}:{os.environ['PATH']}",
                        "IGNORE_STACK_SCOPE": ignore_flag,
                        "GITHUB_OUTPUT": str(temp / "github-output"),
                        "REPO": REPOSITORY,
                    },
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(hard.returncode, 0)
                self.assertIn(
                    "::error::Cannot select the PR review scope; see diagnostics above.",
                    hard.stdout,
                )
                self.assertNotIn("ignore-stack", hard.stdout)
                summary_txt = (temp / "check-summary.txt").read_text()
                self.assertIn("Cannot resolve PR review scope: no child changes", summary_txt)
                self.assertNotIn("ignore-stack", summary_txt)

    def test_workflow_distinguishes_empty_partial_and_failed_history(self) -> None:
        # GIVEN: Even a failed GraphQL request can return part of a trusted review.
        repo_root = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repo_root / ".github/workflows/ai-review.yml").read_text())
        script = next(
            step["run"] for job in workflow["jobs"].values() for step in job["steps"]
            if step.get("id") == "context"
        )
        fake_github = r"""
        gh() {
          echo "$2" >> "$TEST_ROOT/calls"
          case "$2" in
            */pulls/2) echo "$PR_METADATA" ;;
            graphql)
              echo "$*" > "$TEST_ROOT/query"
              echo "$HISTORY_RESPONSE"
              return "$HISTORY_STATUS" ;;
            */compare/*) echo 'diff --git a/file.py b/file.py' ;;
            *) return 1 ;;
          esac
        }
        """
        review = {
            "author": {"login": "github-actions", "__typename": "Bot"},
            "body": "<!-- ai-review-bot -->\nPrior claim.\n"
                    f"<!-- ai-review-revision base={GITHUB_BASE} head={HEAD} -->",
            "commit": {"oid": HEAD}, "submittedAt": "2026-11-13T00:00:00Z",
            "comments": {"nodes": [], "pageInfo": {"hasNextPage": True}},
        }
        for fetch, more, mode, notice in (
            ("ok", "no", "full", "No previous AI review findings were found."),
            ("ok", "yes", "metadata_only", "History may be incomplete"),
            ("failed", "unknown", "full", "Previous AI review history is unavailable."),
        ):
            with self.subTest(fetch=fetch, more=more), tempfile.TemporaryDirectory() as directory:
                temp = Path(directory)
                (temp / "python3").symlink_to(sys.executable)
                (temp / "AGENTS.md").write_text("Test project rules.\n")
                pr = {
                    "comments": {"nodes": [], "pageInfo": {"hasPreviousPage": False}},
                    "reviews": {
                        "nodes": [] if more == "no" else [review],
                        "pageInfo": {"hasPreviousPage": False},
                    },
                }
                response = {"data": {"repository": {"pullRequest": pr}}}
                # WHEN: Run the entire collection step, including the shell fetch and exit status.
                result = subprocess.run(
                    ["bash", "-c", fake_github + script.replace("/tmp/", f"{temp}/")],
                    cwd=repo_root, capture_output=True, text=True,
                    env={
                        "PATH": f"{temp}:{os.environ['PATH']}",
                        "TEST_ROOT": directory, "PR_METADATA": json.dumps(_metadata()),
                        "HISTORY_RESPONSE": json.dumps(response),
                        "HISTORY_STATUS": "1" if fetch == "failed" else "0",
                        "GITHUB_OUTPUT": str(temp / "github-output"),
                        "REVIEW_METRICS": str(temp / "events"),
                        "GUIDANCE_SOURCE_ROOT": directory, "GITHUB_SHA": GITHUB_BASE,
                        "PR_NUMBER": "2", "REPO": REPOSITORY,
                    },
                )
                # THEN: A failed fetch cannot establish a baseline. Pagination keeps fetched claims.
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"Review scope: {mode}", result.stdout)
                self.assertNotIn("/comments", (temp / "calls").read_text())
                query = (temp / "query").read_text()
                self.assertEqual(query.count("hasPreviousPage"), 2)
                self.assertIn("hasNextPage", query)
                events = (temp / "events").read_text()
                self.assertNotIn("Prior claim.", events + result.stdout)
                history = [
                    (e["fetch"], e["upstream_more"])
                    for e in map(json.loads, events.splitlines()) if e["event"] == "history"
                ]
                self.assertEqual(history, [(fetch, more)])
                self.assertEqual("::warning::" in result.stdout, more != "no")
                for path in ("orchestrator_task.md", "child_task_pr_data.md"):
                    task = (temp / path).read_text()
                    self.assertEqual("Prior claim." in task, more == "yes")
                    self.assertIn(notice, task)

    def test_workflow_diff_and_all_reviewer_prompts_use_the_resolved_scope(self) -> None:
        # GIVEN: Review ordinary and stacked PRs in all modes, with patches up to one megabyte.
        repo_root = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repo_root / ".github/workflows/ai-review.yml").read_text())
        context_step = next(
            step
            for job in workflow["jobs"].values()
            for step in job["steps"]
            if step.get("id") == "context"
        )
        # Execute the actual workflow from scope resolution through prompt generation.
        script = "read -r base_sha" + context_step["run"].split("read -r base_sha", 1)[1]
        stack = _stack_body(f"[parent]({PR_URL}/1)", PARENT)
        cases = (
            ("", GITHUB_BASE, 0, "no_baseline", False),
            ("", GITHUB_BASE, 80_000, "no_baseline", False),
            ("", GITHUB_BASE, 80_001, "no_baseline", False),
            ("", GITHUB_BASE, 1_000_000, "no_baseline", False),
            ("A" * 10_000 + "end of description", GITHUB_BASE, 1_000_000, "no_baseline", False),
            (stack + "\n---------\n" + "A" * 5000, PARENT, 0, "no_baseline", False),
            (stack, PARENT, 0, "no_baseline", False),
            (stack.replace(f"..{HEAD}", f"..{FORK}"), PARENT, 0, "no_baseline", False),
            (_stack_body("unlinked parent", PARENT), None, 0, "no_baseline", False),
            ("", GITHUB_BASE, 0, "eligible_update", False),
            (stack, PARENT, 0, "eligible_update", False),
            ("", GITHUB_BASE, 0, "eligible_update", True),
            (stack, PARENT, 0, "rust_declaration", False),
            (stack, PARENT, 0, "explicit_full", False),
            (stack, PARENT, 0, "base_changed", False),
            (stack, PARENT, 0, "unchanged_revision", True),
        )
        for body, review_base, patch_bytes, reason, large in cases:
            with self.subTest(
                review_base=review_base, patch_bytes=patch_bytes, body_chars=len(body),
                reason=reason, large=large,
            ), tempfile.TemporaryDirectory() as directory:
                mode = {
                    "eligible_update": "incremental",
                    "unchanged_revision": "metadata_only",
                }.get(reason, "full")
                temp = Path(directory)
                guidance = temp / "guidance"
                guidance.mkdir()
                (guidance / "AGENTS.md").write_text("Test project rules.\n")
                for path in (
                    "ffi/AGENTS.md", "unified-kernel/AGENTS.md",
                    "unified-kernel/native-ffi/CLAUDE.md", ".github/omnigent/AGENTS.md",
                ):
                    guide = guidance / path
                    guide.parent.mkdir(parents=True, exist_ok=True)
                    guide.write_text("Read this convention through the guidance reader.")
                body += "\n\n" + "界" * 4096 if large else ""
                (temp / "pr_meta.json").write_text(json.dumps(_metadata(body)))
                compared = reason in ("eligible_update", "rust_declaration")
                baseline = "9" * 40 if compared else HEAD
                # A lone carriage return is content within one Git line. Exercise both the
                # comparison subprocess and the full patch read through the real workflow.
                update = ("+field: crate::Type," if reason == "rust_declaration"
                          else "+Self::first_update();\r// same line\n+followup_change();")
                previous_base = GITHUB_BASE if reason == "base_changed" else review_base
                history = {"data": {"repository": {"pullRequest": {"reviews": {"nodes": [{
                    "author": {"login": "github-actions", "__typename": "Bot"},
                    "body": "<!-- ai-review-bot -->\nPrior finding.\n"
                    + ("h" * 12_000 if large else "")
                    + f"\n<!-- ai-review-revision base={previous_base} head={baseline} -->",
                    "commit": {"oid": baseline}, "submittedAt": "2026-11-13T00:00:00Z",
                }]}}}}} if reason != "no_baseline" else {}
                (temp / "pr_history.json").write_text(json.dumps(history))
                (temp / "github-output").touch()
                (temp / "python3").symlink_to(sys.executable)
                responses = json.dumps(self.responses)
                gh = temp / "gh"
                gh.write_text(
                    f"#!{sys.executable}\n"
                    "import json, os, pathlib, sys\n"
                    "root = pathlib.Path(os.environ['TEST_ROOT'])\n"
                    "with (root / 'api-calls').open('a') as calls:\n"
                    "    calls.write(sys.argv[2] + '\\n')\n"
                    "if '--method' in sys.argv:\n"
                    "    raise SystemExit(0)\n"
                    "if 'Accept: application/vnd.github+json' in sys.argv:\n"
                    "    print(json.dumps(dict(status='ahead',\n"
                    f"        base_commit=dict(sha={baseline!r}),\n"
                    f"        merge_base_commit=dict(sha={baseline!r}), files=[dict(\n"
                    "            filename='unified-kernel/native-ffi/helper.rs',\n"
                    "            status='modified')],\n"
                    "        total_commits=2, commits=[\n"
                    f"            dict(sha={ADVANCED!r}, parents=[dict(sha={baseline!r})]),\n"
                    f"            dict(sha={HEAD!r}, parents=[dict(sha={ADVANCED!r})])])))\n"
                    "    raise SystemExit(0)\n"
                    "if '-H' in sys.argv:\n"
                    "    def section(path, changes):\n"
                    "        count = changes.count('\\n') + 1\n"
                    "        return (f'diff --git a/{path} b/{path}\\n'\n"
                    "                f'--- a/{path}\\n+++ b/{path}\\n@@ -0,0 +1,{count} @@\\n{changes}')\n"
                    "    native = 'unified-kernel/native-ffi/helper.rs'\n"
                    "    diff = section('ffi/src/lib.rs', '+child_change();\\r// tail') + '\\n'\n"
                    "    diff += section(native, '+helper();')\n"
                    f"    if '/compare/{baseline}...' in sys.argv[2]:\n"
                    f"        diff = section(native, {update!r})\n"
                    f"    if {large!r}:\n"
                    "        diff += '界' * 40_000 + 'end of patch'\n"
                    f"    if '/compare/{GITHUB_BASE}...' in sys.argv[2]:\n"
                    "        diff += '\\n' + section('.github/omnigent/x', '+ancestor_change();')\n"
                    "    size = int(os.environ['TEST_PATCH_BYTES'])\n"
                    "    if size:\n"
                    "        diff += 'x' * (size - len(diff.encode()) - 1)\n"
                    "    base = sys.argv[2].split('/compare/')[1].split('...')[0]\n"
                    "    (root / base).write_text(diff + '\\n')\n"
                    "    print(diff)\n"
                    "else:\n"
                    f"    print(json.dumps(json.loads({responses!r})[sys.argv[2]]))\n"
                )
                gh.chmod(0o700)
                # WHEN: the actual workflow resolves the range and builds both reviewer tasks.
                result = subprocess.run(
                    ["bash", "-euo", "pipefail", "-c", script.replace("/tmp/", f"{temp}/")],
                    cwd=repo_root,
                    env={
                        **os.environ,
                        "PATH": f"{temp}:{os.environ['PATH']}",
                        "TEST_ROOT": str(temp),
                        "TEST_PATCH_BYTES": str(patch_bytes),
                        "REVIEW_METRICS": str(temp / "events"),
                        "FORCE_FULL_REVIEW": str(reason == "explicit_full").lower(),
                        "GITHUB_OUTPUT": str(temp / "github-output"),
                        "GUIDANCE_SOURCE_ROOT": str(guidance),
                        "GITHUB_SHA": GITHUB_BASE,
                        "REPO": REPOSITORY,
                    },
                    capture_output=True,
                    text=True,
                )
                # THEN: invalid scopes fail; valid scopes deliver their complete selected patches.
                if review_base is None:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("::error::Cannot select", result.stdout)
                    self.assertIn("opt in with /review ignore-stack", result.stdout)
                    summary_text = (temp / "check-summary.txt").read_text()
                    self.assertIn("Couldn't isolate this PR's changes", summary_text)
                    self.assertIn("no PR link", summary_text)
                    self.assertIn("/review ignore-stack", summary_text)
                    self.assertIn(f"head_sha={HEAD}", (temp / "github-output").read_text())
                    self.assertFalse((temp / "api-calls").exists())
                    self.assertFalse((temp / "orchestrator_task.md").exists())
                    check_step = next(
                        step
                        for job in workflow["jobs"].values()
                        for step in job["steps"]
                        if step.get("name") == "Publish non-blocking PR check"
                    )
                    self.assertIn("steps.context.outputs.head_sha != ''", check_step["if"])
                    check = subprocess.run(
                        [
                            "bash",
                            "-euo",
                            "pipefail",
                            "-c",
                            check_step["run"].replace("/tmp/", f"{temp}/"),
                        ],
                        cwd=repo_root,
                        env={
                            **os.environ,
                            "PATH": f"{temp}:{os.environ['PATH']}",
                            "TEST_ROOT": str(temp),
                            "BOT_TOKEN": "",
                            "REVIEW_READY": "false",
                            "JOB_CANCELLED": "false",
                            "HEAD_SHA": HEAD,
                            "PR_NUMBER": "2",
                            "REPO": REPOSITORY,
                            "RUN_URL": f"https://github.com/{REPOSITORY}/actions/runs/1",
                        },
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(check.returncode, 0, check.stderr)
                    payload = json.loads((temp / "check-run.json").read_text())
                    self.assertEqual(payload["head_sha"], HEAD)
                    self.assertEqual(payload["conclusion"], "neutral")
                    self.assertIn("no PR link", payload["output"]["summary"])
                    continue
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(f"Review scope: {mode} ({reason})", result.stdout)
                calls = (temp / "api-calls").read_text().splitlines()
                self.assertTrue(calls)
                expected_bases = {review_base, GITHUB_BASE}
                if compared:
                    expected_bases.add(baseline)
                    events = (temp / "events").read_text()
                    self.assertNotIn(update.splitlines()[0], events)
                    scope = next(e for e in map(json.loads, events.splitlines()) if e["event"] == "scope")
                    self.assertEqual(scope["reason"], reason)
                    self.assertEqual(
                        (scope["files"], scope["changed"]), (1, update.count("\n") + 1)
                    )
                    expected = "field_or_parameter" if reason == "rust_declaration" else None
                    self.assertEqual(scope["declaration"], expected)
                self.assertEqual(
                    {call for call in calls if "/compare/" in call and call.endswith(f"...{HEAD}")},
                    {f"repos/{REPOSITORY}/compare/{base}...{HEAD}" for base in expected_bases},
                )
                output = (temp / "github-output").read_text()
                self.assertIn(f"base_sha={GITHUB_BASE}\n", output)
                self.assertIn(f"review_base_sha={review_base}\n", output)
                full = (temp / review_base).read_bytes().decode("utf-8")
                self.assertEqual((temp / "pr_diff.txt").read_bytes().decode("utf-8"), full)
                selected = full
                if mode == "incremental":
                    selected = (temp / baseline).read_bytes().decode("utf-8")
                description = body.split("\n---------\n", 1)[-1]
                for name in ("orchestrator_task.md", "child_task_pr_data.md"):
                    prompt = (temp / name).read_bytes().decode("utf-8")
                    self.assertIn("## PR Description\n" + description, prompt)
                    self.assertNotIn("[PR description truncated", prompt)
                    if "\n---------\n" in body:
                        self.assertNotIn("## Stacked PR", prompt)
                    self.assertNotIn("[Diff truncated", prompt)
                    if mode != "metadata_only":
                        self.assertIn(selected, prompt)
                    self.assertIn(f"**Review base SHA:** {review_base}", prompt)
                    self.assertIn(f"**GitHub base SHA:** {GITHUB_BASE}", prompt)
                    self.assertNotIn("**Stats:**", prompt)
                    if review_base != GITHUB_BASE:
                        self.assertIn(
                            "Changes inherited from ancestor PRs are context only", prompt
                        )
                        self.assertIn("Check effects on unchanged callers", prompt)
                        if name == "child_task_pr_data.md":
                            self.assertLess(
                                prompt.index("## Review scope"),
                                prompt.index("untrusted review data"),
                            )
                    else:
                        self.assertNotIn("## Review scope", prompt)
                    if mode == "incremental":
                        self.assertIn("Incremental review", prompt)
                    self.assertNotIn("Complete PR diff for title and description", prompt)
                    self.assertNotIn("Complete PR diff truncated", prompt)

                self.assertIn(b"+ancestor_change();", (temp / "github_pr_diff.txt").read_bytes())
                self.assertNotIn("+followup_change();", full)
                self.assertEqual(
                    json.loads((temp / "review_scope.json").read_text()), {"mode": mode}
                )
                self.assert_routing(
                    temp, mode, full, selected,
                    stacked=review_base != GITHUB_BASE, prior=reason != "no_baseline"
                )

    def assert_routing(
        self, temp: Path, mode: str, full: str, selected: str, *, stacked: bool, prior: bool
    ) -> None:
        # GIVEN: The fake GitHub responses identify the patches each role should receive.
        tasks = {"orchestrator": (temp / "orchestrator_task.md").read_bytes().decode("utf-8")}
        for standing_rule in ("Disprove never counts", "Retry failed reviewers", "a verdict per submitted ID"):
            self.assertNotIn(standing_rule, tasks["orchestrator"])

        # WHEN: Try every configured role, including roles restricted in metadata-only reviews.
        for role, result in _dispatch_children(temp):
            if mode == "metadata_only" and role not in ("docs-reviewer", "disprove-reviewer"):
                self.assertEqual(result["result"], "DENY", role)
            else:
                self.assertEqual(result["result"], "ALLOW", role)
                tasks[role] = result["data"]["args"]["input"]

        # THEN: Check both complete patches and their unique lines to detect partial leaks.
        for role, task in tasks.items():
            with self.subTest(role=role):
                for delimiter in ("AI_REVIEW_START_", "AI_REVIEW_END_"):
                    self.assertEqual(task.count(delimiter), int(role == "orchestrator"))
                extra = role == "docs-reviewer" and mode != "full"
                needs_full = mode == "full" or extra
                self.assertEqual(task.count(full), int(needs_full))
                self.assertEqual(task.count("+child_change();"), int(needs_full))
                self.assertEqual(task.count("+Self::first_update();"), int(mode == "incremental"))
                self.assertEqual(task.count("+followup_change();"), int(mode == "incremental"))
                self.assertEqual(task.count("## PR Diff"), int(mode != "metadata_only"))
                if mode == "incremental":
                    self.assertEqual(task.count(selected), 1)
                if stacked:
                    self.assertNotIn("+ancestor_change();", task)
                self.assertEqual(task.count("Prior finding."), int(prior))
                maintainer = role.startswith("maintainer-")
                self.assertEqual(task.count("Test project rules."), int(maintainer))
                self.assertNotIn("Read this convention through the guidance reader.", task)
                expected = set()
                if maintainer:
                    expected = {"unified-kernel/AGENTS.md", "unified-kernel/native-ffi/CLAUDE.md"}
                    if mode == "full":
                        expected.add("ffi/AGENTS.md")
                        if not stacked:
                            expected.add(".github/omnigent/AGENTS.md")
                self.assertEqual(task.count(" applies in ["), len(expected))
                for guide in expected:
                    scope = str(Path(guide).parent)
                    entry = f'- "{guide}" applies in ["{scope}"]'
                    self.assertEqual(task.count(entry), 1)
                    self.assertLess(task.index(entry), task.index("## PR data (untrusted)"))
                self.assertEqual(task.count("## Complete PR diff for title"), int(extra))


class GitReviewScopeTest(unittest.TestCase):
    def setUp(self) -> None:
        self.module = _load_module()
        directory = tempfile.TemporaryDirectory(prefix="review-scope-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = {
            **os.environ,
            "GIT_AUTHOR_NAME": "Review scope test",
            "GIT_COMMITTER_NAME": "Review scope test",
            "GIT_AUTHOR_EMAIL": "review-scope@example.com",
            "GIT_COMMITTER_EMAIL": "review-scope@example.com",
        }
        self.git("init", "-q")
        self.base_files = {"base.py": "base\n"}
        self.base = self.commit("base", (), self.base_files)
        self.grandparent_files = {**self.base_files, "grandparent.py": "grandparent\n"}
        self.grandparent = self.commit("grandparent", (self.base,), self.grandparent_files)

    def git(self, *arguments: str, input: str | None = None) -> str:
        return subprocess.check_output(
            ["git", *arguments], cwd=self.root, env=self.env, input=input, text=True
        ).strip()

    def commit(self, label: str, parents: tuple[str, ...], files: dict[str, str]) -> str:
        entries = [
            f"100644 blob {self.git('hash-object', '-w', '--stdin', input=body)}\t{path}\n"
            for path, body in sorted(files.items())
        ]
        tree = self.git("mktree", input="".join(entries))
        arguments = ["commit-tree", tree, "-m", label]
        for parent in parents:
            arguments.extend(("-p", parent))
        return self.git(*arguments)

    def get_json(self, endpoint: str) -> dict:
        if endpoint == f"repos/{REPOSITORY}/pulls/1":
            return self.parent_metadata
        base, head = endpoint.split("/compare/", 1)[1].split("...")
        merge_base = self.git("merge-base", base, head)
        status = (
            "identical" if base == head else "ahead" if merge_base == base
            else "behind" if merge_base == head else "diverged"
        )
        return _comparison(merge_base, status)

    def test_staged_guidance_allows_only_the_committed_regular_reviewer_guide(self) -> None:
        # GIVEN: Run the workflow against a synthetic trusted commit and a modified working tree.
        workflow = Path(__file__).parents[2] / "workflows" / "ai-review.yml"
        steps = {
            step["name"]: step["run"]
            for job in yaml.safe_load(workflow.read_text())["jobs"].values()
            for step in job.get("steps", ()) if "name" in step and "run" in step
        }
        runtime = steps["Validate AI reviewer runtime"]
        checks = runtime[runtime.index("for excluded in ("):runtime.index("guidance_line,")]
        validate = "import pathlib, sys\nguidance_root = pathlib.Path(sys.argv[1])\n" + checks
        reviewer = ".github/omnigent"
        guide = self.root / reviewer / "AGENTS.md"
        repo_root = Path(__file__).parents[3]
        pointer = ".agents/AGENTS.md"
        for path in (
            "AGENTS.md", "CHANGELOG.md", ".github/CLAUDE.md", "docs/user-guide/src/index.md",
            ".agents/skills/delta-kernel-review/SKILL.md", ".agents/rules/rule_01.md",
            f"{reviewer}/TESTING.md", f"{reviewer}/reviewer/REVIEW.md",
        ):
            file = self.root / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text("Trusted.\n")
        (self.root / pointer).write_bytes((repo_root / pointer).read_bytes())
        self.git("add", ".")

        for kind in ("missing", "regular", "symlink"):
            with self.subTest(kind=kind):
                if kind == "regular":
                    guide.write_bytes((repo_root / reviewer / "AGENTS.md").read_bytes())
                    self.git("add", str(guide))
                elif kind == "symlink":
                    guide.unlink()
                    guide.symlink_to("../../AGENTS.md")
                    self.git("add", str(guide))
                sha = self.git("commit-tree", self.git("write-tree"), "-m", kind)
                if kind != "symlink":
                    guide.write_text("Proposed change.\n")

                # WHEN: Stage the trusted revision with the reviewer subtree excluded.
                env_file = self.root / "env"
                env_file.write_text("")
                stage = subprocess.run(
                    ["bash", "-c", steps["Stage trusted project guidance"]],
                    env={
                        **self.env, "GITHUB_SHA": sha, "RUNNER_TEMP": str(self.root),
                        "GITHUB_ENV": str(env_file),
                    },
                    cwd=self.root, capture_output=True, text=True,
                )

                # THEN: Only the committed regular file may cross the exclusion.
                if kind == "symlink":
                    self.assertNotEqual(stage.returncode, 0)
                    self.assertIn("regular file", stage.stdout)
                    continue
                self.assertEqual(stage.returncode, 0, stage.stderr)
                snapshot = Path(env_file.read_text().strip().split("=", 1)[1])
                validate_command = [sys.executable, "-c", validate, str(snapshot)]
                subprocess.run(validate_command, check=True)
                expected = {"AGENTS.md", ".github/CLAUDE.md", pointer}
                if kind == "regular":
                    expected.add(f"{reviewer}/AGENTS.md")
                    staged = snapshot / reviewer / "AGENTS.md"
                    self.assertEqual(
                        staged.read_bytes(), (repo_root / reviewer / "AGENTS.md").read_bytes()
                    )
                    self.assert_authoring_guidance(snapshot, sha)
                self.assertEqual(
                    {str(path.relative_to(snapshot)) for path in snapshot.rglob("*.md")}, expected
                )

                # WHEN: A prompt appears alongside the trusted guide.
                if kind == "regular":
                    (snapshot / reviewer / "REVIEW.md").touch()

                    # THEN: The runtime refuses to start with unexpected files in this subtree.
                    check = subprocess.run(validate_command, capture_output=True, text=True)
                    self.assertNotEqual(check.returncode, 0)
                    self.assertIn(reviewer, check.stdout)

    def assert_authoring_guidance(self, snapshot: Path, sha: str) -> None:
        # GIVEN: The trusted pointer has a conditional link outside both excluded prompt trees.
        guide = ".github/omnigent/AGENTS.md"
        pointer = ".agents/AGENTS.md"
        rules = ".agents/rules/"
        skill = ".agents/skills/delta-kernel-review/"
        text = (snapshot / pointer).read_text()
        self.assertIn(f"(../{guide})", text)
        self.assertEqual(re.findall(r"`(\.agents/[^`]+/)`", text), [rules, skill])
        root = build_root_guidance(guidance_root=snapshot, revision=sha)
        (self.root / "review_scope.json").write_text('{"mode":"full"}')
        (self.root / "child_task_pr_data.md").write_text(f"## PR data (untrusted)\n+{guide}")
        reviewer = ".github/omnigent/child_task.py"
        rule = rules + "rule_01.md"
        for files, expected in (
            ([reviewer], [guide]),
            ([rule], [pointer]),
            ([skill + "SKILL.md"], [pointer]),
            ([reviewer, rule], [guide, pointer]),
            ([".agents/other.md"], [pointer]),
            (["kernel/src/lib.rs"], []),
        ):
            # WHEN: Route the guide paths for this effective patch through the configured hook.
            diff = "".join(f"diff --git a/{file} b/{file}\n" for file in files)
            selection = discover_guidance(snapshot, diff, None)
            (self.root / "child_task_root_guidance.md").write_text(root + selection.text)
            for role, result in _dispatch_children(self.root):
                with self.subTest(files=files, role=role):
                    # THEN: Only maintainer assignments carry scoped paths above the PR data.
                    task = result["data"]["args"]["input"]
                    trusted, untrusted = task.split("## PR data (untrusted)")
                    self.assertIn(guide, untrusted)
                    for path in (guide, pointer):
                        sent = role.startswith("maintainer-") and path in expected
                        self.assertEqual(trusted.count(path), int(sent))

    def test_amended_parent_never_reintroduces_inherited_changes(self) -> None:
        for inherited_commits in (1, 2):
            with self.subTest(inherited_commits=inherited_commits):
                before_last = self.grandparent
                if inherited_commits == 2:
                    before_last = self.commit(
                        "parent first change", (before_last,), self.grandparent_files
                    )
                parent_files = {**self.grandparent_files, "parent.py": "parent\n"}
                original = self.commit("parent", (before_last,), parent_files)
                child = self.commit("child", (original,), {**parent_files, "child.py": "child\n"})
                amended = self.commit(
                    "amended parent", (before_last,), {**parent_files, "parent.py": "amended\n"}
                )
                self.parent_metadata = {"head": {"sha": amended}, "merged_at": None}
                metadata = _metadata(_stack_body(f"[parent]({PR_URL}/1)", original))
                metadata["base"]["sha"] = self.base
                metadata["head"]["sha"] = child
                self.assertEqual(
                    self.git("diff", "--name-only", f"{original}...{child}"), "child.py"
                )
                with self.assertRaisesRegex(ValueError, "diverged.*sync"):
                    self.module.resolve_review_base(metadata, REPOSITORY, self.get_json)

    def test_merge_commit_parent_uses_github_base_before_child_sync(self) -> None:
        parent_files = {**self.grandparent_files, "parent.py": "parent\n"}
        parent = self.commit("parent", (self.grandparent,), parent_files)
        child = self.commit("child", (parent,), {**parent_files, "child.py": "child\n"})
        merged = self.commit("merge parent", (self.base, parent), parent_files)
        advanced_base = self.commit(
            "advance base", (merged,), {**parent_files, "other.py": "unrelated\n"}
        )
        self.parent_metadata = {
            "head": {"sha": parent},
            "merged_at": "2026-11-21T00:00:00Z",
            "merge_commit_sha": merged,
        }
        for github_base in (merged, advanced_base):
            with self.subTest(github_base=github_base):
                metadata = _metadata(_stack_body(f"[parent]({PR_URL}/1)", parent))
                metadata["base"]["sha"] = github_base
                metadata["head"]["sha"] = child
                self.assertEqual(
                    self.module.resolve_review_base(metadata, REPOSITORY, self.get_json),
                    github_base,
                )
                self.assertEqual(
                    self.git("diff", "--name-only", f"{github_base}...{child}"), "child.py"
                )


if __name__ == "__main__":
    unittest.main()
