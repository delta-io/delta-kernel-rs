"""Exercise the publication workflow step through its CLI and authenticated transport boundary."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import yaml


def _install_fake_github(root: Path) -> Path:
    """Capture comment and Check Run writes, rejecting inline comments with HTTP 422."""
    state = root / "state.json"
    state.write_text("[]")
    gh = root / "gh"
    gh.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, pathlib, sys\n"
        "state = pathlib.Path(os.environ['FAKE_STATE'])\n"
        "rows = json.loads(state.read_text())\n"
        "i = sys.argv.index('--method')\n"
        "method, path = sys.argv[i + 1:i + 3]\n"
        "if method == 'GET':\n"
        "    if '/issues/comments/' in path:\n"
        "        result = next(r for r in rows if str(r['id']) == path.rsplit('/', 1)[1])\n"
        "    else:\n"
        "        result = rows if '/issues/' in path else []\n"
        "elif '/pulls/' in path:\n"
        "    print('HTTP 422', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "else:\n"
        "    source = sys.argv[sys.argv.index('--input') + 1]\n"
        "    payload = (json.load(sys.stdin) if source == '-' else\n"
        "               json.loads(pathlib.Path(source).read_text()))\n"
        "    if method == 'PATCH':\n"
        "        result = next(r for r in rows if str(r['id']) == path.rsplit('/', 1)[1])\n"
        "        result.update(payload)\n"
        "    else:\n"
        "        n = len(rows) + 1\n"
        "        result = dict(payload, id=n, user={'login':'github-actions[bot]', 'type':'Bot'},\n"
        "            html_url=f'https://github.com/example/project/pull/1#issuecomment-{n}')\n"
        "        rows.append(result)\n"
        "    state.write_text(json.dumps(rows))\n"
        "print(json.dumps(result))\n"
    )
    gh.chmod(0o755)
    return state


class PublicationWorkflowTest(unittest.TestCase):
    def test_inline_rejection_keeps_structured_only_finding_visible_in_conversation_and_checks(self):
        repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        step = next(
            step for job in workflow["jobs"].values() for step in job.get("steps", [])
            if step.get("name") == "Publish review findings and summary"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = _install_fake_github(root)
            (root / "review_output.txt").write_text("## PR Summary\nChanges a call.\n")
            (root / "inline_findings.json").write_text(json.dumps([{
                "id": "ShouldFix1", "path": "file.rs", "line": 1, "side": "RIGHT",
                "body": "Derive the mode once.\n\nSuggested fix: reuse the selected mode.",
            }]))
            diff = (
                "diff --git a/file.rs b/file.rs\n--- a/file.rs\n+++ b/file.rs\n"
                "@@ -1 +1 @@\n-old\n+new\n"
            )
            for name in ("pr_diff.txt", "github_pr_diff.txt"):
                (root / name).write_text(diff)
            (root / "trusted_bot_logins.json").write_text('["github-actions"]')
            result = subprocess.run(
                ["bash", "-c", step["run"].replace("/tmp/", f"{root}/")],
                cwd=repository, capture_output=True, text=True,
                env={
                    **os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                    "FAKE_STATE": str(state), "HEAD_SHA": "a" * 40,
                    "PR_NUMBER": "1", "REPO": "example/project", "OUTPUT_MODE": "inline",
                    "FINDING_PLACEMENT": step["env"]["FINDING_PLACEMENT"],
                    "INPUT_TRUNCATION_NOTICE": (
                        "Only 80,000 of 200,000 patch bytes were included initially. "
                        "The AI review received the first 4,096 of 5,000 characters "
                        "of the PR description. It may miss context from the remaining text."
                    ),
                    "RUN_URL": "https://github.com/example/project/actions/runs/1",
                },
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            record = json.loads((root / "publication_record.json").read_text())
            self.assertTrue(record["complete"], record["errors"])
            self.assertEqual(record["findings"][0]["placement"], "conversation")
            self.assertEqual(len(json.loads(state.read_text())), 2)
            self.assertIn("Derive the mode once", (root / "review_output_complete.txt").read_text())
            self.assertIn("Derive the mode once", (root / "check-summary.txt").read_text())
            main = json.loads(state.read_text())[0]["body"]
            self.assertIn(
                "⚠️ Only 80,000 of 200,000 patch bytes "
                "were included initially. "
                "The AI review received the first 4,096 of 5,000 characters "
                "of the PR description. It may miss context from the remaining text. "
                "[Workflow log](https://github.com/example/project/actions/runs/1)", main,
            )
            self.assertNotIn("Incomplete review input", main)
            self.assertLess(main.index("⚠️"), main.index("<details>"))

    def test_oversized_message_reason_reaches_the_pr_comment_and_check(self):
        repository = Path(__file__).resolve().parents[3]
        workflow = yaml.safe_load((repository / ".github/workflows/ai-review.yml").read_text())
        steps = [step for job in workflow["jobs"].values() for step in job.get("steps", [])]
        context = next(step for step in steps if step.get("id") == "context")
        prepare = context["run"].split("python3 -u <<'PYEOF'\n", 1)[1].split("\nPYEOF", 1)[0]
        check = next(step for step in steps if step.get("name") == "Publish non-blocking PR check")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = _install_fake_github(root)
            (root / "AGENTS.md").write_text("Test guidance.")
            (root / "pr_meta.json").write_text(json.dumps({
                "title": "A change", "body": "漢" * 4096,
                "head": {"ref": "feature", "sha": "a" * 40},
                "base": {
                    "ref": "main", "sha": "b" * 40,
                    "repo": {"full_name": "example/project"},
                },
            }))
            history = {"data": {"repository": {"pullRequest": {"comments": {"nodes": [
                {"author": {"__typename": "Bot", "login": "github-actions"},
                 "body": "<!-- ai-review-bot -->\n## PR Summary\n" + "漢" * 5000,
                 "createdAt": f"2026-01-0{index}T00:00:00Z"}
                for index in (1, 2)
            ]}}}}}
            (root / "pr_history.json").write_text(json.dumps(history))
            (root / "pr_review_comments.json").write_text("[]")
            (root / "pr_diff.txt").write_bytes(b"x" * 80_000)
            env = {
                **os.environ, "PATH": f"{root}:{os.environ['PATH']}", "FAKE_STATE": str(state),
                "HEAD_SHA": "a" * 40, "PR_NUMBER": "1", "REPO": "example/project",
                "REVIEW_MARKER": "x" * 32, "REVIEW_BASE_SHA": "b" * 40,
                "GUIDANCE_SOURCE_ROOT": str(root), "GITHUB_SHA": "b" * 40,
                "GITHUB_OUTPUT": str(root / "github-output"),
                "RUN_URL": "https://github.com/example/project/actions/runs/1",
                "BOT_TOKEN": "", "GH_TOKEN": "test-token", "REVIEW_READY": "false",
            }
            result = subprocess.run(
                [sys.executable, "-c", prepare.replace("/tmp/", f"{root}/")],
                cwd=repository, capture_output=True, text=True, env=env,
            )
            self.assertNotEqual(result.returncode, 0)
            reason = (root / "check-summary.txt").read_text().strip()
            self.assertIn("120,000-byte limit", reason)
            self.assertIn("No AI review was performed.", reason)
            size = reason.split("message was ", 1)[1].split(" bytes", 1)[0]
            self.assertGreater(int(size.replace(",", "")), 120_000)
            self.assertFalse((root / "orchestrator_task.md").exists())

            cases = (
                ("inline", "false", "false", 1),
                ("comment", "false", "false", 1),
                ("collapsed", "false", "false", 1),
                ("summary", "false", "false", 0),
                ("artifact", "false", "false", 0),
                ("inline", "true", "false", 0),
                ("inline", "false", "true", 0),
            )
            for mode, ready, cancelled, expected_comments in cases:
                with self.subTest(mode=mode, ready=ready, cancelled=cancelled):
                    state.write_text("[]")
                    result = subprocess.run(
                        ["bash", "-c", check["run"].replace("/tmp/", f"{root}/")],
                        cwd=repository, capture_output=True, text=True,
                        env={
                            **env, "OUTPUT_MODE": mode,
                            "REVIEW_READY": ready, "JOB_CANCELLED": cancelled,
                        },
                    )
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    rows = json.loads(state.read_text())
                    report = next(row for row in rows if row.get("name") == "AI Review Summary")
                    self.assertEqual(report["conclusion"], "neutral")
                    self.assertIn(reason, report["output"]["summary"])
                    comments = [row for row in rows if "body" in row]
                    self.assertEqual(len(comments), expected_comments)
                    if comments:
                        self.assertIn(reason, comments[0]["body"])
                        self.assertIn(env["RUN_URL"], comments[0]["body"])
            self.assertEqual(check["env"]["JOB_CANCELLED"], "${{ job.status == 'cancelled' }}")


if __name__ == "__main__":
    unittest.main()
