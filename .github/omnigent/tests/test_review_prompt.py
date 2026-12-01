"""Test prompt-file delivery across the review process boundary."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml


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

            for exit_mode, status in (
                ("return", None), ("return", 0), ("return", 17), ("raise", 0), ("raise", 17),
            ):
                with self.subTest(exit_mode=exit_mode, status=status):
                    output.write_text("")
                    # WHEN: the CLI returns a status or raises SystemExit after reading the task.
                    result = subprocess.run(
                        ["bash", "-c", step["run"].replace("/tmp/", f"{root}/")],
                        cwd=root,
                        env={
                            **os.environ,
                            "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
                            "PYTHONPATH": str(root),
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
                    self.assertEqual(output.read_text(), f"review_status={status or 0}\n")
                    self.assertEqual(
                        (root / "captured_prompt.txt").read_text(encoding="utf-8"), prompt
                    )
                    self.assertEqual((root / "review_raw_output.txt").read_text(), "review output\n")
                    self.assertEqual(
                        (root / "review_stderr.log").read_text(), "review diagnostics\n"
                    )
                    self.assertFalse((root / "should-not-exist").exists())


if __name__ == "__main__":
    unittest.main()
