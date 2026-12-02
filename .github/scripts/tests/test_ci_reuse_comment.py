"""Check that a merged PR's comment counts observed matches and actual reuse separately."""

import runpy
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "ci_reuse_comment.py"
summary = runpy.run_path(str(SCRIPT))["summary"]


def job(name, *steps):
    return {"name": name, "status": "completed", "steps": [
        {"name": step, "status": "completed", "conclusion": result} for step, result in steps
    ]}


def worker(name, probe="success", match="skipped", reuse="skipped"):
    return job(name, ("Check for a matching job result", probe),
               ("Would reuse verified PR job", match), ("Reuse verified PR job", reuse))


class CommentTest(unittest.TestCase):
    def test_only_evaluated_jobs_count_and_only_enforced_results_claim_reuse(self):
        cases = [
            ("observe", "skipped", "👀 **[Merge Queue CI Result]** · Observe mode · "
             "**2 of 3 jobs** matched passing PR results. The queue ran them again."),
            ("enforce", "success", "⚡ **[Merge Queue CI Result]** · Enforce mode · "
             "**1 of 3 jobs** reused passing PR results."),
        ]
        for mode, reuse, expected in cases:
            with self.subTest(mode=mode):
                # GIVEN: Two workers matched, one probe failed, and the remaining jobs never probed.
                jobs = [job("Find reusable PR build", (f"CI reuse mode: {mode}", "success")),
                        worker("docs", match="success", reuse=reuse),
                        worker("build (windows-latest)", match="success"),
                        worker("test (ubuntu-latest)", probe="failure"),
                        worker("Miri (shard 1/5)", probe="skipped"), job("format")]
                # WHEN: The reporter reads the recorded step outcomes for this attempt.
                body = summary(jobs)
                # THEN: Enforce mode counts only the worker whose reuse step succeeded.
                self.assertEqual(body, expected)

    def test_missing_mode_or_no_evaluated_jobs_leaves_the_pr_quiet(self):
        self.assertIsNone(summary([worker("docs")]))
        mode = job("Find reusable PR build", ("CI reuse mode: observe", "success"))
        self.assertIsNone(summary([mode, worker("docs", probe="skipped")]))
