"""A verified PR build can yield zero matches. Only evaluated jobs count toward the total."""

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
            ("enforce", "success", "🚀 **[Merge Queue CI Result]** · "
             "**1 of 3 jobs** reused passing PR results. Those jobs skipped fresh validation."),
        ]
        for mode, reuse, expected in cases:
            with self.subTest(mode=mode):
                # GIVEN: Two workers matched, one probe failed, and the remaining jobs never probed.
                jobs = [job("Find reusable PR build", (f"Verified PR build: {mode}", "success")),
                        worker("docs", match="success", reuse=reuse),
                        worker("build (windows-latest)", match="success"),
                        worker("test (ubuntu-latest)", probe="failure"),
                        worker("Miri (shard 1/5)", probe="skipped"), job("format")]
                # WHEN: The reporter reads the recorded step outcomes for this attempt.
                body = summary(jobs)
                # THEN: Enforce mode counts only the worker whose reuse step succeeded.
                self.assertEqual(body, expected)

    def test_verified_build_with_no_matches_reports_zero_in_both_modes(self):
        for mode, verb in [("observe", "matched"), ("enforce", "reused")]:
            with self.subTest(mode=mode):
                verified = job("Find reusable PR build", (f"Verified PR build: {mode}", "success"))
                body = summary([verified, worker("docs"), worker("build")])
                self.assertTrue(body.endswith(f"**0 of 2 jobs** {verb} passing PR results."), body)
                self.assertNotIn("🚀", body)
                self.assertIsNone(summary([verified, worker("docs", probe="skipped")]))

    def test_only_a_successful_verification_can_trigger_a_comment(self):
        for step in [("Verified PR build: observe", "skipped"),
                     ("Verified PR build: enforce", "failure"),
                     ("CI reuse mode: observe", "success")]:
            with self.subTest(step=step):
                self.assertIsNone(summary([job("Find reusable PR build", step), worker("docs")]))
