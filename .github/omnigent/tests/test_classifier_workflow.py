"""Inspect the actual job inputs, permissions, triggers and artifact handoff without secrets."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from classifier.assess import ASSESSMENT_SECONDS


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[2] / "workflows/ai-verdict.yml"
        self.jobs = yaml.safe_load(path.read_text())["jobs"]

    def classifier_step(self, job, module):
        step, = (step for step in self.jobs[job]["steps"]
                 if f"python3 -m classifier.{module}" in step.get("run", "").splitlines())
        return step

    def test_entry_points_import_with_only_the_standard_library(self):
        for job, module in (("classify", "assess"), ("publish_classification", "publish")):
            step = self.classifier_step(job, module)
            root = Path(__file__).resolve().parents[3]
            subprocess.run([sys.executable, "-ES", "-c", f"import classifier.{module}"],
                           cwd=root / step["working-directory"], check=True)

    def test_only_completed_verdict_paths_reach_classification(self):
        job = self.jobs["classify"]
        self.assertEqual(set(job["needs"]), {"authorize", "verify", "approve", "report"})
        self.assertEqual(" ".join(job["if"].split()), (
            "!cancelled() && needs.authorize.outputs.allowed == 'true' && "
            "needs.verify.result == 'success' && (needs.approve.result == 'success' || "
            "(needs.report.result == 'success' && needs.verify.outputs.withhold_body != ''))"))
        publish = self.jobs["publish_classification"]
        self.assertEqual(set(publish["needs"]), {"authorize", "verify", "classify"})
        self.assertEqual(" ".join(publish["if"].split()), (
            "!cancelled() && needs.classify.outputs.skip != 'true' && "
            "(needs.classify.result == 'success' || needs.classify.result == 'failure')"))
        self.assertEqual(publish["concurrency"], {
            "group": "ai-verdict-classification-${{ needs.authorize.outputs.pr_number }}",
            "queue": "max",
        })

    def test_isolated_permissions(self):
        classify, publish = self.jobs["classify"], self.jobs["publish_classification"]
        for job, access in ((classify, "read"), (publish, "write")):
            self.assertTrue(job["continue-on-error"])
            permissions = {"contents": "read", "pull-requests": access}
            if job is classify:
                permissions["actions"] = "read"
            self.assertEqual(job["permissions"], permissions)
            self.assertNotIn("environment", job)
            for step in job["steps"]:
                if "uses" in step:
                    self.assertRegex(step["uses"], "@[0-9a-f]{40}$")
                if "actions/checkout" in step.get("uses", ""):
                    self.assertEqual(step["with"]["ref"], "${{ github.sha }}")
                    self.assertFalse(step["with"]["persist-credentials"])
        self.assertIn("secrets.LLM_API_KEY", json.dumps(classify))
        self.assertNotIn("secrets.", json.dumps(publish))

    def test_classify_only_adds_artifact_services_to_verifier_egress(self):
        def endpoints(job):
            step, = (step for step in self.jobs[job]["steps"]
                     if "harden-runner" in step.get("uses", ""))
            self.assertEqual(step["with"]["egress-policy"], "block")
            return set(step["with"]["allowed-endpoints"].split())

        artifacts = {"results-receiver.actions.githubusercontent.com:443",
                     "*.blob.core.windows.net:443"}
        verify = endpoints("verify")
        self.assertTrue(verify.isdisjoint(artifacts))
        self.assertEqual(endpoints("classify"), verify | artifacts)

    def test_classifier_steps_share_the_verified_revision_and_attempt_specific_artifact(self):
        # GIVEN: Assessment and publication run in separate jobs.
        classify, publish = self.jobs["classify"], self.jobs["publish_classification"]
        upload = next(s for s in classify["steps"] if "upload-artifact" in s.get("uses", ""))
        download = next(s for s in publish["steps"] if s.get("id") == "download")

        # WHEN: Actions passes inputs to the two Python processes.
        assess_env = self.classifier_step("classify", "assess")["env"]
        publish_env = self.classifier_step("publish_classification", "publish")["env"]

        # THEN: Both processes receive the same verified revision and model.
        for env in (assess_env, publish_env):
            self.assertEqual(env["PR_NUMBER"], "${{ needs.authorize.outputs.pr_number }}")
            self.assertEqual(env["HEAD_SHA"], "${{ needs.verify.outputs.head_sha }}")
            self.assertEqual(env["BASE_SHA"], "${{ needs.verify.outputs.base_sha }}")
            self.assertEqual(env["MODEL"], "${{ vars.MODEL }}")
        self.assertEqual(assess_env["VERDICT"],
                         "${{ needs.approve.result == 'success' && 'approved' || 'withheld' }}")
        self.assertEqual(assess_env["DEFAULT_BRANCH"],
                         "${{ github.event.repository.default_branch }}")

        # THEN: Publication reads the assessment from the attempt that produced it.
        self.assertEqual(assess_env["ASSESSMENT_PATH"], upload["with"]["path"])
        self.assertTrue(upload["with"]["path"].endswith("/assessment.json"))
        self.assertEqual(publish_env["DOWNLOAD"], "${{ steps.download.outcome }}")
        self.assertEqual(publish_env["ASSESSMENT_PATH"],
                         download["with"]["path"] + "/assessment.json")
        self.assertEqual(upload["with"]["name"], download["with"]["name"])
        self.assertEqual(classify["outputs"]["attempt"], "${{ github.run_attempt }}")
        self.assertEqual(classify["env"]["ASSESSMENT_ATTEMPT"], "${{ github.run_attempt }}")
        self.assertEqual(publish["env"]["ASSESSMENT_ATTEMPT"],
                         "${{ needs.classify.outputs.attempt || github.run_attempt }}")
        self.assertEqual(upload["with"]["name"],
                         "classification-pr-${{ needs.authorize.outputs.pr_number }}"
                         "-${{ github.run_id }}-${{ env.ASSESSMENT_ATTEMPT }}")
        self.assertTrue(download["continue-on-error"])
        self.assertEqual(set(download["with"]), {"name", "path"})
        self.assertEqual(download["uses"].split("@")[0], "actions/download-artifact")
        self.assertEqual(upload["if"], "steps.assess.outputs.skip != 'true'")
        self.assertEqual(classify["outputs"]["skip"], "${{ steps.assess.outputs.skip }}")

    def test_assessment_owns_the_model_and_reserves_time_to_save(self):
        assess = self.classifier_step("classify", "assess")
        publish = self.classifier_step("publish_classification", "publish")
        self.assertEqual(assess["id"], "assess")
        self.assertEqual(assess["timeout-minutes"] * 60 - ASSESSMENT_SECONDS, 60)
        for step in (assess, publish):
            self.assertEqual(step["env"]["GH_TOKEN"], "${{ github.token }}")
        self.assertEqual(assess["env"]["ANTHROPIC_AUTH_TOKEN"], "${{ secrets.LLM_API_KEY }}")
        self.assertEqual(assess["env"]["GATEWAY_BASE_URL"], "${{ secrets.GATEWAY_BASE_URL }}")
        export = 'export ANTHROPIC_BASE_URL="${GATEWAY_BASE_URL%/}/anthropic"'
        commands = assess["run"].splitlines()
        self.assertLess(commands.index(export), commands.index("python3 -m classifier.assess"))
        self.assertNotIn("ANTHROPIC_AUTH_TOKEN", publish["env"])
        self.assertNotIn("GATEWAY_BASE_URL", publish["env"])
