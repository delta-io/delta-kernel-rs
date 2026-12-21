"""Check when build.yml allows a merge queue job to skip its workload.

These tests parse the workflow YAML and inspect each supported job's step order and conditions.
The queue preflight must use the base commit. Each worker must record a verified match before
skipping work. A missing or unsuccessful verification keeps fresh validation enabled.

On a fresh run, the workflow must preserve the native test configuration and attempt timing uploads
even after a failure. The required format job must run the verifier tests.
"""

import shlex
import unittest
from pathlib import Path

import yaml


WORKFLOW = yaml.safe_load((Path(__file__).resolve().parents[2] / 'workflows/build.yml').read_text())
JOBS = WORKFLOW['jobs']
REUSED_JOBS = ('docs', 'build', 'test', 'miri')
FRESH = "steps.reused.outcome != 'success'"


class WorkflowTest(unittest.TestCase):
    def test_preflight_only_runs_trusted_base_code_with_read_permissions(self):
        job = JOBS['ci-reuse']
        checkout, proof, verified = job['steps']
        self.assertEqual(job['if'], "github.event_name == 'merge_group'")
        self.assertEqual(checkout['with']['ref'], '${{ github.event.merge_group.base_sha }}')
        self.assertFalse(checkout['with']['persist-credentials'])
        self.assertEqual(job['outputs']['source'], '${{ steps.proof.outputs.source }}')
        self.assertEqual(proof['id'], 'proof')
        self.assertEqual(verified['name'], 'Verified PR build: enforce')
        self.assertEqual(verified['if'], "steps.proof.outcome == 'success' && "
                                         "steps.proof.outputs.source != ''")
        self.assertEqual(WORKFLOW['permissions'],
                         {'contents': 'read', 'actions': 'read', 'pull-requests': 'read'})

    def test_required_format_job_runs_verifier_suite(self):
        job = JOBS['format']
        suite = next(step for step in job['steps']
                     if '.github/scripts/tests' in step.get('run', ''))
        self.assertIn('unittest discover', suite['run'])
        self.assertNotIn('if', job)
        self.assertNotIn('if', suite)
        self.assertFalse(suite.get('continue-on-error', False))

    def test_only_a_verified_queue_match_can_skip_work(self):
        # GIVEN: A failed probe can write outputs. A PR can also change its own helper.
        match_if = " && ".join((
            "github.event_name == 'merge_group'",
            "needs.ci-reuse.result == 'success'",
            "needs.ci-reuse.outputs.source != ''",
            "steps.ci-reuse.outcome == 'success'",
            "steps.ci-reuse.outputs.reuse == 'true'",
        ))
        for name in REUSED_JOBS:
            with self.subTest(job=name):
                job = JOBS[name]
                steps = job['steps']
                self.assertEqual(job['needs'], 'ci-reuse')
                self.assertEqual(job['if'], '${{ !cancelled() }}')
                # WHEN: A worker records the inputs observed immediately after checkout and setup.
                guard_index = next(i for i, step in enumerate(steps)
                                   if step.get('id') == 'ci-reuse')
                checkout = next(i for i, step in enumerate(steps)
                                if step.get('uses', '').startswith('actions/checkout@'))
                before_probe = [step.get('id') for step in steps[checkout + 1:guard_index]]
                self.assertLess(checkout, guard_index)
                self.assertEqual(before_probe, ['filter'] if name == 'test' else [])
                probe, marker, match, reuse = steps[guard_index:guard_index + 4]
                self.assertTrue(probe['continue-on-error'])
                self.assertEqual(probe['working-directory'], '${{ runner.temp }}')
                self.assertEqual(probe['if'], "github.event_name == 'pull_request' || "
                                              "github.event_name == 'merge_group'")
                self.assertEqual(probe['env']['CI_PYTHON'],
                                 "${{ runner.os == 'Windows' && 'python' || 'python3' }}")
                self.assertIn('"$CI_PYTHON" -I "$GITHUB_WORKSPACE/.github/scripts/ci_reuse.py" job',
                              probe['run'])
                self.assertEqual(probe['env']['CI_JOB_NAME'], job['name'])
                self.assertIn('--job-name "$CI_JOB_NAME"', probe['run'])
                self.assertEqual(marker['name'],
                                 'CI result identity ${{ steps.ci-reuse.outputs.identity }}')
                self.assertEqual(marker['if'], "steps.ci-reuse.outcome == 'success' && "
                                               "steps.ci-reuse.outputs.identity != ''")
                # THEN: Only a match with independent preflight and worker evidence is recorded.
                self.assertEqual(match['id'], 'verified-match')
                self.assertEqual(match['name'], 'Would reuse verified PR job')
                self.assertEqual(match['if'], match_if)
                self.assertEqual(reuse['id'], 'reused')
                self.assertEqual(reuse['name'], 'Reuse verified PR job')
                self.assertEqual(reuse['if'], "steps.verified-match.outcome == 'success'")

    def test_expensive_steps_keep_their_fresh_validation_conditions(self):
        # GIVEN: Both feature configurations and both timing uploads have distinct selectors.
        conditions = {
            ('test', 'all-features tests'): FRESH + " && matrix.config == 'all-features'",
            ('test', 'no-declarative-plans tests'):
                FRESH + " && matrix.config == 'no-declarative-plans'",
            ('test', 'Tests without debug assertions'):
                FRESH + " && matrix.config == 'all-features' && matrix.os == 'ubuntu-latest'",
            ('test', 'Upload test timings and runner information'): 'always() && ' + FRESH,
            ('miri', 'Upload Miri timings and runner information'): 'always() && ' + FRESH,
        }
        for name in REUSED_JOBS:
            steps = JOBS[name]['steps']
            reuse = next(i for i, step in enumerate(steps) if step.get('id') == 'reused')
            # WHEN: A job chooses the work following its reuse decision.
            for step in steps[reuse + 1:]:
                key = (name, step.get('name', step.get('uses')))
                with self.subTest(job=name, step=key[1]):
                    # THEN: Each step keeps its own selector when fresh validation is needed.
                    condition = conditions.pop(key, FRESH)
                    self.assertEqual(step.get('if'), '${{ ' + condition + ' }}')
        self.assertFalse(conditions, f'Missing validation steps: {list(conditions)}')

    def test_workspace_tests_cover_both_debug_assertion_modes(self):
        # GIVEN: The native suite tests Cargo's default debug profile.
        steps = {step.get('name'): step for step in JOBS['test']['steps']}
        debug_run = steps['all-features tests']['run']
        self.assertNotIn('debug-assertions=false', debug_run)
        debug = shlex.split(next(line for line in debug_run.splitlines()
                                 if line.startswith('cargo nextest run ')))

        # WHEN: A full workspace run disables debug assertions for the test profile.
        non_debug = steps['Tests without debug assertions']
        self.assertEqual(non_debug['env']['CARGO_PROFILE_TEST_DEBUG_ASSERTIONS'], 'false')
        command = shlex.split(non_debug['run'])

        # THEN: Both runs select the same suite, with separate nextest reports.
        profile = command.index('--profile')
        self.assertEqual(command.pop(profile + 1), 'no-debug-assertions')
        command.pop(profile)
        self.assertEqual(command, debug)
        upload = steps['Upload test timings and runner information']
        self.assertIn('target/nextest/*/junit.xml', upload['with']['path'])

    def test_only_all_features_uses_the_ffi_path_filter(self):
        job = JOBS['test']
        steps = {step.get('id'): step for step in job['steps']}
        self.assertEqual(steps['filter']['if'], "matrix.config == 'all-features'")
        guard = steps['ci-reuse']
        self.assertEqual(guard['env']['FFI_CHANGED'], "${{ matrix.config == 'no-declarative-plans' "
                                                     "&& 'false' || steps.filter.outputs.ffi }}")
        self.assertIn('--require-ffi-selection', guard['run'])
        self.assertIn('--ffi-changed "$FFI_CHANGED"', guard['run'])


class BenchmarkCommentWorkflowTest(unittest.TestCase):
    def test_result_and_failure_comments_replace_the_same_benchmark_comment(self):
        workflow = yaml.safe_load(
            (Path(__file__).resolve().parents[2] / 'workflows/benchmark-post-comment.yml').read_text()
        )
        for job_name in ('post-comment', 'post-failure-comment'):
            with self.subTest(job=job_name):
                steps = workflow['jobs'][job_name]['steps']
                find = next(step for step in steps if 'find-comment@' in step.get('uses', ''))
                post = next(step for step in steps if 'create-or-update-comment@' in step.get('uses', ''))
                self.assertEqual(find['with']['body-includes'], '<!-- delta-kernel-bench-comment -->')
                self.assertEqual(post['with']['comment-id'], '${{ steps.find.outputs.comment-id }}')
                self.assertEqual(post['with']['edit-mode'], 'replace')
                self.assertEqual(post['with']['issue-number'], '${{ steps.pr.outputs.number }}')


if __name__ == '__main__':
    unittest.main()
