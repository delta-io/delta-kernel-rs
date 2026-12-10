"""Check when build.yml allows a merge queue job to skip its workload.

These tests parse the workflow YAML and inspect each supported job's step order and conditions.
The queue preflight must use the base commit. Each worker must record a verified match before
enforce mode can skip work. Observe mode runs the workload even on a match, so its fresh result
can be compared with the prediction.

On a fresh run, the workflow must preserve the native test configuration and attempt timing uploads
even after a failure. The required format job must run the verifier tests.
"""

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
        mode = "${{ vars.CI_REUSE_MODE == 'enforce' && 'enforce' || 'observe' }}"
        self.assertEqual(verified['name'], 'Verified PR build: ' + mode)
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

    def test_only_a_verified_queue_match_in_enforce_mode_can_skip_work(self):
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
                # THEN: A missing, observe or unknown mode keeps validation enabled for a match.
                self.assertEqual(reuse['if'], "steps.verified-match.outcome == 'success' && "
                                              "vars.CI_REUSE_MODE == 'enforce'")

    def test_expensive_steps_keep_their_fresh_validation_conditions(self):
        # GIVEN: Both feature configurations and both timing uploads have distinct selectors.
        conditions = {
            ('test', 'all-features tests'): FRESH + " && matrix.config == 'all-features'",
            ('test', 'no-declarative-plans tests'):
                FRESH + " && matrix.config == 'no-declarative-plans'",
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
                    # THEN: Each step keeps its own selector on a miss or in observe mode.
                    condition = conditions.pop(key, FRESH)
                    self.assertEqual(step.get('if'), '${{ ' + condition + ' }}')
        self.assertFalse(conditions, f'Missing validation steps: {list(conditions)}')

    def test_only_all_features_uses_the_ffi_path_filter(self):
        job = JOBS['test']
        steps = {step.get('id'): step for step in job['steps']}
        self.assertEqual(steps['filter']['if'], "matrix.config == 'all-features'")
        guard = steps['ci-reuse']
        self.assertEqual(guard['env']['FFI_CHANGED'], "${{ matrix.config == 'no-declarative-plans' "
                                                     "&& 'false' || steps.filter.outputs.ffi }}")
        self.assertIn('--require-ffi-selection', guard['run'])
        self.assertIn('--ffi-changed "$FFI_CHANGED"', guard['run'])

    def test_no_declarative_matrix_keeps_benchmark_timings(self):
        # GIVEN: The native test matrix has a feature-off configuration.
        steps = JOBS['test']['steps']
        # WHEN: That configuration runs its tests and restores DAT workloads.
        tests = next(step for step in steps if step.get('name') == 'no-declarative-plans tests')
        cache = next(step for step in steps
                     if step.get('uses') == './.github/actions/cache-dat-workloads')
        # THEN: One nextest invocation includes feature-off benchmarks and preserves their timings.
        commands = tests['run'].replace('\\\n', '').splitlines()
        nextest = [command.strip() for command in commands
                   if command.lstrip().startswith('cargo nextest ')]
        self.assertEqual(len(nextest), 1)
        self.assertIn('-p delta_kernel_benchmarks', nextest[0])
        self.assertIn('--no-default-features', nextest[0])
        self.assertIn('--features arrow,', nextest[0])
        self.assertNotIn('declarative', nextest[0])
        self.assertEqual(cache.get('with', {}).get('benchmarks', 'true'), 'true')


if __name__ == '__main__':
    unittest.main()
