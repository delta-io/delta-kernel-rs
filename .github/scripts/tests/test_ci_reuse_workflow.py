"""Check when build.yml allows a merge queue job to skip its workload.

These tests parse the workflow YAML and inspect each supported job's step order and conditions.
The queue preflight must use the base commit. Each worker must record a verified match before
skipping work. A missing or unsuccessful verification keeps fresh validation enabled.

On a fresh run, the workflow must preserve the native test configuration and attempt timing uploads
even after a failure. The required format job must run the verifier tests.
"""

import unittest
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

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


class BenchmarkSecurityTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        workflows = Path(__file__).resolve().parents[2] / 'workflows'
        self.bench = yaml.safe_load((workflows / 'benchmark.yml').read_text())
        self.post = yaml.safe_load((workflows / 'benchmark-post-comment.yml').read_text())
        self.sha = 'a' * 40
        self.repo = 'example/kernel'
        self.run = {
            'repository': {'full_name': self.repo}, 'run_attempt': 1,
            'path': '.github/workflows/benchmark.yml', 'event': 'issue_comment',
            'display_title': 'Benchmark PR 42', 'head_sha': 'b' * 40,
            'head_branch': 'main', 'pull_requests': [],
            'head_repository': {'full_name': self.repo, 'owner': {'login': 'example'}},
        }
        self.pr = {
            'state': 'open', 'base': {'repo': {'full_name': self.repo}, 'ref': 'main'},
            'head': {'sha': self.sha, 'ref': 'feature', 'repo': {'full_name': 'contributor/kernel'}},
            'merge_commit_sha': 'c' * 40,
        }
        self.jobs = {'jobs': [{'name': 'Authorize benchmark request', 'steps': [{
            'name': f'Authorized benchmark PR 42 head {self.sha}', 'conclusion': 'success',
        }]}]}
        self.fixtures = {
            f'repos/{self.repo}/actions/runs/123': self.run,
            f'repos/{self.repo}/actions/runs/123/attempts/1/jobs?per_page=100': self.jobs,
            f'repos/{self.repo}/pulls/42': self.pr,
            f'repos/{self.repo}/collaborators/reviewer/permission': {'permission': 'write'},
        }
        tool = self.root / 'gh'
        tool.write_text(f'#!{sys.executable}\n' + '''
import json, os, subprocess, sys
from pathlib import Path
args = sys.argv[1:]
with open(os.environ['CALLS'], 'a') as calls:
    calls.write(json.dumps(args) + '\\n')
fixtures = json.loads(Path(os.environ['FIXTURES']).read_text())
if args[0] == 'api':
    data = fixtures.get(args[1])
    if data is None:
        sys.exit(1)
    if '--jq' in args:
        result = subprocess.run(['jq', '-r', args[args.index('--jq') + 1]],
                                input=json.dumps(data), text=True)
        sys.exit(result.returncode)
    print(json.dumps(data))
elif args[:2] == ['pr', 'view']:
    if 'labels' in args:
        sys.exit(0)
    assert args[-2:] == ['--', 'contributor:feature'], args
    print('42')
else:
    sys.exit(1)
''')
        tool.chmod(0o755)

    def run_step(self, step, **overrides):
        fixtures = self.root / 'fixtures.json'
        fixtures.write_text(json.dumps(self.fixtures))
        output, calls = self.root / 'output', self.root / 'calls'
        output.write_text('')
        calls.write_text('')
        result = subprocess.run(
            ['bash', '-eo', 'pipefail', '-c', step['run']], text=True, capture_output=True,
            env={**os.environ, 'PATH': str(self.root) + os.pathsep + os.environ['PATH'],
                 'FIXTURES': str(fixtures), 'CALLS': str(calls), 'REPO': self.repo,
                 'RUN_ID': '123', 'RUN_ATTEMPT': '1', 'GITHUB_OUTPUT': str(output),
                 'EVENT_NAME': 'issue_comment', 'COMMENT_ACTOR': 'reviewer', 'ISSUE_NUMBER': '42',
                 'EXPECTED_HEAD': self.sha, 'PR_NUMBER': '42', **overrides},
        )
        return result, dict(line.split('=', 1) for line in output.read_text().splitlines())

    def resolver(self):
        return self.post['jobs']['resolve']['steps'][0]

    def test_manual_permission_check_precedes_execution_and_cancellation(self):
        # GIVEN: comment associations do not imply repository write permission.
        request, execution = self.bench['jobs']['request'], self.bench['jobs']['run-benchmark']
        self.assertNotIn('concurrency', request)
        self.assertEqual(execution['needs'], 'request')
        self.assertEqual(execution['if'], "needs.request.result == 'success'")
        endpoint = f'repos/{self.repo}/collaborators/reviewer/permission'
        for permission in ('admin', 'maintain', 'write', 'read', 'triage', 'none'):
            with self.subTest(permission=permission):
                self.fixtures[endpoint] = {'permission': permission}
                # WHEN: the actual trusted request step authorizes an event sender.
                result, outputs = self.run_step(request['steps'][0])
                # THEN: only writers can emit a request for the execution job.
                if permission in ('admin', 'maintain', 'write'):
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(outputs['pr_number'], '42')
                    self.assertEqual(outputs['merge_sha'], self.pr['merge_commit_sha'])
                else:
                    self.assertNotEqual(result.returncode, 0)
                    self.assertEqual(outputs, {})
                    self.assertEqual(len((self.root / 'calls').read_text().splitlines()), 1)
        self.fixtures[endpoint] = None
        result, outputs = self.run_step(request['steps'][0])
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(outputs, {})

    def test_runtime_credentials_and_checkout_are_bounded(self):
        self.assertEqual(self.bench['jobs']['request']['cache-mode'], 'none')
        self.assertEqual(self.bench['jobs']['run-benchmark']['cache-mode'], 'read')
        self.assertEqual(self.bench['jobs']['warm-bench-cache']['cache-mode'], 'write')
        job = self.bench['jobs']['run-benchmark']
        self.assertEqual(job['permissions'], {'contents': 'read'})
        self.assertEqual(job['timeout-minutes'], 60)
        checkout = next(step for step in job['steps'] if step.get('name') == 'Check out benchmarked PR merge')
        self.assertEqual(checkout['with']['ref'], '${{ needs.request.outputs.merge_sha }}')
        self.assertFalse(checkout['with']['persist-credentials'])
        self.assertEqual(checkout['with']['fetch-depth'], 2)
        verify = next(i for i, step in enumerate(job['steps']) if step.get('name') == 'Verify benchmarked PR head')
        rust = next(i for i, step in enumerate(job['steps']) if step.get('name') == 'Set up Rust toolchain')
        self.assertLess(verify, rust)
        for job in self.post['jobs'].values():
            self.assertEqual(job['cache-mode'], 'none')
            self.assertFalse(any('checkout@' in step.get('uses', '') for step in job['steps']))
        self.assertNotIn('bench-pr-number', json.dumps(self.post))
        for workflow in (self.bench, self.post):
            for job in workflow['jobs'].values():
                for step in job['steps']:
                    self.assertNotIn('${{', step.get('run', ''))

    def test_manual_fork_request_uses_trusted_job_identity(self):
        result, outputs = self.run_step(self.resolver())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(outputs, {'number': '42', 'head_sha': self.sha})

    def test_unassociated_or_stale_manual_reports_fail_closed(self):
        # GIVEN: each case varies one GitHub record, not the untrusted report text.
        cases = (
            (self.run, 'path', '.github/workflows/other.yml'),
            (self.run, 'run_attempt', 2),
            (self.run['repository'], 'full_name', 'other/kernel'),
            (self.run, 'display_title', 'Benchmark PR 43'),
            (self.jobs['jobs'][0]['steps'][0], 'name', 'Unrelated step'),
            (self.jobs['jobs'][0]['steps'][0], 'conclusion', 'skipped'),
            (self.pr['head'], 'sha', 'd' * 40),
            (self.pr, 'state', 'closed'),
            (self.pr['base']['repo'], 'full_name', 'other/kernel'),
        )
        for record, key, value in cases:
            with self.subTest(key=key, value=value):
                previous = record[key]
                record[key] = value
                # WHEN: the trusted resolver considers that run and current PR.
                result, outputs = self.run_step(self.resolver())
                record[key] = previous
                # THEN: no posting target escapes the read-only resolver.
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(outputs, {})

    def test_pull_request_identity_ignores_authored_run_names(self):
        self.run.update(event='pull_request', head_sha=self.sha, head_branch='feature',
                        display_title='Untrusted PR title', pull_requests=[{'number': 42}])
        self.run['head_repository'] = {'full_name': 'contributor/kernel', 'owner': {'login': 'contributor'}}
        for association in ([{'number': 42}], []):
            with self.subTest(association=association):
                self.run['pull_requests'] = association
                result, outputs = self.run_step(self.resolver())
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(outputs['number'], '42')
        self.pr['head']['repo']['full_name'] = 'different-contributor/kernel'
        result, outputs = self.run_step(self.resolver())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(outputs, {})

    def test_posting_serializes_by_pr_and_rechecks_current_head(self):
        for name in ('post-comment', 'post-failure-comment'):
            job = self.post['jobs'][name]
            self.assertEqual(job['needs'], 'resolve')
            self.assertEqual(job['concurrency'], {
                'group': 'bench-comment-${{ needs.resolve.outputs.number }}',
                'cancel-in-progress': False,
            })
            for current_sha in (self.sha, 'd' * 40):
                with self.subTest(job=name, current_sha=current_sha):
                    self.pr['head']['sha'] = current_sha
                    result, outputs = self.run_step(job['steps'][0])
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(outputs, {'number': '42'} if current_sha == self.sha else {'skip': 'true'})

    def test_report_is_bounded_regular_comment_data_with_a_stable_marker(self):
        step = next(step for step in self.post['jobs']['post-comment']['steps']
                    if step.get('name') == 'Validate benchmark comment data')
        report = self.root / 'report.md'
        for body, accepted in (('<!-- delta-kernel-bench-comment -->\nResults\n', True),
                               ('Unmarked result\n', False), ('', False),
                               ('<!-- delta-kernel-bench-comment -->\n' + 'x' * 65000, False)):
            with self.subTest(accepted=accepted, size=len(body)):
                report.write_text(body)
                result, _ = self.run_step(step, REPORT_FILE=str(report))
                self.assertEqual(result.returncode == 0, accepted, result.stderr)
        link = self.root / 'report-link.md'
        link.symlink_to(report)
        result, _ = self.run_step(step, REPORT_FILE=str(link))
        self.assertNotEqual(result.returncode, 0)


if __name__ == '__main__':
    unittest.main()
