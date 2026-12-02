"""Check that workflow wiring preserves fresh validation and every required matrix leg."""

from pathlib import Path
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = yaml.safe_load((ROOT / '.github/workflows/build.yml').read_text())
REUSED_JOBS = ('docs', 'build', 'test', 'miri')
FRESH = "steps.reused.outcome != 'success'"


def evaluate_guard(expression, outcome, reuse, config='all-features', *,
                   event='merge_group', preflight='success', source='verified-proof'):
    """Evaluate the actual authorization and work guards; implicit status checks are separate."""
    authorization = next(s for s in WORKFLOW['jobs']['docs']['steps']
                         if s.get('id') == 'reused')['if']
    values = [('github.event_name', event), ('needs.ci-reuse.result', preflight),
              ('needs.ci-reuse.outputs.source', source), ('steps.ci-reuse.outcome', outcome),
              ('steps.ci-reuse.outputs.reuse', reuse), ('matrix.config', config)]

    def evaluate(value):
        value = value.removeprefix('${{').removesuffix('}}').strip()
        for name, replacement in values:
            value = value.replace(name, repr(replacement))
        value = value.replace('always()', 'True').replace('&&', ' and ').replace('||', ' or ')
        return eval(' '.join(value.split()), {'__builtins__': {}}, {})

    authorized = evaluate(authorization)
    expression = expression.replace('steps.reused.outcome',
                                    repr('success' if authorized else 'skipped'))
    return evaluate(expression)


class WorkflowTest(unittest.TestCase):
    def test_preflight_executes_immutable_base_with_read_only_permissions(self):
        job = WORKFLOW['jobs']['ci-reuse']
        self.assertEqual(job['if'], "github.event_name == 'merge_group'")
        checkout = job['steps'][0]
        self.assertEqual(checkout['with']['ref'], '${{ github.event.merge_group.base_sha }}')
        self.assertFalse(checkout['with']['persist-credentials'])
        self.assertEqual(WORKFLOW['permissions'],
                         {'contents': 'read', 'actions': 'read', 'pull-requests': 'read'})
        self.assertIn('source=', job['steps'][1]['run'])

    def test_proof_failure_does_not_skip_dependent_matrix_jobs(self):
        for name in REUSED_JOBS:
            with self.subTest(job=name):
                job = WORKFLOW['jobs'][name]
                self.assertEqual(job['needs'], 'ci-reuse')
                self.assertEqual(job['if'], '${{ !cancelled() }}')
                self.assertNotIn('reuse.outputs', job['if'])

    def test_guard_failure_and_missing_output_run_every_heavy_step(self):
        # GIVEN: the verifier may fail after writing outputs, or never produce an output.
        for name in REUSED_JOBS:
            steps = WORKFLOW['jobs'][name]['steps']
            marker = next(i for i, s in enumerate(steps)
                          if s.get('name', '').startswith('CI result identity '))
            for step in steps[marker + 2:]:
                expression = step.get('if', '')
                with self.subTest(job=name, step=step.get('name', step.get('uses'))):
                    self.assertIn(FRESH, expression)
                    # WHEN: source verification fails, including a partial true output.
                    for outcome in ('failure', 'cancelled', 'skipped', ''):
                        for output in ('true', 'false', ''):
                            for config in ('all-features', 'no-declarative-plans'):
                                selected = ('all-features' not in expression
                                            and 'no-declarative-plans' not in expression
                                            or f"'{config}'" in expression)
                                # THEN: all originally selected work remains enabled.
                                self.assertEqual(evaluate_guard(expression, outcome, output, config),
                                                 selected)
                    for output in ('false', '', 'True'):
                        for config in ('all-features', 'no-declarative-plans'):
                            selected = ('all-features' not in expression
                                        and 'no-declarative-plans' not in expression
                                        or f"'{config}'" in expression)
                            self.assertEqual(evaluate_guard(expression, 'success', output, config),
                                             selected)
                    self.assertFalse(evaluate_guard(expression, 'success', 'true'))

    def test_untrusted_helper_success_cannot_authorize_skipping_work(self):
        # GIVEN: a PR-controlled helper reports success and reuse=true without trusted evidence.
        cases = [{'event': 'pull_request'}, {'event': 'push'}, {'source': ''},
                 *({'preflight': result} for result in ('failure', 'skipped', 'cancelled', ''))]
        for name in REUSED_JOBS:
            steps = WORKFLOW['jobs'][name]['steps']
            authorization = next(i for i, step in enumerate(steps) if step.get('id') == 'reused')
            for step in steps[authorization + 1:]:
                for case in cases:
                    for config in ('all-features', 'no-declarative-plans'):
                        with self.subTest(job=name, step=step.get('name', step.get('uses')),
                                          case=case, config=config):
                            expression = step['if']
                            selected = ('all-features' not in expression
                                        and 'no-declarative-plans' not in expression
                                        or f"'{config}'" in expression)
                            # WHEN/THEN: immutable GitHub contexts still require normal work.
                            self.assertEqual(evaluate_guard(expression, 'success', 'true',
                                                             config, **case), selected)

    def test_identity_requires_success_and_precedes_caches_and_pr_execution(self):
        for name in REUSED_JOBS:
            job = WORKFLOW['jobs'][name]
            steps = job['steps']
            guard = next(i for i, s in enumerate(steps) if s.get('id') == 'ci-reuse')
            marker = steps[guard + 1]
            with self.subTest(job=name):
                self.assertTrue(steps[guard]['continue-on-error'])
                self.assertEqual(steps[guard]['timeout-minutes'], 1)
                self.assertEqual(steps[guard]['shell'], 'bash')
                self.assertIn('python -I .github/scripts/ci_reuse.py job', steps[guard]['run'])
                self.assertIn("needs.ci-reuse.result == 'success'",
                              steps[guard]['env']['CI_REUSE_SOURCE'])
                self.assertEqual(steps[guard + 2]['id'], 'reused')
                self.assertEqual(steps[guard + 2]['run'], ':')
                self.assertNotIn('continue-on-error', steps[guard + 2])
                self.assertEqual(marker['if'],
                                 "steps.ci-reuse.outcome == 'success' && "
                                 "steps.ci-reuse.outputs.identity != ''")
                for step in steps[:guard]:
                    self.assertNotIn('Swatinem/rust-cache@', step.get('uses', ''))
                    self.assertNotIn('cargo ', step.get('run', ''))
                checkout = next(i for i, s in enumerate(steps)
                                if s.get('uses', '').startswith('actions/checkout@'))
                compiler = next(i for i, s in enumerate(steps)
                                if s.get('uses', '').startswith('actions-rust-lang/')
                                or s.get('name') == 'Install Miri')
                self.assertLess(compiler, checkout)
                self.assertLess(checkout, guard)
                self.assertEqual(job['env']['RUSTUP_TOOLCHAIN'],
                                 'nightly' if name == 'miri' else 'stable')

    def test_required_matrix_contexts_and_coverage_selection_are_preserved(self):
        jobs = WORKFLOW['jobs']
        self.assertEqual(jobs['build']['strategy']['matrix']['os'],
                         ['macOS-latest', 'ubuntu-24.04-arm', 'ubuntu-latest', 'windows-latest'])
        self.assertEqual(jobs['test']['strategy']['matrix']['config'],
                         ['all-features', 'no-declarative-plans'])
        self.assertEqual(jobs['test']['name'],
                         "test (${{ matrix.os }}${{ matrix.config == "
                         "'no-declarative-plans' && ', no-decl' || '' }})")
        self.assertEqual(jobs['miri']['strategy']['matrix']['partition'], [1, 2, 3, 4, 5])
        self.assertEqual(jobs['miri']['name'], 'Miri (shard ${{ matrix.partition }}/5)')
        for name in ('build', 'test'):
            self.assertEqual(jobs[name]['runs-on'], '${{ matrix.os }}')
        steps = jobs['test']['steps']
        guard = next(s for s in steps if s.get('id') == 'ci-reuse')
        self.assertIn('--ffi-changed "$FFI_CHANGED"', guard['run'])
        self.assertEqual(guard['env']['FFI_CHANGED'], '${{ steps.filter.outputs.ffi }}')
        self.assertTrue(any(s.get('id') == 'filter' for s in steps))

    def test_post_merge_caches_and_unsupported_jobs_remain_fresh(self):
        for name in ('ffi_test', 'msrv', 'msrv-run-tests', 'format', 'coverage'):
            job = WORKFLOW['jobs'][name]
            with self.subTest(job=name):
                self.assertNotIn('needs', job)
                self.assertFalse(any(s.get('id') == 'ci-reuse' for s in job['steps']))
        for name in (*REUSED_JOBS, 'ffi_test', 'msrv', 'msrv-run-tests', 'coverage'):
            for step in WORKFLOW['jobs'][name]['steps']:
                if step.get('uses', '').startswith('Swatinem/rust-cache@'):
                    self.assertIn("github.event_name == 'push' && "
                                  "github.ref == 'refs/heads/main'", step['with']['save-if'])
        benchmark = yaml.safe_load((ROOT / '.github/workflows/benchmark.yml').read_text())
        self.assertEqual(benchmark['jobs']['warm-bench-cache']['if'],
                         "github.event_name == 'push' && github.ref == 'refs/heads/main'")
        triggers = WORKFLOW.get('on', WORKFLOW.get(True))
        self.assertEqual(triggers['push']['branches'], ['main', 'release/**'])
        self.assertIn('pull_request', triggers)
        self.assertIn('merge_group', triggers)


if __name__ == '__main__':
    unittest.main()
