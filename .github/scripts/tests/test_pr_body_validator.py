"""Keep authored PR text ASCII while accepting git-stack's generated adornments."""

import os
from pathlib import Path
import subprocess
import unittest

import yaml


class PrBodyValidatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflow = Path(__file__).resolve().parents[2] / 'workflows' / 'pr-body-validator.yml'
        cls.script = yaml.safe_load(workflow.read_text())['jobs']['validate-body']['steps'][0]['run']

    def validate(self, body):
        return subprocess.run(
            ['bash', '-c', self.script],
            env={**os.environ, 'EVENT_NAME': 'pull_request', 'PR_NUMBER': '1', 'PR_BODY': body},
            text=True,
            capture_output=True,
        )

    def test_only_known_generated_adornments_are_exempt(self):
        # GIVEN: the tool's delimited generated block followed by authored template prose.
        stack = (
            '## \U0001f95e Stacked PR\n'
            'Use this [link](https://github.com/example/repo/pull/1/files) to review incremental changes.\n'
            '- [branch](https://github.com/example/repo/pull/1) \u2190 _this PR_\n'
            '\n---------\n'
        )
        prose = '## What changes\n\nASCII behavior.\n\n## How do you know it works?\n\nVerified.\n'
        # WHEN/THEN: only the known renderer glyphs are accepted, wherever other text occurs.
        for body, passes in (
            (prose, True),
            (stack + prose, True),
            (stack + prose + 'caf\u00e9', False),
            (stack.replace('branch', 'br\u00e1nch') + prose, False),
            (stack.replace('\n---------\n', '\n') + prose, False),
            (stack + prose + ' \u2190 _this PR_', False),
            (stack.replace('Use this', '\U0001f600 Use this') + prose, False),
            ('prefix\n' + stack + prose, False),
            (prose + '\x1f', False),
        ):
            with self.subTest(body=body):
                result = self.validate(body)
                self.assertEqual(result.returncode == 0, passes, result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main()
