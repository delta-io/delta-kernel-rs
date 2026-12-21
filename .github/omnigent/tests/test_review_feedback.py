"""Tests for offline aggregation of AI review finding reactions and replies."""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    import review_feedback
    from review_feedback import (
        aggregate_feedback,
        extract_agents,
        extract_rules,
        format_feedback_report,
        is_ai_inline_finding,
    )
    from review_publish import BOT_MARKER, FINDING_FEEDBACK_FOOTER, format_finding
finally:
    sys.path.pop(0)

HEAD_SHA = "1" * 40
MAIN_URL = "https://github.com/delta-io/delta-kernel-rs/pull/1#issuecomment-1"


def _published_finding(
    comment_id: int,
    body_text: str,
    *,
    login: str = "github-actions[bot]",
    up: int = 0,
    down: int = 0,
    eyes: int = 0,
) -> dict:
    formatted = format_finding(
        {"id": "ShouldFix1", "body": body_text},
        head_sha=HEAD_SHA,
        main_url=MAIN_URL,
    )
    return {
        "id": comment_id,
        "in_reply_to_id": None,
        "user": {"login": login, "type": "Bot"},
        "body": f'{BOT_MARKER}\n<!-- ai-review-finding {{"id":"ShouldFix1"}} -->\n{formatted}',
        "reactions": {"+1": up, "-1": down, "eyes": eyes},
    }


def _reply(comment_id: int, parent_id: int, body: str, *, user_type: str = "User") -> dict:
    return {
        "id": comment_id,
        "in_reply_to_id": parent_id,
        "user": {"login": "alice", "type": user_type},
        "body": body,
    }


class ReviewFeedbackTest(unittest.TestCase):
    def test_extracts_agents_from_footer_and_ignores_fenced_examples(self) -> None:
        # GIVEN: a finding with a fenced `Raised by:` example before its real publication footer.
        comment = _published_finding(
            1,
            "Claim.\n\n```markdown\nRaised by: example-fake-agent\n```\n\n"
            "Raised by: delta-protocol-reviewer, maintainer-codex-reviewer\n\nRule: rule_03",
        )

        # WHEN: extracting agents and cited rules.
        agents = extract_agents(comment["body"])
        rules = extract_rules(comment["body"])

        # THEN: attribution comes only from the publication footer and trailing rule is extracted.
        self.assertTrue(is_ai_inline_finding(comment))
        self.assertEqual(agents, ["delta-protocol-reviewer", "maintainer-codex-reviewer"])
        self.assertEqual(rules, ["rule_03"])

    def test_handles_footer_variants_and_feedback_only_footer(self) -> None:
        # GIVEN: legacy `<br>` footer, missing `Raised by:`, no feedback line, feedback-only footer.
        legacy_br = _published_finding(1, "Claim.\n\nRaised by: docs-reviewer\n\nRule: rule_07")
        legacy_br["body"] = legacy_br["body"].replace("</sub>\n<sub>", "</sub><br>\n<sub>")

        no_agents = _published_finding(2, "Claim.\n\nRule: rule_04")

        no_feedback = _published_finding(3, "Claim.\n\nRaised by: docs-reviewer\n\nRule: rule_05")
        no_feedback["body"] = no_feedback["body"].rsplit("\n<sub>Feedback:", 1)[0]

        feedback_only_body = (
            f"{BOT_MARKER}\n**[Nit 1]** Claim.\n\nRule: rule_02{FINDING_FEEDBACK_FOOTER}"
        )

        # WHEN / THEN: all four footer variants extract expected agents and rules.
        self.assertEqual(extract_agents(legacy_br["body"]), ["docs-reviewer"])
        self.assertEqual(extract_rules(legacy_br["body"]), ["rule_07"])
        self.assertEqual(extract_agents(no_agents["body"]), ["unknown"])
        self.assertEqual(extract_rules(no_agents["body"]), ["rule_04"])
        self.assertEqual(extract_agents(no_feedback["body"]), ["docs-reviewer"])
        self.assertEqual(extract_rules(no_feedback["body"]), ["rule_05"])
        self.assertEqual(extract_agents(feedback_only_body), ["unknown"])
        self.assertEqual(extract_rules(feedback_only_body), ["rule_02"])

    def test_extract_rules_ignores_prose_fenced_and_non_trailing_citations(self) -> None:
        # GIVEN: findings with trailing rule, prose/fenced mentions, and non-trailing rule line.
        with_trailing = _published_finding(
            1,
            "See Rule: rule_02 for context.\n\n```text\nRule: rule_04\n```\n\n"
            "Raised by: docs-reviewer\n\nRule: rule_01",
        )
        without_trailing = _published_finding(
            2,
            "See Rule: rule_02 for context.\n\n```text\nRule: rule_04\n```\n\n"
            "Raised by: docs-reviewer",
        )
        followed_by_text = _published_finding(
            3,
            "Claim.\n\nRule: rule_01\n\nTrailing explanation.\n\nRaised by: docs-reviewer",
        )

        # WHEN / THEN: only a standalone unfenced trailing Rule line counts as a citation.
        self.assertEqual(extract_rules(with_trailing["body"]), ["rule_01"])
        self.assertEqual(extract_rules(without_trailing["body"]), [])
        self.assertEqual(extract_rules(followed_by_text["body"]), [])

    def test_aggregates_reactions_and_non_bot_replies_by_agent_and_rule(self) -> None:
        # GIVEN: two trusted AI findings, non-bot and bot replies, and an unrelated human thread.
        comments = [
            _published_finding(10, "Claim A.\n\nRaised by: docs-reviewer", up=2, down=0, eyes=0),
            _published_finding(
                11,
                "Claim B.\n\nRaised by: delta-protocol-reviewer, maintainer-claude-reviewer\n\n"
                "Rule: rule_05",
                up=1,
                down=1,
                eyes=1,
            ),
            _reply(20, 10, "Fixed in abc1234."),
            _reply(21, 10, "Bot echo should be ignored.", user_type="Bot"),
            _reply(22, 11, "Prefer not to change this."),
            {
                "id": 30,
                "in_reply_to_id": None,
                "user": {"login": "bob", "type": "User"},
                "body": "Human comment",
                "reactions": {"+1": 5},
            },
        ]

        # WHEN: aggregating feedback and rendering the Markdown report.
        summary = aggregate_feedback(comments)
        report = format_feedback_report(summary)

        # THEN: exact totals, per-agent rows, and per-rule rows match.
        self.assertIn(
            "- Findings: 2 | +1: 3 | -1: 1 | eyes: 1 | Threads with replies: 2 (2 replies)",
            report,
        )
        self.assertIn("| `docs-reviewer` | 1 | 2 | 0 | 0 | 1 | 1 |", report)
        self.assertIn("| `delta-protocol-reviewer` | 1 | 1 | 1 | 1 | 1 | 1 |", report)
        self.assertIn("| `rule_05` | 1 | 1 | 1 | 1 | 1 | 1 |", report)

        # AND: when no rule is cited, `### By rule` is omitted.
        no_rule_report = format_feedback_report(aggregate_feedback([comments[0]]))
        self.assertNotIn("### By rule", no_rule_report)

    def test_trusted_login_normalization_and_marker_position(self) -> None:
        # GIVEN: bot comments with different logins and a body quoting BOT_MARKER mid-text.
        codecov = _published_finding(
            99, "Quoted.\n\nRaised by: docs-reviewer", login="codecov[bot]"
        )
        quoted_marker = {
            "id": 100,
            "in_reply_to_id": None,
            "user": {"login": "github-actions[bot]", "type": "Bot"},
            "body": f"Leading prose before {BOT_MARKER}",
        }

        # WHEN / THEN: login normalization is case-insensitive and strips `[bot]`, marker leads.
        self.assertFalse(is_ai_inline_finding(codecov))
        self.assertTrue(is_ai_inline_finding(codecov, trusted_logins=["CodeCov[bot]"]))
        self.assertTrue(
            is_ai_inline_finding(
                _published_finding(101, "Ok.\n\nRaised by: docs-reviewer"),
                trusted_logins=["github-actions[bot]"],
            )
        )
        self.assertFalse(is_ai_inline_finding(quoted_marker))

    def test_cli_outputs_json_extends_default_logins_and_rejects_non_list(self) -> None:
        # GIVEN: comment list mixing default github-actions and an extra app bot, plus non-list.
        mixed = [
            _published_finding(1, "A.\n\nRaised by: docs-reviewer", up=1),
            _published_finding(2, "B.\n\nRaised by: docs-reviewer", login="omnigent[bot]", up=2),
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            list_path = root / "comments.json"
            obj_path = root / "bad.json"
            list_path.write_text(json.dumps(mixed), encoding="utf-8")
            obj_path.write_text("{}", encoding="utf-8")

            # WHEN: invoking _main with --trusted-login omnigent --json.
            stdout = io.StringIO()
            argv = [
                "review_feedback.py",
                "--input", str(list_path),
                "--trusted-login", "omnigent",
                "--json",
            ]
            with patch.object(sys, "argv", argv), contextlib.redirect_stdout(stdout):
                review_feedback._main()

            # THEN: both default github-actions and additional omnigent findings are aggregated.
            parsed = json.loads(stdout.getvalue())
            self.assertEqual(parsed["totals"]["findings"], 2)
            self.assertEqual(parsed["totals"]["thumbs_up"], 3)

            # AND: non-list JSON input exits with SystemExit.
            with patch.object(sys, "argv", ["review_feedback.py", "--input", str(obj_path)]):
                with self.assertRaisesRegex(SystemExit, "must be a list"):
                    review_feedback._main()


if __name__ == "__main__":
    unittest.main()
