"""Tests for offline aggregation of AI review finding reactions and replies."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from review_feedback import (
        aggregate_feedback,
        extract_agents,
        extract_rules,
        format_feedback_report,
        is_ai_inline_finding,
    )
    from review_publish import BOT_MARKER, format_finding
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
        "body": f"{BOT_MARKER}\n<!-- ai-review-finding {{\"id\":\"ShouldFix1\"}} -->\n{formatted}",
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
        # GIVEN: a published finding containing a fenced `Raised by:` example before its real footer.
        comment = _published_finding(
            1,
            "Claim.\n\n```markdown\nRaised by: example-fake-agent\n```\n\n"
            "Raised by: delta-protocol-reviewer, maintainer-codex-reviewer\n\nRule: rule_03",
        )

        # WHEN: extracting agents and cited rules.
        agents = extract_agents(comment["body"])
        rules = extract_rules(comment["body"])

        # THEN: attribution comes only from the publication footer and the trailing rule is extracted.
        self.assertTrue(is_ai_inline_finding(comment))
        self.assertEqual(agents, ["delta-protocol-reviewer", "maintainer-codex-reviewer"])
        self.assertEqual(rules, ["rule_03"])

    def test_extracts_agents_and_rules_with_legacy_br_footer(self) -> None:
        # GIVEN: a finding using the legacy `</sub><br>` footer format.
        comment = _published_finding(
            2,
            "Claim.\n\nRaised by: docs-reviewer\n\nRule: rule_07",
        )
        comment["body"] = comment["body"].replace("</sub>\n<sub>", "</sub><br>\n<sub>")

        # WHEN: extracting agents and rules from the legacy-formatted body.
        agents = extract_agents(comment["body"])
        rules = extract_rules(comment["body"])

        # THEN: both agent attribution and trailing rule citation are preserved.
        self.assertEqual(agents, ["docs-reviewer"])
        self.assertEqual(rules, ["rule_07"])

    def test_extract_rules_ignores_prose_and_fenced_mentions(self) -> None:
        # GIVEN: findings mentioning rules in prose/fences with and without a standalone trailing rule.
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

        # WHEN / THEN: only a standalone unfenced trailing Rule line counts as a citation.
        self.assertEqual(extract_rules(with_trailing["body"]), ["rule_01"])
        self.assertEqual(extract_rules(without_trailing["body"]), [])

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

        # THEN: totals, per-agent, and per-rule counts match only trusted AI inline findings.
        self.assertEqual(
            summary["totals"],
            {
                "findings": 2,
                "thumbs_up": 3,
                "thumbs_down": 1,
                "eyes": 1,
                "threads_with_replies": 2,
                "replies": 2,
            },
        )
        self.assertEqual(summary["by_agent"]["docs-reviewer"]["replies"], 1)
        self.assertEqual(summary["by_agent"]["delta-protocol-reviewer"]["thumbs_down"], 1)
        self.assertEqual(summary["by_rule"]["rule_05"]["findings"], 1)
        self.assertIn("## AI Review Feedback Summary", report)
        self.assertIn("`docs-reviewer`", report)
        self.assertIn("`rule_05`", report)

    def test_ignores_untrusted_bots_even_when_quoting_markers(self) -> None:
        # GIVEN: an untrusted bot comment that quotes both the bot marker and finding marker.
        unrelated_bot = _published_finding(99, "Quoted.\n\nRaised by: docs-reviewer", login="codecov[bot]")

        # WHEN / THEN: untrusted bot logins are excluded by default, and accepted only when trusted.
        self.assertFalse(is_ai_inline_finding(unrelated_bot))
        self.assertEqual(aggregate_feedback([unrelated_bot])["totals"]["findings"], 0)
        self.assertTrue(is_ai_inline_finding(unrelated_bot, trusted_logins=["codecov"]))


if __name__ == "__main__":
    unittest.main()
