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
    from review_publish import BOT_MARKER
finally:
    sys.path.pop(0)


def _ai_comment(
    comment_id: int,
    *,
    agents: str = "maintainer-claude-reviewer",
    rule: str | None = None,
    up: int = 0,
    down: int = 0,
    eyes: int = 0,
) -> dict:
    rule_line = f"\n\nRule: {rule}" if rule else ""
    body = (
        f"{BOT_MARKER}\n"
        f"**[Should Fix 1]** Claim.{rule_line}\n\n---\n"
        f"<sub>Raised by: {agents} · Reviewed `12345678` · [AI Review](https://example.com)</sub>"
    )
    return {
        "id": comment_id,
        "in_reply_to_id": None,
        "user": {"login": "github-actions[bot]", "type": "Bot"},
        "body": body,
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
    def test_extracts_multiple_agents_and_rules(self) -> None:
        comment = _ai_comment(
            1,
            agents="delta-protocol-reviewer, maintainer-codex-reviewer",
            rule="rule_03",
        )
        self.assertTrue(is_ai_inline_finding(comment))
        self.assertEqual(
            extract_agents(comment["body"]),
            ["delta-protocol-reviewer", "maintainer-codex-reviewer"],
        )
        self.assertEqual(extract_rules(comment["body"]), ["rule_03"])

    def test_aggregates_reactions_and_non_bot_replies_by_agent_and_rule(self) -> None:
        comments = [
            _ai_comment(10, agents="docs-reviewer", up=2, down=0, eyes=0),
            _ai_comment(
                11,
                agents="delta-protocol-reviewer, maintainer-claude-reviewer",
                rule="rule_05",
                up=1,
                down=1,
                eyes=1,
            ),
            _reply(20, 10, "[🤖 + 🧑] Fixed in abc1234."),
            _reply(21, 10, "Bot echo should be ignored.", user_type="Bot"),
            _reply(22, 11, "Prefer not to change this."),
            # Unrelated human root thread must be ignored.
            {
                "id": 30,
                "in_reply_to_id": None,
                "user": {"login": "bob", "type": "User"},
                "body": "Human comment",
                "reactions": {"+1": 5},
            },
        ]
        summary = aggregate_feedback(comments)
        self.assertEqual(
            summary["totals"],
            {
                "findings": 2,
                "thumbs_up": 3,
                "thumbs_down": 1,
                "eyes": 1,
                "threads_with_replies": 2,
                "replies": 2,
                "ai_attributed_replies": 1,
            },
        )
        self.assertEqual(summary["by_agent"]["docs-reviewer"]["ai_attributed_replies"], 1)
        self.assertEqual(summary["by_agent"]["delta-protocol-reviewer"]["thumbs_down"], 1)
        self.assertEqual(summary["by_rule"]["rule_05"]["findings"], 1)

        report = format_feedback_report(summary)
        self.assertIn("## AI Review Feedback Summary", report)
        self.assertIn("`docs-reviewer`", report)
        self.assertIn("`rule_05`", report)

    def test_ignores_non_ai_bot_comments(self) -> None:
        unrelated_bot = {
            "id": 99,
            "in_reply_to_id": None,
            "user": {"login": "codecov[bot]", "type": "Bot"},
            "body": "Coverage report",
        }
        self.assertFalse(is_ai_inline_finding(unrelated_bot))
        self.assertEqual(aggregate_feedback([unrelated_bot])["totals"]["findings"], 0)


if __name__ == "__main__":
    unittest.main()
