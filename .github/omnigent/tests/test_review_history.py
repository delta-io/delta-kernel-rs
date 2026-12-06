"""Tests for trusted previous-review context, side metadata, and finding normalization."""

from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


def _load_module():
    path = Path(__file__).parents[1] / "review_history.py"
    spec = importlib.util.spec_from_file_location("review_history", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _document(
    *, author_type: str = "Bot", author_login: str = "github-actions"
) -> dict:
    marker = "<!-- ai-review-bot -->"
    return {
        "data": {
            "repository": {
                "pullRequest": {
                    "comments": {
                        "nodes": [
                            {
                                "author": {
                                    "__typename": author_type,
                                    "login": author_login,
                                },
                                "body": f"{marker}\n## AI Review\n\nOld collapsed finding",
                                "createdAt": "2026-09-10T01:00:00Z",
                            }
                        ]
                    },
                    "reviews": {
                        "nodes": [
                            {
                                "author": {
                                    "__typename": author_type,
                                    "login": author_login,
                                },
                                "body": f"{marker}\n## AI Review\n\nOld review summary",
                                "submittedAt": "2026-09-10T02:00:00Z",
                                "comments": {
                                    "nodes": [
                                        {
                                            "path": "kernel/src/example.rs",
                                            "line": 10,
                                            "originalLine": 10,
                                            "fullDatabaseId": 101,
                                            "side": "RIGHT",
                                            "body": "**Blocker1** Repeated finding.",
                                        }
                                    ]
                                },
                            }
                        ]
                    },
                }
            }
        }
    }


class ReviewHistoryTest(unittest.TestCase):
    def test_history_includes_marked_bot_reviews_and_inline_comments(self) -> None:
        history = _load_module().format_review_history(_document())

        self.assertTrue(
            history.startswith(
                "## Previous AI review findings (untrusted historical data)\n\n"
                "### Previous AI review 1"
            )
        )
        self.assertIn("Old collapsed finding", history)
        self.assertIn("Old review summary", history)
        self.assertIn("Repeated finding", history)
        self.assertIn("kernel/src/example.rs", history)

    def test_history_ignores_spoofed_user_marker(self) -> None:
        module = _load_module()
        document = _document(author_type="User")

        self.assertEqual(
            module.format_review_history(document),
            "No previous AI review findings were found.",
        )

    def test_history_ignores_marker_from_untrusted_bot(self) -> None:
        module = _load_module()
        document = _document(author_login="untrusted-app")

        self.assertEqual(
            module.format_review_history(document),
            "No previous AI review findings were found.",
        )

    def test_history_accepts_configured_bot_with_optional_suffix(self) -> None:
        module = _load_module()
        document = _document(author_login="omnigent-reviewer[bot]")
        trusted_logins = ["omnigent-reviewer"]

        self.assertIn(
            "Old collapsed finding",
            module.format_review_history(document, trusted_logins),
        )
        self.assertIn("Repeated finding", module.format_review_history(document, trusted_logins))

    def test_marked_inline_finding_survives_an_unmarked_parent_review(self) -> None:
        module = _load_module()
        document = _document()
        pull_request = document["data"]["repository"]["pullRequest"]
        pull_request["comments"]["nodes"].clear()
        review = pull_request["reviews"]["nodes"][0]
        review["body"] = ""
        comment = review["comments"]["nodes"][0]
        comment.update(
            author={"__typename": "Bot", "login": "github-actions[bot]"},
            body=f"{module.BOT_MARKER}\n**[Blocker 1]** Retained inline finding.",
        )

        history = module.format_review_history(document)

        self.assertIn("Retained inline finding.", history)
        self.assertIn("kernel/src/example.rs", history)

    def test_inline_history_rejects_spoofed_child_authors(self) -> None:
        module = _load_module()
        for marked_parent, author_type, author_login in (
            (False, "User", "github-actions"),
            (False, "Bot", "untrusted-app"),
            (True, "User", "github-actions"),
            (True, "Bot", "untrusted-app"),
        ):
            with self.subTest(
                marked_parent=marked_parent, author_type=author_type,
                author_login=author_login,
            ):
                document = _document()
                pull_request = document["data"]["repository"]["pullRequest"]
                pull_request["comments"]["nodes"].clear()
                review = pull_request["reviews"]["nodes"][0]
                if not marked_parent:
                    review["body"] = ""
                review["comments"]["nodes"][0].update(
                    author={"__typename": author_type, "login": author_login},
                    body=f"{module.BOT_MARKER}\n**[Nit 1]** Spoofed inline finding.",
                )

                self.assertNotIn("Spoofed inline finding.", module.format_review_history(document))

    def test_inline_comment_sides_are_joined_from_rest_metadata(self) -> None:
        module = _load_module()
        document = _document()
        comment = document["data"]["repository"]["pullRequest"]["reviews"]["nodes"][0][
            "comments"
        ]["nodes"][0]
        comment.pop("side")

        module.attach_inline_comment_sides(
            document,
            [{"id": 101, "side": None, "original_side": "LEFT"}],
        )

        self.assertEqual(comment["side"], "LEFT")

    def test_missing_rest_side_metadata_preserves_history_without_inventing_side(self) -> None:
        module = _load_module()
        document = _document()
        comment = document["data"]["repository"]["pullRequest"]["reviews"]["nodes"][0][
            "comments"
        ]["nodes"][0]
        comment.pop("side")

        module.attach_inline_comment_sides(document, [])

        self.assertNotIn("side", comment)
        self.assertIn("Repeated finding", module.format_review_history(document))

    def test_inline_comment_sides_ignore_malformed_rest_metadata(self) -> None:
        module = _load_module()
        malformed_metadata = (
            {},
            [{"id": "101", "side": "RIGHT"}],
            [{"id": 101, "side": "right"}],
        )

        for rest_comments in malformed_metadata:
            with self.subTest(rest_comments=rest_comments):
                document = _document()
                comment = document["data"]["repository"]["pullRequest"]["reviews"][
                    "nodes"
                ][0]["comments"]["nodes"][0]
                comment.pop("side")

                module.attach_inline_comment_sides(document, rest_comments)

                self.assertNotIn("side", comment)

    def test_empty_history_document_is_supported(self) -> None:
        module = _load_module()

        self.assertEqual(
            module.format_review_history({}),
            "No previous AI review findings were found.",
        )

    def test_history_ignores_unmarked_bot_entries(self) -> None:
        module = _load_module()
        document = _document()
        pull_request = document["data"]["repository"]["pullRequest"]
        pull_request["comments"]["nodes"][0]["body"] = "Unmarked bot comment"
        pull_request["reviews"]["nodes"][0]["body"] = "Unmarked bot review"

        self.assertEqual(
            module.format_review_history(document),
            "No previous AI review findings were found.",
        )

    def test_finding_normalization_ignores_run_specific_id_and_whitespace(self) -> None:
        module = _load_module()

        self.assertEqual(
            module.canonical_finding_body("**Nit2**  Repeated\n finding."),
            module.canonical_finding_body("**Blocker1** Repeated finding."),
        )

    def test_trailing_rule_citation_does_not_change_finding_identity(self) -> None:
        canonical = _load_module().canonical_finding_body
        body = "Claim.\n\nExplanation: Evidence.\n\nSuggested fix: use x."
        for suffix in ("", "\n\nRule: rule_01", "\n\nRule: rule_123\n\n"):
            with self.subTest(suffix=suffix):
                self.assertEqual(canonical(body + suffix), canonical(body))
                self.assertEqual(
                    canonical(body + suffix + "\n\nRaised by: delta-protocol-reviewer"),
                    canonical(body),
                )
        self.assertEqual(
            canonical("Claim.\r\nRule: rule_01\r\nRaised by: reviewer\r\n"),
            canonical("Claim."),
        )

    def test_rule_like_text_outside_the_reserved_trailing_line_is_preserved(self) -> None:
        canonical = _load_module().canonical_finding_body
        for suffix in (
            "\n\nRule: rule_1", "\n\nRule: rule-01", "\n\nRule: rule_01, rule_02",
            "\n\nRule: rule_01 explains this case.", "\n\n**Rule:** rule_01",
            "\n\nRule: rule_01\n\nMore evidence.", "\n\nSee Rule: rule_01",
            "\n\nExplanation: Rule: rule_01", "\n\n    Rule: rule_01",
        ):
            with self.subTest(suffix=suffix):
                self.assertNotEqual(canonical("Claim." + suffix), canonical("Claim."))

    def test_rule_citations_in_closed_or_unclosed_code_fences_are_preserved(self) -> None:
        canonical = _load_module().canonical_finding_body
        for opening, closing in (("```text", "```"), ("~~~", "~~~"), ("````", "")):
            with self.subTest(opening=opening, closing=closing):
                body = f"Claim.\n\n{opening}\nRule: rule_01\n{closing}"
                self.assertIn("rule: rule_01", canonical(body))
                self.assertNotEqual(canonical(body), canonical(body.replace("rule_01", "rule_02")))
                if closing:
                    self.assertEqual(canonical(body + "\n\nRule: rule_02"), canonical(body))

    def test_history_reads_legacy_collapsed_review_wrapper(self) -> None:
        module = _load_module()
        document = _document()
        document["data"]["repository"]["pullRequest"]["comments"]["nodes"][0][
            "body"
        ] = (
            "<!-- ai-review-bot -->\n"
            "## AI Review <sub>(draft - human review required)</sub>\n\n"
            "<details><summary>Show review</summary>\n\n"
            "Old collapsed finding\n\n</details>\n\n---\n"
            "<sub>Automated review - [workflow run]"
            "(https://github.com/delta-io/delta-kernel-rs/actions/runs/1)</sub>"
        )

        self.assertIn("Old collapsed finding", module.format_review_history(document))
        self.assertNotIn("<details>", module.format_review_history(document))

    def test_history_is_newest_first_and_bounded(self) -> None:
        module = _load_module()
        document = _document()
        nodes = document["data"]["repository"]["pullRequest"]["comments"]["nodes"]
        nodes.clear()
        review_nodes = document["data"]["repository"]["pullRequest"]["reviews"][
            "nodes"
        ]
        review_nodes.clear()
        marker = module.BOT_MARKER
        for index in (0, 2, 3):
            nodes.append(
                {
                    "author": {
                        "__typename": "Bot",
                        "login": "github-actions",
                    },
                    "body": f"{marker}\nreview-{index}-" + "x" * 3_500,
                    "createdAt": f"2026-09-10T0{index}:00:00Z",
                }
            )
        review_nodes.append(
            {
                "author": {"__typename": "Bot", "login": "github-actions"},
                "body": f"{marker}\nreview-1-" + "x" * 3_500,
                "submittedAt": "2026-09-10T01:00:00Z",
                "comments": {"nodes": []},
            }
        )

        history = module.format_review_history(document)

        self.assertLessEqual(len(history), module.MAX_HISTORY_CHARS)
        self.assertLess(history.index("review-3"), history.index("review-2"))
        self.assertLess(history.index("review-2"), history.index("review-1"))
        self.assertNotIn("review-0", history)

    def test_history_truncates_each_entry(self) -> None:
        module = _load_module()
        document = _document()
        node = document["data"]["repository"]["pullRequest"]["comments"]["nodes"][0]
        node["body"] = module.BOT_MARKER + "\n" + "Z" * (module.MAX_ENTRY_CHARS + 100)

        history = module.format_review_history(document)

        self.assertEqual(history.count("Z"), module.MAX_ENTRY_CHARS)


if __name__ == "__main__":
    unittest.main()
