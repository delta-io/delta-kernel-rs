"""Exercise complete child responses and the parent policy with synthetic Omnigent events."""

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).parents[1]))
try:
    from reviewer_result import observed_rules, validate_result, validate_reviewer_result
finally:
    sys.path.pop(0)

CONFIG = Path(__file__).parents[1] / "reviewer" / "config.yaml"
CLEAN = '{"findings":[],"coverage_gaps":[]}'
ALLOW = {"result": "ALLOW"}
DENY = {"result": "DENY", "reason": "invalid_result"}
CANDIDATE = {
    "path": "kernel/src/example.rs", "line": 8, "side": "RIGHT",
    "severity": "Should Fix", "scope": "in_scope", "rule_id": "LATEST_ACTION_PER_LOGICAL_FILE",
    "issue": "Ignores empty files.", "evidence": "Empty file paths disappear.",
    "fix": "Keep the empty files.",
}


def event(reply, agent="docs-reviewer", child_id="child-1"):
    return {
        "type": "tool_result", "target": "sys_session_send",
        "request_data": {
            "name": "sys_session_send", "tool": "sys_session_send",
            "args": {"agent": agent, "title": "Review", "conversation_id": child_id},
        },
        "data": {"result": reply},
    }


class ReviewerResultTest(unittest.TestCase):
    def test_clean_partial_and_coincident_findings_are_distinct(self):
        for findings, gaps in (
            ([], []),
            ([], ["A missing guide prevented a style check."]),
            ([CANDIDATE, dict(CANDIDATE, issue="Rows get duplicated.", rule_id=None)], []),
            ([dict(CANDIDATE, path=None, line=None, side=None, evidence="PR title.")], []),
            ([dict(CANDIDATE, side="LEFT", severity="Blocker", scope="uncertain")], ["No docs."]),
            ([dict(CANDIDATE, severity="Nit", scope="out_of_scope", rule_id="ATOMIC_COMMIT")], []),
        ):
            with self.subTest(findings=findings, gaps=gaps):
                reply = {"coverage_gaps": gaps, "findings": findings}
                self.assertEqual(validate_result(" \n" + json.dumps(reply) + "\t"), reply)

    def test_one_invalid_finding_invalidates_the_entire_reply(self):
        missing = CANDIDATE.copy()
        del missing["rule_id"]
        invalid = (
            None, missing, dict(CANDIDATE, reviewer="unknown"),
            *(
                dict(CANDIDATE, **{key: value})
                for key, values in {
                    "path": (None, "", "/root", "a/../b", "./kernel", "C:/bad", "x\x00y"),
                    "line": (None, True, 0, -1, 1.5, "2"),
                    "side": (None, "left", []),
                    "severity": ("ShouldFix", "Low", None),
                    "scope": ("", "maybe", {}),
                    "rule_id": ("rule_01", "A__B", "WORD", "BAD_ID ", "A_é", 12),
                    "issue": ("  ", 23), "fix": (None, ""), "evidence": ({}, "\n"),
                }.items()
                for value in values
            ),
        )
        for finding in invalid:
            with self.subTest(finding=finding), self.assertRaises(ValueError):
                validate_result(json.dumps({"findings": [CANDIDATE, finding], "coverage_gaps": []}))

    def test_exactly_one_complete_object_with_unique_keys_is_required(self):
        payload = json.dumps({"findings": [CANDIDATE], "coverage_gaps": []})
        for reply in (
            None, "", "[]", "null", "{}", CLEAN + CLEAN, "Done " + CLEAN, CLEAN + " done",
            f"```json\n{CLEAN}\n```", CLEAN[:-1], CLEAN.replace("[]", "null"),
            '{"findings":[]}', '{"findings":[],"coverage_gaps":[],"other":1}',
            '{"findings":[],"findings":[],"coverage_gaps":[]}',
            payload.replace('"line": 8', '"line": 9, "line": 8'),
            *[json.dumps({"findings": [], "coverage_gaps": value})
              for value in ([" "], [False], "gap", {}, None)],
        ):
            with self.subTest(reply=reply):
                with self.assertRaises(ValueError):
                    validate_result(reply)
                self.assertEqual(validate_reviewer_result(event(reply)), DENY)

    def test_configured_policy_checks_each_first_pass_role_but_leaves_other_events_alone(self):
        config = yaml.safe_load(CONFIG.read_text())
        policy = config["guardrails"]["policies"]["validate_reviewer_result"]
        self.assertEqual(policy["function"], "reviewer_result.validate_reviewer_result")
        for agent in config["tools"]["agents"]:
            with self.subTest(agent=agent):
                self.assertEqual(validate_reviewer_result(event(CLEAN, agent)), ALLOW)
                expected = ALLOW if agent == "disprove-reviewer" else DENY
                self.assertEqual(validate_reviewer_result(event("malformed", agent)), expected)

        receipt = dict(event("starting"), request_data={
            "name": "sys_session_send", "arguments": {"agent": "docs-reviewer"},
        })
        for other in (
            receipt, event("other", "unknown"), dict(event("input"), type="tool_call"),
            dict(event("source"), target="read_source_file"), {"type": "request"},
        ):
            self.assertEqual(validate_reviewer_result(other), ALLOW)

    def test_only_assigned_rules_contribute_to_observed_counts(self):
        # GIVEN: A repeated candidate, a general observation quoting a rule and an invented ID.
        for role, rule in (
            ("delta-protocol-reviewer", "ATOMIC_COMMIT"),
            ("maintainer-claude-reviewer", "CONFIRMED_LINT_FIX"),
            ("maintainer-codex-reviewer", "CONFIRMED_LINT_FIX"),
        ):
            valid = dict(CANDIDATE, rule_id=rule)
            reply = json.dumps({"coverage_gaps": [], "findings": [
                valid, valid, dict(valid, issue="Different defect."),
                dict(valid, rule_id=None, issue=f"Typo in {rule}."),
                dict(valid, rule_id="UNKNOWN_RULE"),
                dict(valid, rule_id="CONFIRMED_LINT_FIX" if rule == "ATOMIC_COMMIT"
                     else "ATOMIC_COMMIT"),
            ]})
            # WHEN: The trusted sender supplies a structurally valid reply.
            with self.subTest(role=role), patch("reviewer_result.record") as record:
                self.assertEqual(validate_reviewer_result(event(reply, role)), ALLOW)

                # THEN: Unsupported assignments lose credit without suppressing the findings.
                self.assertEqual(record.call_args.kwargs["rules"], {rule: 2})
                self.assertEqual(record.call_args.kwargs["unassigned"], 2)
                self.assertNotIn("UNKNOWN_RULE", str(record.call_args))

    def test_only_one_unambiguous_valid_attempt_supports_a_link(self):
        role = "delta-protocol-reviewer"
        reply = json.dumps({"findings": [CANDIDATE], "coverage_gaps": []})
        valid = event(reply, role)
        # GIVEN: Redelivery retains the child ID. A retry starts a fresh session.
        for attempts, count in (
            ([], 0), ([valid, valid], 1), ([valid, event(CLEAN, role)], 0),
            ([event("bad", role), event(reply, role, "retry")], 1),
            ([valid, event(reply, role, "retry")], 0), ([event(reply, role, None)], 0),
        ):
            with self.subTest(attempts=attempts), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "events"
                with patch.dict(os.environ, REVIEW_METRICS=str(path)):
                    # WHEN: The real hook sees every delivery before the publisher reads the log.
                    for attempt in attempts:
                        validate_reviewer_result(attempt)

                    # THEN: Never combine retries or trust an incomplete log.
                    key = (role, CANDIDATE["rule_id"])
                    self.assertEqual(observed_rules(), {key: count} if count else {})
                    with path.open("a") as stream:
                        stream.write("{")
                    self.assertEqual(observed_rules(), {})

    def test_validate_before_preview_and_identify_redelivery_separately_from_retry(self):
        # GIVEN: The preview ends in a string before the only serious finding.
        first = dict(CANDIDATE, evidence="x" * 13_000)
        last = dict(CANDIDATE, severity="Blocker")
        reply = json.dumps({"findings": [first, last], "coverage_gaps": ["Missing test."]})
        self.assertEqual(validate_result(reply)["findings"][-1], last)

        # WHEN: A malformed suffix gets redelivered, then a fresh retry returns valid JSON.
        with tempfile.TemporaryDirectory() as directory:
            metrics = Path(directory) / "events"
            with patch.dict(os.environ, REVIEW_METRICS=str(metrics)):
                for _ in range(2):
                    self.assertEqual(validate_reviewer_result(event(reply + "!")), DENY)
                self.assertEqual(validate_reviewer_result(event(reply, child_id="retry")), ALLOW)
                check = event("verdict", "disprove-reviewer", "checker-child")
                self.assertEqual(validate_reviewer_result(check), ALLOW)
            recorded = metrics.read_text()

        # THEN: Attempt IDs support deduplication without revealing child IDs, status or content.
        first, second, retry, checker = map(json.loads, recorded.splitlines())
        self.assertEqual(first, second)
        self.assertNotEqual(first["attempt"], retry["attempt"])
        self.assertFalse(first["valid"])
        self.assertIsNone(first["gaps"])
        self.assertTrue(retry["valid"])
        self.assertEqual(retry["gaps"], 1)
        self.assertEqual(retry["full"], len(reply))
        self.assertEqual(retry["preview"], 12_000)
        self.assertEqual(checker["event"], "checker")
        self.assertEqual(checker["full"], 7)
        self.assertNotEqual(checker["attempt"], retry["attempt"])
        for raw in ("child-1", "retry", "verdict", "Missing test.", CANDIDATE["issue"], "status"):
            self.assertNotIn(raw, recorded)
