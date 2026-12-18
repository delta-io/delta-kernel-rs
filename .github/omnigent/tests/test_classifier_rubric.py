"""Check judgments and citations against fixed evidence without GitHub or a model."""

from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

from classifier_answers import PATH, answer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    from classifier.policy import Policy, recommendation
    from classifier.rubric import (
        ConflictingJudgments, UnclearReadiness, judge, policy_inputs, validate,
    )
finally:
    sys.path.pop(0)

SOURCES = {"files": {PATH: "https://example.org/file"}, "discussion": ["https://example.org/pr"],
           "areas": ["kernel"], "projects": ["kernel"]}
PACKET = {"files": [{"path": PATH}], "gaps": []}


def count(result):
    return recommendation(policy_inputs(result), Policy(), author_write_access=True,
                          lines_changed=2)["reviewer_count"]


class RubricTest(unittest.TestCase):
    def test_remaining_work_does_not_change_the_reviewer_count(self):
        for rating in (None, 5, 4, 3, 2, 1):
            value = answer(complexity=5)
            value["kaizen"]["rating"] = rating
            if rating != 1:
                value["kaizen"].update(blockers=["Verify the return code"],
                                       path_to_automerge=["Assert EINVAL for invalid paths"])
            with self.subTest(rating=rating):
                self.assertEqual(count(judge(PACKET, SOURCES, Mock(return_value=value))), 2)

    def test_security_review_preserves_higher_ratings_and_applies_once(self):
        for status in ("sensitive", "uncertain"):
            for rating in (1, 2, 3, 4, 5, None):
                with self.subTest(status=status, rating=rating):
                    # GIVEN: The model proposes an action before the security floor applies.
                    reply = answer(security=status)
                    action = "Check the input validation."
                    reply["kaizen"].update(rating=rating, path_to_automerge=[action])
                    reason = reply["kaizen"]["security"]["reason"]
                    review = "Human security review is required. " + reason

                    # WHEN: The caller checks the saved judgment a second time.
                    result = judge(PACKET, SOURCES, Mock(return_value=reply))
                    self.assertEqual(validate(result, SOURCES), result)

                    # THEN: Each status requires review but only uncertainty lowers confidence.
                    work = result["kaizen"]
                    self.assertEqual(count(result), 1)
                    self.assertEqual(work["rating"], 3 if rating in (1, 2) else rating)
                    self.assertEqual(work["discussion"], "needed")
                    self.assertEqual(work["blockers"], [review])
                    if status == "uncertain":
                        self.assertEqual(work["confidence"], "low")
                        self.assertEqual(work["path_to_automerge"], [action, review])
                    else:
                        self.assertEqual(work["confidence"], "high")
                        self.assertEqual(work["path_to_automerge"],
                                         ["Security review required. Ineligible for automerge."])

    def test_repeated_validation_preserves_the_response_and_adds_each_gap_once(self):
        reply = answer(security="uncertain")
        call = Mock(return_value=reply)
        packet = dict(PACKET, gaps=["Check status unavailable"])
        for _ in range(2):
            result = judge(packet, SOURCES, call)
            self.assertEqual(result["kaizen"]["limitations"], packet["gaps"])
            self.assertEqual(reply, answer(security="uncertain"))

    def test_invalid_fields_and_citations_fail_without_retry(self):
        discussion = dict(path="", url=SOURCES["discussion"][0], reason="The author explains.")
        for message, edit in (
            ("Invalid assessment field", lambda a: a["change"].pop("uncertainty")),
            ("Invalid assessment field", lambda a: a["change"].update(risk=True)),
            ("Invalid assessment field", lambda a: a["change"].update(complexity=6)),
            ("Invalid assessment field", lambda a: a["change"].update(persisted_data=1)),
            ("Invalid assessment field", lambda a: a["change"].update(public_api="maybe")),
            ("Invalid assessment field", lambda a: a["kaizen"].update(rating=True)),
            ("Invalid assessment field", lambda a: a["kaizen"]["security"].update(status="bad")),
            ("Unsupported citation", lambda a: a["evidence"]["risk"].update(reason="...")),
            ("Unsupported citation", lambda a: a["evidence"]["risk"].update(path="old.rs")),
            ("Unsupported citation", lambda a: a["evidence"]["risk"].update(url="bad")),
            ("Change scores need code evidence", lambda a: a["evidence"].update(risk=discussion)),
            ("Security status needs code evidence",
             lambda a: a["kaizen"]["security"].update(evidence=[discussion])),
            ("Unresolved engineering work", lambda a: a["kaizen"].update(questions=["Ready?"])),
            ("Unresolved engineering work", lambda a: a["kaizen"].update(discussion="needed")),
            ("Missing action or verification",
             lambda a: a["kaizen"].update(rating=2, blockers=["Run a test"])),
        ):
            value = answer()
            edit(value)
            call = Mock(return_value=value)
            with self.subTest(answer=value), self.assertRaisesRegex(ValueError, message):
                judge(PACKET, SOURCES, call)
            call.assert_called_once()

    def test_incomplete_assessments_fail_without_retry(self):
        for fields in (dict(areas=["other"]), dict(projects=["other"]), dict(questions=["?"] * 5),
                       dict(participants=[" "]), dict(summary=" "), dict(rationale=""),
                       dict(evidence=[]), dict(security={"reason": ""}),
                       dict(security={"evidence": []})):
            value = answer()
            if "security" in fields:
                value["kaizen"]["security"].update(fields["security"])
            else:
                value["kaizen"].update(fields)
            call = Mock(return_value=value)
            with self.subTest(fields=fields), self.assertRaisesRegex(
                    ValueError, "Incomplete assessment"):
                judge(PACKET, SOURCES, call)
            call.assert_called_once()

    def test_discussion_can_support_remaining_work_and_supplement_security_evidence(self):
        reply = answer()
        discussion = dict(path="", url=SOURCES["discussion"][0], reason="The author explains.")
        reply["kaizen"]["evidence"] = [discussion]
        reply["kaizen"]["security"]["evidence"].append(discussion)
        self.assertEqual(judge(PACKET, SOURCES, Mock(return_value=reply)), reply)

    def test_retry_cannot_change_any_reviewer_input(self):
        # GIVEN: The model calls the work settled with low confidence on a persisted change.
        first = answer(persisted_data=True)
        first["kaizen"]["confidence"] = "low"
        for changes in (dict(persisted_data=False), dict(risk=4), dict(complexity=2),
                        dict(uncertainty=3), dict(public_api="additive"),
                        dict(security="sensitive")):
            # WHEN: The second answer changes a score or flag, even one tied with a higher floor.
            second = answer(**({"persisted_data": True} | changes))
            call = Mock(side_effect=[first, second])

            # THEN: No count can be derived from the conflicting answers.
            with self.subTest(changes=changes), self.assertRaises(ConflictingJudgments):
                judge(PACKET, SOURCES, call)

    def test_retry_keeps_the_complete_second_answer_when_only_readiness_changes(self):
        for confidence in ("low", "medium"):
            with self.subTest(confidence=confidence):
                # GIVEN: Only the readiness judgment needs clarification.
                first = answer(persisted_data=True)
                first["kaizen"]["confidence"] = confidence
                second = answer(persisted_data=True)
                second["evidence"]["persisted_data"]["reason"] = "Writes a new field."
                call = Mock(side_effect=[first, second])

                # WHEN: A stateless model receives the earlier judgment with the evidence.
                result = judge(PACKET, SOURCES, call)

                # THEN: The complete second answer is usable without altering the original packet.
                self.assertEqual(count(result), 2)
                self.assertEqual(result, second)
                initial, retry = call.call_args_list
                self.assertNotIn("previous_judgment", initial.args[1])
                self.assertEqual(retry.args[1]["previous_judgment"],
                                 dict(change=policy_inputs(first), rating=1, confidence=confidence,
                                      blockers=[], path_to_automerge=[]))
                self.assertIn("untrusted", retry.args[0])

    def test_generic_readiness_request_gets_one_retry(self):
        first = answer()
        first["kaizen"].update(rating=2, blockers=["Low confidence in readiness"],
                               path_to_automerge=["Check readiness"])
        call = Mock(side_effect=[first, answer()])
        self.assertEqual(judge(PACKET, SOURCES, call)["kaizen"]["rating"], 1)
        self.assertEqual(call.call_count, 2)

    def test_concrete_readiness_check_needs_no_retry(self):
        vague = "Low confidence in readiness"
        specific = "Missing coverage undermines confidence in the readiness-state transition"
        for blockers, action in (([specific], "Assert readiness stays false until initialization"),
                                 ([vague], "Test the readiness endpoint before initialization"),
                                 ([vague, specific], "Check readiness")):
            reply = answer()
            reply["kaizen"].update(rating=2, blockers=blockers, path_to_automerge=[action])
            call = Mock(return_value=reply)
            with self.subTest(blockers=blockers, action=action):
                self.assertEqual(judge(PACKET, SOURCES, call)["kaizen"]["rating"], 2)
                call.assert_called_once()

    def test_retry_must_resolve_readiness_and_cite_supplied_evidence(self):
        first = answer()
        first["kaizen"].update(rating=2, blockers=["Low confidence in readiness"],
                               path_to_automerge=["Check readiness"])
        invalid = answer()
        invalid["kaizen"]["evidence"][0]["path"] = "another.rs"
        for retry, error, message in ((first, UnclearReadiness, ""),
                                      (invalid, ValueError, "Unsupported citation")):
            call = Mock(side_effect=[first, retry])
            with self.subTest(retry=retry), self.assertRaisesRegex(error, message):
                judge(PACKET, SOURCES, call)
            self.assertEqual(call.call_count, 2)
