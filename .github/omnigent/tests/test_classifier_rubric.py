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
    from classifier.schema import EvidenceError, InvalidJudgment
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
            if rating is None:
                value["kaizen"].update(evidence=[], limitations=["Missing verification results"])
            elif rating != 1:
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
                    if rating is None:
                        reply["kaizen"]["limitations"] = ["Missing verification results"]
                    reason = reply["kaizen"]["security"]["reason"]
                    review = "Human security review is required. " + reason

                    # WHEN: The caller checks the saved judgment a second time.
                    result = judge(PACKET, SOURCES, Mock(return_value=reply))
                    self.assertEqual(validate(result, SOURCES), result)

                    # THEN: Each status requires review but only uncertainty lowers confidence.
                    work = result["kaizen"]
                    self.assertEqual(count(result), 1)
                    self.assertEqual(work["rating"], 3 if rating in (1, 2) else rating)
                    rationale = reply["kaizen"]["rationale"]
                    if rating in (1, 2):
                        rationale += " " + review
                    self.assertEqual(work["rationale"], rationale)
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

    def test_invalid_gaps_rejected_before_the_model_call(self):
        for packet in ({}, None, {"gaps": None}, {"gaps": "a b"}, {"gaps": [" "]}, {"gaps": [1]}):
            call = Mock()
            with self.subTest(packet=packet), self.assertRaisesRegex(EvidenceError, "gaps"):
                judge(packet, SOURCES, call)
            call.assert_not_called()

    def test_invalid_citation_sources_rejected_before_the_model_call_and_on_replay(self):
        for sources in (None, {}, dict(SOURCES, areas=None), dict(SOURCES, projects=[[]]),
                        dict(SOURCES, files=[]), dict(SOURCES, files={PATH: None}),
                        dict(SOURCES, discussion="https://example.org/pr")):
            with self.subTest(sources=sources):
                call = Mock()
                with self.assertRaises(EvidenceError):
                    judge(PACKET, sources, call)
                call.assert_not_called()
                with self.assertRaises(EvidenceError):
                    validate(answer(), sources)

    def test_code_url_without_a_path_is_valid_for_every_citation(self):
        reply = judge(PACKET, SOURCES, Mock(return_value=answer()))
        work = reply["kaizen"]
        for citation in [*reply["evidence"].values(), *work["evidence"],
                         *work["security"]["evidence"]]:
            citation.update(path="", url=SOURCES["files"][PATH])
        self.assertEqual(validate(reply, SOURCES), reply)

    def test_invalid_nested_field_identifies_the_path_and_type_without_echoing_output(self):
        reply = answer()
        reply["kaizen"]["security"]["evidence"][0]["source"] = ["untrusted"]
        with self.assertRaises(InvalidJudgment) as error:
            judge(PACKET, SOURCES, Mock(return_value=reply))
        self.assertEqual(str(error.exception),
                         "Invalid field at $.kaizen.security.evidence[0].source: expected integer")

    def test_invalid_fields_fail_without_retry(self):
        for message, edit in (
            ("Invalid field at", lambda a: a["change"].pop("uncertainty")),
            ("Invalid field at", lambda a: a["change"].update(risk=True)),
            ("Invalid field at", lambda a: a["change"].update(complexity=6)),
            ("Invalid field at", lambda a: a["change"].update(persisted_data=1)),
            ("Invalid field at", lambda a: a["change"].update(public_api="maybe")),
            ("Invalid field at", lambda a: a["kaizen"].update(rating=True)),
            ("Invalid field at", lambda a: a["kaizen"]["security"].update(status="bad")),
            ("Unresolved engineering work", lambda a: a["kaizen"].update(questions=["Ready?"])),
            ("Unresolved engineering work", lambda a: a["kaizen"].update(discussion="needed")),
            ("Missing action or verification",
             lambda a: a["kaizen"].update(rating=2, blockers=["Run a test"])),
        ):
            value = answer()
            edit(value)
            call = Mock(return_value=value)
            with self.subTest(answer=value), self.assertRaisesRegex(InvalidJudgment, message):
                judge(PACKET, SOURCES, call)
            call.assert_called_once()

    def test_incomplete_assessments_fail_without_retry(self):
        for field, fields in (
            ("areas", dict(areas=["untrusted"])),
            ("projects", dict(projects=["untrusted"])),
            ("questions", dict(questions=["?"] * 5)),
            ("participants", dict(participants=[" "])),
            ("summary", dict(summary=" ")),
            ("rationale", dict(rationale="")),
            ("evidence", dict(evidence=[])),
            ("limitations", dict(rating=None)),
            ("limitations", dict(rating=None, evidence=[])),
            ("security.reason", dict(security={"reason": ""})),
            ("security.evidence", dict(security={"evidence": []})),
        ):
            value = answer()
            if "security" in fields:
                value["kaizen"]["security"].update(fields["security"])
            else:
                value["kaizen"].update(fields)
            call = Mock(return_value=value)
            with self.subTest(fields=fields), self.assertRaises(InvalidJudgment) as error:
                judge(PACKET, SOURCES, call)
            call.assert_called_once()
            self.assertIn(f"kaizen.{field}:", str(error.exception))
            self.assertNotIn("untrusted", str(error.exception))

    def test_resolve_numbered_file_and_discussion_sources_before_saving(self):
        # GIVEN: The same file supports every score and a discussion supplements security.
        reply = answer()
        discussion = dict(source=2, reason="The author explains.")
        reply["kaizen"]["evidence"] = [discussion]
        reply["kaizen"]["security"]["evidence"].append(discussion.copy())
        call = Mock(return_value=reply)

        # WHEN: The caller saves the resolved citations.
        result = judge(PACKET, SOURCES, call)

        # THEN: IDs are local to the prompt. Saved citations carry verified links.
        self.assertEqual(call.call_args.args[1]["citation_sources"], [
            dict(id=1, path=PATH, url=SOURCES["files"][PATH]),
            dict(id=2, path="", url=SOURCES["discussion"][0]),
        ])
        self.assertNotIn("citation_sources", PACKET)
        self.assertEqual(result["evidence"]["risk"], dict(
            reason=reply["evidence"]["risk"]["reason"], path=PATH, url=SOURCES["files"][PATH]))
        self.assertEqual(result["kaizen"]["evidence"], [
            dict(path="", url=SOURCES["discussion"][0], reason=discussion["reason"])])
        self.assertEqual(validate(result, SOURCES), result)
        self.assertEqual(discussion["source"], 2)

    def test_retry_names_the_bad_citation_and_preserves_policy_inputs(self):
        for source, reason, problem in (
            (0, "risk", "unknown source"), (-1, "risk", "unknown source"),
            (3, "risk", "unknown source"), (2, "risk", "changed file"), (1, "...", "reason"),
        ):
            with self.subTest(source=source, reason=reason):
                # GIVEN: The response has one invalid citation.
                first = answer(risk=4)
                first["evidence"]["risk"].update(source=source, reason=reason)
                call = Mock(side_effect=[first, answer(risk=4)])

                # WHEN: The model fixes its evidence.
                result = judge(PACKET, SOURCES, call)

                # THEN: Only a verified correction can supply the recommendation.
                self.assertEqual(count(result), 2)
                self.assertEqual(call.call_count, 2)
                retry = call.call_args.args[1]
                self.assertIn("evidence.risk", retry["validation_error"])
                self.assertIn(problem, retry["validation_error"])
                self.assertEqual(retry["previous_judgment"]["change"], policy_inputs(first))
                self.assertEqual(retry["citation_sources"],
                                 call.call_args_list[0].args[1]["citation_sources"])

    def test_citation_and_readiness_share_one_retry(self):
        first = answer()
        first["kaizen"]["security"]["evidence"][0]["source"] = 2
        unclear = answer()
        unclear["kaizen"]["confidence"] = "low"
        for second, error, message in (
            (first, InvalidJudgment, "kaizen.security.evidence"),
            (unclear, UnclearReadiness, "Settled rating"),
            (answer(risk=4), ConflictingJudgments, "Retry changed risk"),
        ):
            call = Mock(side_effect=[first, second])
            with self.subTest(message=message), self.assertRaisesRegex(error, message):
                judge(PACKET, SOURCES, call)
            self.assertEqual(call.call_count, 2)

    def test_saved_citations_still_require_verified_paths_and_urls(self):
        for edit in (dict(path="other.rs"), dict(url="bad"), dict(reason="..."),
                     dict(url=SOURCES["discussion"][0]), dict(path="", url="")):
            saved = judge(PACKET, SOURCES, Mock(return_value=answer()))
            saved["evidence"]["risk"].update(edit)
            with self.subTest(edit=edit), self.assertRaises(InvalidJudgment):
                validate(saved, SOURCES)

    def test_retry_cannot_change_any_reviewer_input(self):
        # GIVEN: The model calls the work settled with low confidence on a persisted change.
        first = answer(persisted_data=True)
        first["kaizen"]["confidence"] = "low"
        for changes in (dict(persisted_data=False), dict(risk=4), dict(complexity=2),
                        dict(uncertainty=3), dict(public_api="additive"),
                        dict(security="sensitive"), dict(risk=4, complexity=3)):
            # WHEN: The second answer changes a score or flag, even one tied with a higher floor.
            second = answer(**({"persisted_data": True} | changes))
            call = Mock(side_effect=[first, second])

            # THEN: No count can be derived from the conflicting answers.
            message = "Retry changed " + ", ".join(sorted(changes))
            with self.subTest(changes=changes), self.assertRaisesRegex(
                    ConflictingJudgments, message):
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
                self.assertEqual(result["evidence"]["persisted_data"]["reason"],
                                 "Writes a new field.")
                self.assertEqual(result["kaizen"]["rating"], 1)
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
        invalid["kaizen"]["evidence"][0]["source"] = 99
        settled = answer()
        settled["kaizen"]["confidence"] = "low"
        for retry, error, message in (
            (first, UnclearReadiness, "Generic readiness request"),
            (settled, UnclearReadiness, "Settled rating without high confidence"),
            (invalid, InvalidJudgment, "unknown source"),
        ):
            call = Mock(side_effect=[first, retry])
            with self.subTest(retry=retry), self.assertRaisesRegex(error, message):
                judge(PACKET, SOURCES, call)
            self.assertEqual(call.call_count, 2)
