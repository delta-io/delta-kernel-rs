"""Check judgments and citations against fixed evidence without GitHub or a model."""

from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

from classifier_answers import PATH, answer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from classifier.policy import Policy, reviewer_count
from classifier.rubric import ConflictingJudgments, judge

SOURCES = {"files": {PATH: "https://example.org/file"}, "discussion": ["https://example.org/pr"],
           "areas": ["kernel"], "projects": ["kernel"]}
PACKET = {"files": [{"path": PATH}], "gaps": []}


def count(result):
    return reviewer_count(result["change"], Policy(), author_write_access=True, lines_changed=2)


class RubricTest(unittest.TestCase):
    def test_ratings_are_independent_and_security_is_reassessed(self):
        for rating in (None, 5, 4, 3, 2, 1):
            value = answer(complexity=5)
            value["kaizen"]["rating"] = rating
            if rating != 1:
                value["kaizen"].update(blockers=["Verify the return code"],
                                       path_to_automerge=["Assert EINVAL for invalid paths"])
            with self.subTest(rating=rating):
                self.assertEqual(count(judge(PACKET, SOURCES, Mock(return_value=value))), 2)
        for status in ("sensitive", "uncertain"):
            record = judge(PACKET, SOURCES, Mock(return_value=answer(security=status)))
            self.assertEqual(record["kaizen"]["rating"], 3)
            self.assertEqual(count(record), 1)
            self.assertTrue(record["kaizen"]["blockers"])

    def test_repeated_validation_preserves_the_response_and_adds_each_gap_once(self):
        reply = answer(security="uncertain")
        call = Mock(return_value=reply)
        packet = dict(PACKET, gaps=["Check status unavailable"])
        for _ in range(2):
            result = judge(packet, SOURCES, call)
            self.assertEqual(result["kaizen"]["limitations"], packet["gaps"])
            self.assertEqual(reply, answer(security="uncertain"))

    def test_invalid_fields_and_citations_fail_without_retry(self):
        for edit in (
            lambda a: a["change"].pop("uncertainty"),
            lambda a: a["evidence"]["complexity"].update(reason="..."),
            lambda a: a["change"].update(risk=True),
            lambda a: a["change"].update(complexity=6),
            lambda a: a["change"].update(persisted_data=1),
            lambda a: a["change"].update(public_api="maybe"),
            lambda a: a["evidence"]["risk"].update(path="old.rs"),
            lambda a: a["evidence"]["complexity"].update(url="https://example.org"),
            lambda a: a["kaizen"].update(questions=["Is this settled?"]),
            lambda a: a["kaizen"].update(rating=True),
            lambda a: a["kaizen"].update(rating=2, blockers=["Run a test"]),
            lambda a: a["kaizen"]["security"].update(evidence=[]),
            lambda a: a["kaizen"]["security"].update(status="unknown"),
        ):
            value = answer()
            edit(value)
            call = Mock(return_value=value)
            with self.subTest(answer=value), self.assertRaises(ValueError):
                judge(PACKET, SOURCES, call)
            call.assert_called_once()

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
        first = answer(persisted_data=True)
        first["kaizen"]["confidence"] = "low"
        second = answer(persisted_data=True)
        second["evidence"]["persisted_data"]["reason"] = "Writes a new field."
        call = Mock(side_effect=[first, second])

        result = judge(PACKET, SOURCES, call)

        self.assertEqual(count(result), 2)
        self.assertEqual(result["kaizen"]["confidence"], "high")
        self.assertEqual(result["evidence"]["persisted_data"]["reason"], "Writes a new field.")
        initial, retry = call.call_args_list
        self.assertEqual(initial.args[1:], retry.args[1:])
        self.assertIn("Reconsider", retry.args[0])

    def test_retry_must_resolve_readiness_and_cite_the_same_evidence(self):
        first = answer()
        first["kaizen"].update(rating=2, blockers=["Low confidence in readiness"],
                               path_to_automerge=["Check readiness"])
        invalid = answer()
        invalid["kaizen"]["evidence"][0]["path"] = "another.rs"
        for retry in (first, invalid):
            call = Mock(side_effect=[first, retry])
            with self.subTest(retry=retry), self.assertRaises(ValueError):
                judge(PACKET, SOURCES, call)
            self.assertEqual(call.call_count, 2)
