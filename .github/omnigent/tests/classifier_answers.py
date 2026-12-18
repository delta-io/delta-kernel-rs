"""Fixed model responses for the rubric and assessment tests."""

PATH = "kernel/src/error.rs"
CHANGE = dict(complexity=1, risk=2, uncertainty=1, public_api="unchanged",
              persisted_data=False, security="none")


def answer(path=PATH, **changes):
    change = CHANGE | changes
    status = change.pop("security")
    source = {"path": path, "url": "", "reason": "Only the wording of the error changes."}
    return {
        "change": change,
        "evidence": {key: source.copy() for key in change},
        "kaizen": {
            "rating": 1, "summary": "Clarify the path error.", "rationale": "No contract changes.",
            "impact": "low", "discussion": "addressed", "confidence": "high",
            "security": {"status": status, "reason": "The input checks stay the same.",
                         "evidence": [source.copy()]},
            "areas": [], "projects": [], "questions": [], "evidence": [source.copy()],
            "participants": [], "limitations": [], "blockers": [], "path_to_automerge": [],
        },
    }
