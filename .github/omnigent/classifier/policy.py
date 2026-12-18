"""Apply reviewer minimums to validated judgments and calculate the suggested human review count.

    PR author's repository write access -----------+
    scoped additions + deletions ------------------+
    code + feedback -> scores and API/data flags --+--> row minimums --> max --> count
    security --------------------------------------+
           |
           +--> floor for remaining work <-- discussion

The work rating can change after a reply without changing the scope of human review.
"""

from dataclasses import asdict, dataclass

POLICY_VERSION = 3


@dataclass(frozen=True)
class Policy:
    """Inclusive cutoffs. A score in both ranges always requires two reviewers."""

    complexity_for_two: int = 4
    risk_for_two: int = 4
    uncertainty_for_two: int = 5
    max_complexity_for_zero: int = 1
    max_risk_for_zero: int = 2
    max_uncertainty_for_zero: int = 2
    additive_api_minimum: int = 1
    breaking_api_minimum: int = 2
    persisted_data_minimum: int = 2
    security_minimum: int = 1
    author_without_write_access_minimum: int = 1
    max_lines_for_zero: int = 300
    max_lines_for_one: int = 600

    def __post_init__(self):
        for name, value in asdict(self).items():
            if name in ("max_lines_for_zero", "max_lines_for_one"):
                if type(value) is not int or value < 0:
                    raise ValueError(f"Invalid policy setting {name}")
                continue
            low, high = (0, 2) if name.endswith("_minimum") else (1, 5)
            if name == "security_minimum":
                low = 1
            if type(value) is not int or not low <= value <= high:
                raise ValueError(f"Invalid policy setting {name}")
        if self.max_lines_for_zero > self.max_lines_for_one:
            raise ValueError("Line limits must be in ascending order")


def reviewer_minimums(change, policy, *, author_write_access: bool | None, lines_changed: int):
    """Return every row, including ties, so the explanation uses the same rules as the label."""
    def minimum(score, zero_through, two_at):
        if score >= two_at:
            return 2
        return 0 if score <= zero_through else 1

    if type(lines_changed) is not int or lines_changed < 0:
        raise ValueError("Invalid change size")
    if author_write_access is None:
        # A failed lookup must never qualify an author for zero, even under a relaxed policy.
        author_minimum = max(1, policy.author_without_write_access_minimum)
    elif type(author_write_access) is bool:
        author_minimum = 0 if author_write_access else policy.author_without_write_access_minimum
    else:
        raise ValueError("Invalid author write access")

    return {
        "complexity": minimum(change["complexity"], policy.max_complexity_for_zero,
                              policy.complexity_for_two),
        "risk": minimum(change["risk"], policy.max_risk_for_zero, policy.risk_for_two),
        "uncertainty": minimum(change["uncertainty"], policy.max_uncertainty_for_zero,
                               policy.uncertainty_for_two),
        "additive_api": policy.additive_api_minimum if change["public_api"] == "additive" else 0,
        "breaking_api": policy.breaking_api_minimum if change["public_api"] == "breaking" else 0,
        "persisted_data": policy.persisted_data_minimum if change["persisted_data"] else 0,
        "security": policy.security_minimum if change["security"] != "none" else 0,
        "author": author_minimum,
        "size": minimum(lines_changed, policy.max_lines_for_zero, policy.max_lines_for_one + 1),
    }


def recommendation(change, policy, *, author_write_access: bool | None, lines_changed: int):
    """Report whether removing the size rule would actually change the recommendation."""
    rows = reviewer_minimums(change, policy, author_write_access=author_write_access,
                             lines_changed=lines_changed)
    without_size = max(n for key, n in rows.items() if key != "size")
    return {"minimums": rows, "reviewer_count": max(rows.values()),
            "size_raised_count": rows["size"] > without_size}


def reviewer_count(change, policy, *, author_write_access: bool | None, lines_changed: int):
    """Return just the count for a policy replay."""
    return recommendation(change, policy, author_write_access=author_write_access,
                          lines_changed=lines_changed)["reviewer_count"]
