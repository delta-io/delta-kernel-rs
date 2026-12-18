"""Simulate GitHub reads and the model CLI while exercising the real assessment file."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from classifier_answers import PATH, answer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from classifier import assess
from classifier.record import RUN_MARKER
from finding_publication import PublicationError
from verdict import CLASSIFICATION_MARKER

HEAD, BASE, WORKFLOW = "a" * 40, "b" * 40, "c" * 40
REPO = "delta-io/delta-kernel-rs"
PATCH = '@@ -1 +1 @@\n-bail!("invalid");\n+bail!("invalid path");'


class GitHubFixture:
    """Store PR state between attempts, including the bot's comment on a later page."""

    @staticmethod
    def timeout(limit):
        return limit

    def __init__(self):
        self.pr = {"number": 7, "head": {"sha": HEAD}, "base": {"sha": BASE},
                   "user": {"login": "author", "id": 42}, "title": "Clarify error text", "body": "",
                   "state": "open", "draft": False, "changed_files": 1}
        self.permission = {"permission": "write", "user": self.pr["user"].copy()}
        self.permission_requests = []
        self.files = [{"filename": PATH, "status": "modified", "additions": 1, "deletions": 1}]
        self.merge_base = BASE
        self.diff = f"diff --git a/{PATH} b/{PATH}\n--- a/{PATH}\n+++ b/{PATH}\n{PATCH}"
        self.comments = []
        self.inline = []
        self.thread_comments = [{"fullDatabaseId": "3300000012"}]
        self.reports = []
        self.labels = {"unrelated"}
        self.writes = []

    def set_files(self, changes):
        """Build a complete comparison from (path, additions, deletions) tuples."""
        self.pr["changed_files"] = len(changes)
        self.files = []
        sections = []
        for path, added, deleted in changes:
            self.files.append(dict(filename=path, status="modified",
                                   additions=added, deletions=deleted))
            header = (f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n"
                      f"@@ -1,{deleted} +1,{added} @@\n")
            sections.append(header + "-old\n" * deleted + "+new\n" * added)
        self.diff = "".join(sections)

    def pages(self, endpoint, *args):
        if "/labels?" in endpoint:
            return [[], [{"name": name} for name in self.labels]]
        if "/issues/7/comments?" in endpoint:
            return [self.comments, self.reports]
        if "/pulls/7/comments?" in endpoint:
            return [self.inline]
        if endpoint == "graphql":
            threads = [{"isResolved": False, "isOutdated": True,
                        "comments": {"nodes": self.thread_comments}}]
            pr = {"reviewThreads": {"nodes": threads}}
            return [{"data": {"repository": {"pullRequest": pr}}}]
        if "/reviews?" in endpoint:
            return [[]]
        raise AssertionError(endpoint)

    def read(self, endpoint):
        if "/collaborators/" in endpoint:
            self.permission_requests.append(endpoint)
            if isinstance(self.permission, Exception):
                raise self.permission
            return self.permission
        if endpoint.endswith("/pulls/7"):
            return self.pr
        if "/compare/" in endpoint:
            return {"files": self.files, "merge_base_commit": {"sha": self.merge_base}}
        if "/attempts/" in endpoint:
            raise PublicationError("Expired history")
        if "actions/runs?" in endpoint:
            return {"workflow_runs": [], "total_count": 0}
        if "pulls?state=closed" in endpoint:
            return []
        raise AssertionError(endpoint)

    def write(self, method, endpoint, payload):
        self.writes.append((method, endpoint))
        if endpoint.endswith("/issues/7/comments") and method == "POST":
            self.reports.append({"user": {"type": "Bot", "login": "github-actions[bot]"},
                                 "id": 100, **payload})
        elif endpoint.endswith("/issues/comments/100") and method == "PATCH":
            self.reports[0].update(payload)
        elif endpoint.endswith("/issues/7/labels") and method == "POST":
            self.labels.update(payload["labels"])
        elif "/issues/7/labels/human-reviewers%3A%20" in endpoint and method == "DELETE":
            self.labels.remove(f"human-reviewers: {endpoint[-1]}")
        else:
            raise AssertionError((method, endpoint))


def comment(number, text, login="author"):
    return {"user": {"login": login, "type": "Bot" if login.endswith("[bot]") else "User"},
            "id": number, "body": text,
            "html_url": f"https://github.com/{REPO}/pull/7#issuecomment-{number}"}


class AssessmentTestCase(unittest.TestCase):
    def setUp(self):
        self.github = GitHubFixture()
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.path, self.summary = root / "assessment.json", root / "summary"
        self.enterContext(patch.dict(os.environ, {
            "GITHUB_REPOSITORY": REPO, "PR_NUMBER": "7", "GITHUB_SHA": WORKFLOW,
            "HEAD_SHA": HEAD, "BASE_SHA": BASE, "GITHUB_RUN_NUMBER": "12",
            "GITHUB_RUN_ATTEMPT": "1", "ASSESSMENT_ATTEMPT": "1",
            "GITHUB_RUN_ID": "123", "MODEL": "test-model",
            "ASSESSMENT_PATH": str(self.path), "DOWNLOAD": "success", "VERDICT": "withheld",
            "DEFAULT_BRANCH": "main", "GITHUB_OUTPUT": str(root / "output"),
            "GITHUB_STEP_SUMMARY": str(self.summary),
        }))
        self.enterContext(patch("classifier.evidence._raw_diff",
                                side_effect=lambda endpoint, timeout: self.github.diff))
        self.enterContext(patch.object(assess, "GitHub", return_value=self.github))
        self.model = self.enterContext(patch.object(assess, "run_model"))

    @staticmethod
    def response(value):
        return subprocess.CompletedProcess([], 0, json.dumps({
            "structured_output": value, "is_error": False,
        }))

    def assess(self, value=None):
        self.model.return_value = self.response(answer() if value is None else value)
        assess.main()
        return json.loads(self.path.read_text())

    def remember(self, record):
        """Simulate a report that points to a successful artifact on a later comments page."""
        run = record["revision"]["run"]
        state = {"run": run, "source": run, "count": record["reviewer_count"]}
        self.github.reports = [comment(100, CLASSIFICATION_MARKER + "\n" + RUN_MARKER
                                      + json.dumps(state) + " -->", "github-actions[bot]")]
