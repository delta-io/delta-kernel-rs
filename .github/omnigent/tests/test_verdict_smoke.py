import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

OMNIGENT = Path(__file__).resolve().parents[1]
HEAD, BASE = "a" * 40, "b" * 40
SOURCE = "pub const RETRIES: u8 = 3;"
PATCH = "@@ -1 +1 @@\n-panic!();\n+return Err(error);\n"

GH_STUB = '''import json
import sys
from pathlib import Path

root = Path(__file__).parent
args = sys.argv[1:]
assert args[0] == "api", args
responses = json.loads((root / "responses.json").read_text())
if "--paginate" in args:
    assert args[1:3] == ["--paginate", "--slurp"], args
    method, path, payload = "GET", args[3], None
    response = [responses[path]]
else:
    assert args[1] == "--method", args
    method, path = args[2:4]
    if method == "POST":
        assert path == "repos/o/r/pulls/7/reviews", args
        assert args[4:] == ["--input", "-"], args
        payload = json.load(sys.stdin)
        response = {"id": 99}
    else:
        assert method == "GET", args
        payload, response = None, responses[path]
with (root / "requests.jsonl").open("a") as output:
    print(json.dumps({"method": method, "path": path, "payload": payload}), file=output)
print(json.dumps(response))
'''

CLAUDE_STUB = '''import json
import sys
from pathlib import Path

root = Path(__file__).parent
args = sys.argv[1:]
assert args[:3] == ["-p", "--model", "smoke-model"], args
prompt = args[args.index("--system-prompt") + 1]
assert "untrusted PR discussion" in prompt, prompt
schema = json.loads(args[args.index("--json-schema") + 1])
assert schema["required"] == ["decisions"], schema
payload = json.load(sys.stdin)
expected = json.loads((root / "expected.json").read_text())
for key, value in expected.items():
    assert payload[key] == value, (key, payload[key])
assert [entry["id"] for entry in payload["comments"]] == ["conversation-100", "inline-101"]
(root / "claude-input.json").write_text(json.dumps(payload))
decisions = [
    {"id": "conversation-100", "status": "no_request", "source": "none", "quote": "",
     "evidence_comment_id": "", "reason": ""},
    {"id": "inline-101", "status": "blocked" if blocked else "fixed", "source": "source",
     "quote": "pub const RETRIES: u8 = 3;", "evidence_comment_id": "",
     "reason": "The requested change is still missing." if blocked else ""},
]
print(json.dumps({"is_error": False, "structured_output": {"decisions": decisions}}))
'''


class VerdictSmokeTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.bin = self.root / "bin"
        self.bin.mkdir()
        source = self.root / "pr"
        source.mkdir()
        (source / "lib.rs").write_text(SOURCE + "\n")
        diff = self.root / "diff.txt"
        diff.write_text(PATCH)
        self.output = self.root / "output"
        self.env = {
            "PATH": str(self.bin) + os.pathsep + os.defpath,
            "HOME": str(self.root), "REPO": "o/r", "PR_NUMBER": "7", "HEAD_SHA": HEAD,
            "BASE_SHA": BASE, "APP_SLUG": "smoke-app", "RUN_URL": "https://example/run",
            "PR_SOURCE_ROOT": str(source), "PR_DIFF_PATH": str(diff), "MODEL": "smoke-model",
            "GITHUB_OUTPUT": str(self.output),
        }
        main = json.dumps({"head_sha": HEAD, "run_url": "https://example/run"})
        summary = (f"<!-- ai-review-bot -->\n<!-- ai-review-main {main} -->\n## AI Review\n\n"
                   "**\U0001f6d1 0 Blockers · \U0001f527 0 Should Fix "
                   "· \U0001f4a1 0 Nits**\n\n"
                   f"<!-- ai-review-revision base={BASE} head={HEAD} -->")
        responses = {
            "repos/o/r/pulls/7": {
                "state": "open", "draft": False, "head": {"sha": HEAD}, "base": {"sha": BASE},
                "title": "fix: bound retries", "body": "Bound retries in the source.",
            },
            "repos/o/r/issues/7/comments?per_page=100": [{
                "id": 100, "user": {"login": "github-actions[bot]", "type": "Bot"},
                "body": summary, "created_at": "2026-01-01T00:00:00Z",
                "html_url": "https://github.com/o/r/pull/7#issuecomment-100",
            }],
            "repos/o/r/pulls/7/reviews?per_page=100": [],
            "repos/o/r/pulls/7/comments?per_page=100": [{
                "id": 101, "user": {"login": "maintainer", "type": "User"},
                "body": "Please bound retries.", "path": "lib.rs", "line": 1, "side": "RIGHT",
                "created_at": "2026-01-02T00:00:00Z",
                "html_url": "https://github.com/o/r/pull/7#discussion_r101",
            }],
            "graphql": {"data": {"repository": {"pullRequest": {"reviewThreads": {
                "nodes": [], "pageInfo": {"hasNextPage": False, "endCursor": None},
            }}}}},
        }
        (self.bin / "responses.json").write_text(json.dumps(responses))
        (self.bin / "expected.json").write_text(json.dumps({
            "pr_title": "fix: bound retries", "pr_body": "Bound retries in the source.",
            "final_patch": PATCH, "head_source": {"lib.rs:1": "1\t" + SOURCE},
        }))
        self.stub("gh", GH_STUB)
        self.stub("claude", "blocked = False\n" + CLAUDE_STUB)

    def stub(self, name, script):
        path = self.bin / name
        path.write_text(f"#!{sys.executable} -S\n" + script)
        path.chmod(0o755)

    def run_cli(self, *modes, checkout=None, **env):
        script = (checkout / ".github/omnigent" if checkout else OMNIGENT) / "verdict.py"
        return subprocess.run(
            [sys.executable, "-E", "-S", str(script), *modes],
            cwd=checkout or self.root, env=self.env | env, capture_output=True, text=True,
            timeout=30, check=False,
        )

    def verified_fingerprint(self):
        result = self.run_cli("verify")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertRegex(self.output.read_text(), r"\Afingerprint=[0-9a-f]{64}\n\Z")
        return self.output.read_text().strip().split("=", 1)[1]

    def approvals(self):
        requests = [json.loads(line) for line in
                    (self.bin / "requests.jsonl").read_text().splitlines()]
        return [request for request in requests if request["method"] == "POST"]

    def test_verify_reads_source_and_returns_a_fingerprint_without_installed_packages(self):
        # GIVEN: a clean AI review, resolved threads, and an inline comment on lib.rs:1.
        # WHEN: verdict.py verify runs under python3 -E -S with stubbed gh and claude.
        self.verified_fingerprint()
        # THEN: head_source reaches claude and no approval is posted.
        payload = json.loads((self.bin / "claude-input.json").read_text())
        self.assertEqual(payload["head_source"], {"lib.rs:1": "1\t" + SOURCE})
        self.assertEqual(self.approvals(), [])

    def test_verify_withholds_a_blocked_request_without_installed_packages(self):
        # GIVEN: claude returns a blocked decision for the inline comment.
        self.stub("claude", "blocked = True\n" + CLAUDE_STUB)
        # WHEN: verdict.py verify runs under python3 -E -S.
        result = self.run_cli("verify")
        # THEN: GITHUB_OUTPUT receives a JSON withhold_body and no approval is posted.
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        lines = self.output.read_text().splitlines()
        self.assertEqual(len(lines), 1)
        name, value = lines[0].split("=", 1)
        self.assertEqual(name, "withhold_body")
        body = json.loads(value)
        self.assertIsInstance(body, str)
        self.assertTrue(body.startswith("<!-- ai-verdict-withheld -->\n"))
        self.assertIn("The requested change is still missing.", body)
        self.assertEqual(self.approvals(), [])

    def test_verify_withholds_unresolved_thread_without_calling_claude(self):
        # GIVEN: an unresolved review thread in GraphQL responses.
        responses = json.loads((self.bin / "responses.json").read_text())
        responses["graphql"]["data"]["repository"]["pullRequest"]["reviewThreads"]["nodes"] = [{
            "isResolved": False,
            "comments": {"nodes": [{
                "url": "https://github.com/o/r/pull/7#discussion_r101",
                "author": {"login": "maintainer"},
            }]},
        }]
        (self.bin / "responses.json").write_text(json.dumps(responses))
        # WHEN: verdict.py verify runs under python3 -E -S.
        result = self.run_cli("verify")
        # THEN: verification withholds early before invoking claude.
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        name, value = self.output.read_text().strip().split("=", 1)
        self.assertEqual(name, "withhold_body")
        body = json.loads(value)
        self.assertIn("1 unresolved review thread", body)
        self.assertFalse((self.bin / "claude-input.json").exists())
        self.assertEqual(self.approvals(), [])

    def test_approve_requires_the_verified_fingerprint_in_a_sparse_checkout(self):
        # GIVEN: a verified fingerprint and a sparse .github/omnigent-only copy.
        # Keep symlinks un-dereferenced so dangling sparse-checkout links (reviewer/shared) copy.
        fingerprint = self.verified_fingerprint()
        sparse = self.root / "sparse"
        shutil.copytree(OMNIGENT, sparse / ".github/omnigent", symlinks=True,
                        ignore=shutil.ignore_patterns("__pycache__", "node_modules"))
        # WHEN: approve runs with a mismatched fingerprint.
        result = self.run_cli("approve", checkout=sparse, VERIFIED_DISCUSSION="0" * 64)
        # THEN: approval fails without posting a review.
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Approval failed", result.stderr)
        self.assertEqual(self.approvals(), [])
        # WHEN: approve runs with the verified fingerprint.
        result = self.run_cli("approve", checkout=sparse, VERIFIED_DISCUSSION=fingerprint)
        # THEN: exactly one commit-pinned APPROVE review is posted.
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        approvals = self.approvals()
        self.assertEqual(len(approvals), 1)
        self.assertEqual(approvals[0]["path"], "repos/o/r/pulls/7/reviews")
        self.assertEqual(approvals[0]["payload"]["event"], "APPROVE")
        self.assertEqual(approvals[0]["payload"]["commit_id"], HEAD)

    def test_missing_or_invalid_mode_reports_usage_without_installed_packages(self):
        for modes in ((), ("invalid",)):
            with self.subTest(modes=modes):
                result = self.run_cli(*modes)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("ValueError: expected verify or approve", result.stderr)
                self.assertNotIn("ModuleNotFoundError", result.stderr)


if __name__ == "__main__":
    unittest.main()
