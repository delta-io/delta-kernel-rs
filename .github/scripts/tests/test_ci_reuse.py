"""Check when a merge queue job can trust a passing PR job to cover the same work.

The fixture models a fork PR whose tested merge commit and queue candidate have different SHAs
and identical files. It runs ci_reuse.py with simulated GitHub responses, checkout SHAs, and
tool versions.

* PrepareTest checks which PR build can supply results. If the base, file tree, or .github
  directory differs, every queue job must run fresh. If one PR job skipped its identity step,
  verified sibling jobs are still eligible.
* PaginationTest checks that the GitHub client rejects incomplete result sets, limits request
  time and response size, and refuses redirects.
* JobTest follows a PR job's recorded inputs through queue preflight to the worker's decision.
  Before logging `would_reuse`, the worker must match those inputs and recheck the PR run.
  A compiler change, a different FFI test selection, or a rerun requires fresh validation.
  The CLI tests check the Actions outputs and the reason in the JSON decision log.
"""

from __future__ import annotations

import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from subprocess import run as run_command
from unittest.mock import MagicMock, Mock, patch

MODULE = Path(__file__).resolve().parents[1] / "ci_reuse.py"
SPEC = importlib.util.spec_from_file_location("ci_reuse", MODULE)
ci = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ci)
REPO = "delta-io/delta-kernel-rs"
FORK = "contributor/delta-kernel-rs"
BASE, HEAD, CHECKOUT, CANDIDATE = (character * 40 for character in "abcd")
TREE, BASE_TREE, HEAD_TREE, POLICY, OTHER = (character * 40 for character in "ef123")
RUN = 201
WORKFLOW = {"id": 91, "path": ".github/workflows/build.yml"}
PREFIX = "repos/" + REPO
RUN_PATH = f"{PREFIX}/actions/runs/{RUN}"
RUNS_PATH = f"{PREFIX}/actions/workflows/{WORKFLOW['id']}/runs"
FINGERPRINT = "4" * 64 + ".4444" * len(ci.RUNTIME_FIELDS)
PR_EVENT = {"pull_request": {"base": {"sha": BASE, "ref": "main", "repo": {"full_name": REPO}},
                             "head": {"sha": HEAD}}}
QUEUE_EVENT = {"merge_group": {"head_sha": CANDIDATE, "base_sha": BASE,
                               "base_ref": "refs/heads/main",
                               "head_ref": f"refs/heads/gh-readonly-queue/main/pr-7-{BASE}"}}


def run_metadata(**changes):
    return {"id": RUN, "repository": {"full_name": REPO},
            "head_repository": {"full_name": FORK}, "head_branch": "feature",
            "head_sha": HEAD, "event": "pull_request", "workflow_id": WORKFLOW["id"],
            "path": WORKFLOW["path"], "run_attempt": 1, "status": "completed",
            "conclusion": "success", "created_at": "2026-12-01T00:00:00Z", **changes}


def marker(base=BASE, head=HEAD):
    return f"{ci.MARKER_PREFIX}v2:{CHECKOUT}:{base}:{head}:{FINGERPRINT}"


def source_job(name="docs", marker_name=marker()):
    return {"run_id": RUN, "run_attempt": 1, "name": name,
            "runner_id": 101, "status": "completed", "conclusion": "success",
            "steps": [{"name": "Set up job", "status": "completed", "conclusion": "success"},
                      {"name": marker_name, "status": "completed", "conclusion": "success"}]}


def git_commit(sha, tree, parents):
    return {"sha": sha, "tree": {"sha": tree}, "parents": [{"sha": p} for p in parents]}


class FakeGitHub(ci.GitHub):
    """Keep the run listing and the final run lookup independent so tests can model a rerun."""

    def __init__(self):
        self.runs = [run_metadata()]
        self.jobs = [source_job()]
        self.calls = []
        self.responses = {
            PREFIX + "/git/ref/heads/main": {"object": {"sha": BASE}},
            PREFIX + "/pulls/7": {"state": "open", "draft": False,
                                   "base": {"sha": BASE, "ref": "main",
                                            "repo": {"full_name": REPO}},
                                   "head": {"sha": HEAD, "ref": "feature",
                                            "repo": {"full_name": FORK}}},
            PREFIX + "/actions/workflows/build.yml": WORKFLOW,
            RUN_PATH: run_metadata(),
            PREFIX + "/git/commits/" + BASE: git_commit(BASE, BASE_TREE, [OTHER]),
            PREFIX + "/git/commits/" + HEAD: git_commit(HEAD, HEAD_TREE, [BASE]),
            PREFIX + "/git/commits/" + CHECKOUT: git_commit(CHECKOUT, TREE, [BASE, HEAD]),
            PREFIX + "/git/commits/" + CANDIDATE: git_commit(CANDIDATE, TREE, [BASE]),
        }
        for tree in (TREE, BASE_TREE, HEAD_TREE):
            self.responses[PREFIX + "/git/trees/" + tree] = {
                "sha": tree, "truncated": False,
                "tree": [{"path": ".github", "type": "tree", "sha": POLICY},
                         {"path": "kernel/build.rs", "mode": "100644", "type": "blob",
                          "sha": OTHER}]}

    def get(self, path, params=None):
        self.calls.append((path, params))
        if path == RUNS_PATH:
            return {"workflow_runs": self.runs, "total_count": len(self.runs)}
        if path == RUN_PATH + "/jobs":
            return {"jobs": self.jobs, "total_count": len(self.jobs)}
        if path not in self.responses:
            raise AssertionError(f"unexpected API request: {path}")
        value = self.responses[path]
        if isinstance(value, Exception):
            raise value
        return value


class FixtureTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.env = {"GITHUB_EVENT_NAME": "merge_group", "GITHUB_REPOSITORY": REPO,
                    "GITHUB_SHA": CANDIDATE, "GITHUB_RUN_ATTEMPT": "1",
                    "GITHUB_WORKSPACE": "/checkout", "RUNNER_TEMP": str(self.directory),
                    "RUSTUP_TOOLCHAIN": "stable",
                    "ImageOS": "ubuntu24", "ImageVersion": "20261201.1",
                    "RUNNER_OS": "Linux", "RUNNER_ARCH": "X64"}
        self.api = FakeGitHub()
        self.checkout = CANDIDATE
        self.versions = {"rustc": "rustc 1.94.0\ncommit-hash: 123",
                         "rustdoc": "rustdoc 1.94.0\ncommit-hash: 123",
                         "cargo": "cargo 1.94.0\ncommit-hash: 456",
                         "clippy": "clippy 0.1.94", "miri": "miri 0.1.0",
                         "nextest": "cargo-nextest 0.9.132"}

    def prepare(self):
        return ci.prepare(QUEUE_EVENT, self.env, self.api, "build.yml", {})

    def read_head(self, directory):
        self.assertEqual(directory, self.env["GITHUB_WORKSPACE"])
        return self.checkout

    def read_version(self, tool, toolchain, directory):
        self.assertEqual(directory, str(self.directory))
        self.assertEqual(toolchain, self.env["RUSTUP_TOOLCHAIN"])
        self.assertIn(tool, self.versions)
        return self.versions[tool]

    def invoke(self, command, event="merge_group", *, payload=None, **env):
        event_path, output_path = self.directory / "event.json", self.directory / "output"
        if payload is None:
            payload = {"merge_group": QUEUE_EVENT, "pull_request": PR_EVENT}.get(event, {})
        event_path.write_text(json.dumps(payload))
        output_path.write_text("")
        sha = CHECKOUT if event == "pull_request" else CANDIDATE
        values = {**self.env, "GITHUB_EVENT_NAME": event, "GITHUB_SHA": sha, **env,
                  "GITHUB_EVENT_PATH": str(event_path),
                  "GITHUB_OUTPUT": str(output_path)}
        with redirect_stdout(io.StringIO()) as logs:
            status = ci.main(command, values, self.api, self.read_head, self.read_version)
        self.assertEqual(status, 0)
        outputs = dict(line.split("=", 1) for line in output_path.read_text().splitlines())
        return outputs, json.loads(logs.getvalue().removeprefix("CI result reuse: "))


class PrepareTest(FixtureTest):
    def test_rejects_candidate_base_tree_and_policy_mismatches(self):
        responses = self.api.responses
        queued = responses[PREFIX + "/git/commits/" + CANDIDATE]
        tested = responses[PREFIX + "/git/commits/" + CHECKOUT]
        cases = [
            (responses[PREFIX + "/git/ref/heads/main"]["object"], {"sha": OTHER}, "main advanced"),
            (queued, {"parents": [{"sha": OTHER}]}, "single PR"),
            (queued, {"parents": [{"sha": BASE}, {"sha": OTHER}]}, "single PR"),
            (tested, {"parents": [{"sha": OTHER}, {"sha": HEAD}]}, "exact base"),
            (tested, {"tree": {"sha": OTHER}}, "different file trees"),
            (responses[PREFIX + "/git/trees/" + HEAD_TREE]["tree"][0], {"sha": OTHER}, "policy"),
            (responses[PREFIX + "/git/trees/" + BASE_TREE], {"truncated": True}, "incomplete"),
        ]
        for record, changes, reason in cases:
            with self.subTest(changes=changes, reason=reason), patch.dict(record, changes):
                with self.assertRaisesRegex(ci.ReuseUnavailable, reason):
                    self.prepare()

    def test_build_script_changes_request_fresh_validation(self):
        # GIVEN: Matching tested/queued files can contain a build-script change from the base.
        cases = [
            ("edit", [{"sha": HEAD}]),
            ("addition", [{}, {"path": "new/build.rs"}]),
            ("deletion", []),
            ("rename", [{"path": "renamed/build.rs"}]),
            ("executable", [{"mode": "100755"}]),
            ("symlink", [{"mode": "120000"}]),
            ("directory", [{"mode": "040000", "type": "tree"}]),
        ]
        for root in (HEAD_TREE, TREE):
            tree = self.api.responses[PREFIX + "/git/trees/" + root]
            original = tree["tree"]
            for name, changes in cases:
                entries = [original[0], *({**original[1], **change} for change in changes)]
                with self.subTest(root=root, change=name), patch.dict(tree, tree=entries):
                    # WHEN: Preflight compares each revision's build-script inventory with base.
                    outputs, log = self.invoke(["prepare"])
                    # THEN: No reusable source escapes the CLI on any inventory difference.
                    self.assertEqual(outputs, {"source": ""})
                    self.assertEqual(log["reason"], "build_script_changed")

    def test_unchanged_scripts_allow_unrelated_files_and_entry_reordering(self):
        # GIVEN: Every revision contains the same nested and root build scripts.
        for root in (BASE_TREE, HEAD_TREE, TREE):
            self.api.responses[PREFIX + "/git/trees/" + root]["tree"].append(
                {"path": "build.rs", "mode": "100644", "type": "blob", "sha": HEAD})
        tree = self.api.responses[PREFIX + "/git/trees/" + HEAD_TREE]
        tree["tree"] = [*reversed(tree["tree"]),
                        {"path": "kernel/src/lib.rs", "mode": "100644",
                         "type": "blob", "sha": HEAD}]
        # WHEN: Only unrelated files and API entry order differ.
        self.assertEqual(self.prepare()["run_id"], RUN)
        # THEN: Preflight allows reuse and reads each distinct recursive tree once.
        calls = [(path, params) for path, params in self.api.calls if "/git/trees/" in path]
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(params == {"recursive": "1"} for _, params in calls))

    def test_incomplete_or_malformed_tree_evidence_requests_fresh_validation(self):
        # GIVEN: A recursive tree must be explicitly complete with unambiguous script entries.
        tree = self.api.responses[PREFIX + "/git/trees/" + HEAD_TREE]
        policy, script = tree["tree"]
        cases = [
            {"truncated": True}, {"truncated": None}, {"tree": None},
            {"tree": [policy, None]}, {"tree": [policy, {}]},
            {"tree": [policy, {**script, "path": ""}]},
            {"tree": [policy, script, script]},
            *({"tree": [policy, {**script, key: value}]} for key, value in (
                ("mode", None), ("type", None), ("mode", "invalid"),
                ("type", "tree"), ("sha", None), ("sha", "invalid"))),
        ]
        for changes in cases:
            with self.subTest(changes=changes), patch.dict(tree, changes):
                # WHEN: The CLI receives incomplete or malformed Git-tree evidence.
                outputs, log = self.invoke(["prepare"])
                # THEN: It clears the source instead of authorizing reuse.
                self.assertEqual(outputs, {"source": ""})
                self.assertEqual(log["decision"], "run_fresh")
        with patch.dict(tree):
            del tree["truncated"]
            self.assertEqual(self.invoke(["prepare"])[0], {"source": ""})

    def test_rejects_unrelated_rerun_or_unsuccessful_source_builds(self):
        cases = [dict(event="push"), dict(repository={"full_name": FORK}),
                 dict(head_repository={"full_name": REPO}), dict(workflow_id=92),
                 dict(path=".github/workflows/other.yml"), dict(head_sha=OTHER),
                 dict(run_attempt=2), dict(status="in_progress", conclusion=None),
                 dict(conclusion="failure"), dict(conclusion="cancelled"),
                 dict(head_branch="other")]
        for changes in cases:
            with self.subTest(changes=changes), patch.dict(self.api.runs[0], changes):
                with self.assertRaises(ci.ReuseUnavailable):
                    self.prepare()

    def test_only_the_latest_run_for_this_fork_and_branch_counts(self):
        # GIVEN: Other branches and forks can have newer builds of the same commit.
        later = "2026-12-01T01:00:00Z"
        self.api.runs.extend([run_metadata(id=RUN + 1, created_at=later, head_branch="other"),
                              run_metadata(id=RUN + 2, created_at=later,
                                           head_repository={"full_name": REPO})])
        self.assertEqual(self.prepare()["run_id"], RUN)
        # WHEN: A newer build starts on the original fork and branch.
        self.api.runs.append(run_metadata(id=RUN + 3, created_at=later, status="queued",
                                          conclusion=None))
        self.api.calls.clear()
        # THEN: The old passing jobs cannot supply results while that build is pending.
        with self.assertRaisesRegex(ci.ReuseUnavailable, "did not complete"):
            self.prepare()
        self.assertFalse(any(path.endswith("/jobs") for path, _ in self.api.calls))

    def test_rejects_invalid_source_jobs_and_identity_steps(self):
        job = self.api.jobs[0]
        step = job["steps"][-1]
        cases = [
            (job, {"runner_id": None}), (job, {"run_attempt": 2}), (job, {"run_id": RUN + 1}),
            (job, {"conclusion": "skipped"}), (job, {"steps": []}), (job, {"steps": [step, step]}),
            (step, {"conclusion": "skipped"}), (step, {"name": marker(base=OTHER)}),
            (step, {"name": marker(head=OTHER)}), (step, {"name": ci.MARKER_PREFIX + "v1:bad"}),
        ]
        for record, changes in cases:
            with self.subTest(changes=changes), patch.dict(record, changes):
                with self.assertRaises(ci.ReuseUnavailable):
                    self.prepare()

    def test_duplicate_job_names_do_not_hide_a_missing_worker(self):
        self.api.jobs.append(source_job())
        with self.assertRaisesRegex(ci.ReuseUnavailable, "duplicate"):
            self.prepare()

    def test_jobs_that_checked_out_different_commits_invalidate_the_source(self):
        # GIVEN: A conflicting checkout precedes the verified merge checkout.
        other = f"{ci.MARKER_PREFIX}v2:{OTHER}:{BASE}:{HEAD}:{FINGERPRINT}"
        self.api.jobs.insert(0, source_job("build (ubuntu-latest)", other))
        # WHEN/THEN: Preflight rejects the source before accepting either job.
        with self.assertRaisesRegex(ci.ReuseUnavailable, "different commits"):
            self.prepare()

    def test_skipped_identity_and_optional_job_leave_verified_sibling_eligible(self):
        windows = source_job("build (windows-latest)", ci.MARKER_PREFIX)
        windows["steps"][-1]["conclusion"] = "skipped"
        self.api.jobs.extend([windows, {"name": "optional", "steps": [], "conclusion": "skipped"}])
        self.assertEqual(self.prepare()["jobs"], {"docs": FINGERPRINT})

    def test_new_attempt_during_preflight_invalidates_the_source(self):
        self.api.responses[RUN_PATH] = run_metadata(run_attempt=2)
        with self.assertRaisesRegex(ci.ReuseUnavailable, "reruns"):
            self.prepare()

    def test_api_failure_writes_empty_source_and_logs_why(self):
        self.api.responses[PREFIX + "/pulls/7"] = OSError("API temporarily unavailable")
        outputs, log = self.invoke(["prepare"])
        self.assertEqual(outputs, {"source": ""})
        self.assertEqual(log["decision"], "run_fresh")
        self.assertEqual(log["reason"], "evidence_unavailable")
        self.assertIn("API temporarily unavailable", log["message"])

    def test_malformed_event_and_queue_rerun_request_fresh_validation(self):
        for changes in (dict(GITHUB_RUN_ATTEMPT="2"), dict(GITHUB_SHA=OTHER), dict(payload={})):
            with self.subTest(changes=changes):
                outputs, _ = self.invoke(["prepare"], **changes)
                self.assertEqual(outputs, {"source": ""})


class PaginationTest(unittest.TestCase):
    def setUp(self):
        self.api = ci.GitHub("test-token")

    def test_reads_all_pages_with_the_job_filter_and_rejects_a_changing_count(self):
        # GIVEN: GitHub reports one more job than fits on the first page.
        jobs = [{"id": i} for i in range(101)]
        pages = [{"total_count": 101, "jobs": jobs[:100]}, {"total_count": 101, "jobs": jobs[100:]}]
        self.api.get = Mock(side_effect=pages)
        self.assertEqual(self.api.collection("items", "jobs", {"filter": "all"}), jobs)
        self.api.get.assert_called_with("items", {"filter": "all", "per_page": 100, "page": 2})
        # WHEN: A second read sees another job appear between pages.
        pages[1] = {"total_count": 102, "jobs": [{}, {}]}
        self.api.get.side_effect = pages
        # THEN: The verifier rejects the inconsistent job list.
        with self.assertRaisesRegex(ci.ReuseUnavailable, "changed"):
            self.api.collection("items", "jobs")

    def test_rejects_incomplete_or_oversized_api_results(self):
        cases = [{"total_count": 1, "jobs": []}, {"total_count": 1001, "jobs": []},
                 {"total_count": 1}, {"total_count": -1, "jobs": []},
                 {"total_count": True, "jobs": [{}]}, {"total_count": 0, "jobs": [{}]}]
        for response in cases:
            with self.subTest(response=response):
                self.api.get = Mock(return_value=response)
                with self.assertRaises(ci.ReuseUnavailable):
                    self.api.collection("items", "jobs")

    def test_http_requests_are_get_only_and_bounded(self):
        # GIVEN: The HTTP opener returns a small JSON object through its context manager.
        self.api.opener = MagicMock()
        response = self.api.opener.open.return_value.__enter__.return_value
        response.read.return_value = b'{"ok":true}'
        # WHEN: The client requests one page of results.
        self.assertEqual(self.api.get("repos/test/repo", {"page": 1}), {"ok": True})
        # THEN: It uses GET with a timeout and reads at most one byte past the size limit.
        request = self.api.opener.open.call_args.args[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertEqual(request.full_url, "https://api.github.com/repos/test/repo?page=1")
        self.assertEqual(self.api.opener.open.call_args.kwargs["timeout"], ci.TIMEOUT_SECONDS)
        response.read.assert_called_once_with(ci.MAX_RESPONSE_BYTES + 1)
        # WHEN: The next response exceeds the size limit.
        response.read.return_value = b"x" * (ci.MAX_RESPONSE_BYTES + 1)
        # THEN: The client rejects it before parsing JSON.
        with self.assertRaisesRegex(ci.ReuseUnavailable, "size limit"):
            self.api.get("repos/test/repo")

    def test_api_redirect_never_forwards_the_token(self):
        handler = next(h for h in self.api.opener.handlers if isinstance(h, ci.NoRedirects))
        with self.assertRaisesRegex(ci.ReuseUnavailable, "redirected"):
            handler.redirect_request(None, None, 302, "redirect", {}, "https://example.com/")


class CommandTest(unittest.TestCase):
    def test_checkout_head_uses_only_the_fixed_git_query_in_the_checkout(self):
        with patch.object(ci.subprocess, "run", return_value=Mock(stdout="  checkout\n")) as run:
            self.assertEqual(ci.read_checkout_head("/checkout"), "checkout")
        run.assert_called_once_with(["git", "rev-parse", "--verify", "HEAD"], cwd="/checkout",
                                    check=True, capture_output=True, encoding="utf-8",
                                    timeout=ci.TIMEOUT_SECONDS)

    def test_rust_versions_use_only_supported_queries_and_toolchains(self):
        commands = [("rustc", ["rustc", "-Vv"]), ("rustdoc", ["rustdoc", "-Vv"]),
                    ("cargo", ["cargo", "-Vv"]), ("clippy", ["clippy-driver", "--version"]),
                    ("miri", ["cargo", "miri", "--version"]),
                    ("nextest", ["cargo", "nextest", "--version"])]
        for tool, command in commands:
            for toolchain in ("stable", "nightly"):
                with self.subTest(tool=tool, toolchain=toolchain), patch.object(
                        ci.subprocess, "run", return_value=Mock(stdout="  version\n")) as run:
                    actual = ci.read_rust_tool_version(tool, toolchain, "/runner-temp")
                    self.assertEqual(actual, "version")
                    run.assert_called_once_with(["rustup", "run", toolchain, *command],
                                                cwd="/runner-temp", check=True,
                                                capture_output=True, encoding="utf-8",
                                                timeout=ci.TIMEOUT_SECONDS)

    def test_unsupported_tools_and_toolchains_never_start_a_process(self):
        cases = [("python", "stable"), ("cargo miri", "stable"), ("-Vv", "stable"),
                 ("rustc", "custom"), ("rustc", "--help"), ("rustc", "")]
        for tool, toolchain in cases:
            with self.subTest(tool=tool, toolchain=toolchain), patch.object(
                    ci.subprocess, "run") as run:
                with self.assertRaisesRegex(ci.ReuseUnavailable, "unsupported"):
                    ci.read_rust_tool_version(tool, toolchain, "/runner-temp")
                run.assert_not_called()

    def test_utf8_output_decodes_with_a_windows_default_encoding(self):
        # GIVEN: UTF-8 command output contains a byte rejected by the Windows code page.
        text = "tool version \u2190"
        for stream in ("stdout", "stderr"):
            with self.subTest(stream=stream), tempfile.TemporaryDirectory() as directory:
                command = [sys.executable, "-c",
                           f"import sys; sys.{stream}.buffer.write({text.encode('utf-8')!r})"]
                for name, read in self._readers(directory):
                    # WHEN: Python supplies real output using each helper's subprocess options.
                    with self.subTest(reader=name), patch.object(
                            ci.subprocess, "_text_encoding", return_value="cp1252"), patch.object(
                            ci.subprocess, "run", side_effect=lambda _, **options: run_command(
                                command, **options)):
                        actual = read()
                    # THEN: Both captured streams decode, and only stdout is returned.
                    self.assertEqual(actual, text if stream == "stdout" else "")

    def test_invalid_utf8_command_output_is_rejected(self):
        # GIVEN: A child writes invalid UTF-8 to one captured stream.
        for stream in ("stdout", "stderr"):
            with self.subTest(stream=stream), tempfile.TemporaryDirectory() as directory:
                command = [sys.executable, "-c",
                           f"import sys; sys.{stream}.buffer.write(bytes([255]))"]
                for name, read in self._readers(directory):
                    # WHEN: Each helper decodes the child's output using its subprocess options.
                    with self.subTest(reader=name), patch.object(
                            ci.subprocess, "run", side_effect=lambda _, **options: run_command(
                                command, **options)):
                        # THEN: Invalid bytes are rejected on stdout and stderr.
                        with self.assertRaises(UnicodeDecodeError):
                            read()

    def _readers(self, directory):
        return [("checkout", lambda: ci.read_checkout_head(directory)),
                ("rust", lambda: ci.read_rust_tool_version("rustc", "stable", directory))]


class JobTest(FixtureTest):
    def job(self, name="docs", *options, **env):
        return self.invoke(["job", "--toolchain", "stable", "--job-name", name, *options], **env)

    def prepare_matching_source(self, name="docs", *options):
        """Record the PR job's inputs and pass its verified result to the queue worker."""
        self.checkout = CHECKOUT
        pr, _ = self.job(name, *options, event="pull_request")
        self.api.jobs = [source_job(name, ci.MARKER_PREFIX + pr["identity"])]
        self.checkout = CANDIDATE
        source = self.prepare()
        self.env["CI_REUSE_SOURCE"] = json.dumps(source)
        return source

    def assert_runs_fresh(self, *args, **env):
        outputs, log = self.job(*args, **env)
        self.assertEqual(outputs, {"reuse": "false"})
        self.assertEqual(log["decision"], "run_fresh")
        return log

    def test_pr_identity_is_verified_before_the_queue_worker_records_a_match(self):
        # GIVEN: A PR worker records its checkout and image without reading the GitHub API.
        self.checkout = CHECKOUT
        pr, log = self.job(event="pull_request")
        self.assertEqual(pr["reuse"], "false")
        self.assertTrue(pr["identity"].startswith(f"v2:{CHECKOUT}:{BASE}:{HEAD}:"))
        self.assertEqual(log["inputs"]["image"]["ImageVersion"], self.env["ImageVersion"])
        self.assertEqual(self.api.calls, [])
        # WHEN: Actions publishes that identity and preflight selects the fork PR's job.
        self.api.jobs = [source_job("docs", ci.MARKER_PREFIX + pr["identity"])]
        outputs, log = self.invoke(["prepare", "--workflow", "build.yml"])
        self.assertEqual(set(outputs), {"source"})
        source = json.loads(outputs["source"])
        self.assertEqual(source["checkout_sha"], CHECKOUT)
        self.assertEqual(source["queue_sha"], CANDIDATE)
        self.assertEqual(source["head_repository"], FORK)
        self.assertEqual(source["run_id"], RUN)
        self.assertEqual(log["decision"], "source_verified")
        source_url = f"https://github.com/{REPO}/actions/runs/{RUN}"
        self.assertEqual(log["source_run"], source_url)
        self.assertIn((RUN_PATH + "/jobs", {"filter": "all", "per_page": 100, "page": 1}),
                      self.api.calls)
        # THEN: The queue worker matches its own checkout and inputs and rechecks the source run.
        self.checkout = CANDIDATE
        self.api.calls.clear()
        queue, log = self.job(CI_REUSE_SOURCE=outputs["source"])
        self.assertEqual(queue["reuse"], "true")
        self.assertTrue(queue["identity"].startswith(f"v2:{CANDIDATE}:{BASE}:{HEAD}:"))
        self.assertIn((RUN_PATH, None), self.api.calls)
        self.assertEqual(log["decision"], "would_reuse")
        self.assertEqual(log["reason"], "matching_inputs")
        self.assertEqual(log["job"], "docs")
        self.assertEqual(log["source_run"], source_url)

    def test_image_version_changes_reuse_results_and_keep_the_version_in_logs(self):
        self.prepare_matching_source()
        self.env["ImageVersion"] = "20261202.1"
        outputs, log = self.job()
        self.assertEqual(outputs["reuse"], "true")
        self.assertEqual(log["decision"], "would_reuse")
        self.assertEqual(log["inputs"]["image"]["ImageVersion"], "20261202.1")

    def test_platform_changes_require_fresh_validation(self):
        self.prepare_matching_source()
        for field, value in [("ImageOS", "ubuntu26"), ("RUNNER_OS", "Windows"),
                             ("RUNNER_ARCH", "ARM64")]:
            with self.subTest(field=field), patch.dict(self.env, {field: value}):
                log = self.assert_runs_fresh()
                self.assertEqual(log["reason"], "runtime_changed")
                self.assertEqual(log["changed"], ["image"])

    def test_reports_which_runtime_inputs_changed_and_runs_fresh(self):
        # GIVEN: The PR recorded its original runner image and Rust tools.
        self.prepare_matching_source()
        # WHEN: The queue uses another architecture and Rust compiler build.
        self.env["RUNNER_ARCH"] = "ARM64"
        for tool in ("rustc", "rustdoc"):
            self.versions[tool] = f"{tool} 1.94.0\ncommit-hash: 999"
        # THEN: The worker requests fresh validation and identifies the changed inputs.
        log = self.assert_runs_fresh()
        self.assertEqual(log["reason"], "runtime_changed")
        self.assertEqual(log["changed"], ["image", "rustc", "rustdoc"])

    def test_tool_version_changes_require_fresh_validation(self):
        options = ("--component", "clippy", "--component", "miri", "--nextest")
        self.prepare_matching_source("docs", *options)
        for field in ("cargo", "clippy", "miri", "nextest"):
            with self.subTest(field=field), patch.dict(
                    self.versions, {field: self.versions[field] + " changed"}):
                log = self.assert_runs_fresh("docs", *options)
                self.assertEqual(log["reason"], "runtime_changed")
                self.assertEqual(log["changed"], [field])

    def test_undecodable_command_output_omits_identity_and_runs_fresh(self):
        self.checkout = CHECKOUT
        for reader in ("read_head", "read_version"):
            with self.subTest(reader=reader), patch.object(self, reader, side_effect=(
                    UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid byte"))):
                log = self.assert_runs_fresh(event="pull_request")
                self.assertEqual(log["reason"], "evidence_unavailable")

    def test_diagnostic_tags_alone_cannot_authorize_a_match(self):
        source = self.prepare_matching_source()
        _, tags = source["jobs"]["docs"].split(".", 1)
        source["jobs"]["docs"] = "0" * 64 + "." + tags
        log = self.assert_runs_fresh(CI_REUSE_SOURCE=json.dumps(source))
        self.assertEqual(log["reason"], "runtime_changed")

    def test_wrong_local_checkout_never_records_or_reuses_a_result(self):
        self.prepare_matching_source()
        self.checkout = OTHER
        for event in ("pull_request", "merge_group"):
            with self.subTest(event=event):
                log = self.assert_runs_fresh(event=event)
                self.assertEqual(log["reason"], "checkout_mismatch")

    def test_worker_rechecks_the_source_run_before_reuse(self):
        self.prepare_matching_source()
        cases = [(run_metadata(run_attempt=2), "source_rerun"),
                 (run_metadata(status="in_progress", conclusion=None), "source_not_successful"),
                 (run_metadata(conclusion="failure"), "source_not_successful"),
                 (run_metadata(repository={"full_name": FORK}), "invalid_evidence")]
        for response, reason in cases:
            with self.subTest(response=response):
                self.api.responses[RUN_PATH] = response
                log = self.assert_runs_fresh()
                self.assertEqual(log["reason"], reason)
        self.api.responses[RUN_PATH] = OSError("timeout")
        log = self.assert_runs_fresh()
        self.assertIn("timeout", log["message"])

    def test_native_test_requires_the_same_ffi_selection(self):
        for name in ("test (ubuntu-latest)", "native tests (ubuntu-latest)"):
            with self.subTest(job=name):
                # GIVEN: A native-test job requires FFI evidence, regardless of its display name.
                required = "--require-ffi-selection"
                self.prepare_matching_source(name, required, "--ffi-changed", "false")
                # WHEN/THEN: The same selection permits a match; a different one runs fresh.
                outputs, log = self.job(name, required, "--ffi-changed", "false")
                self.assertEqual(outputs["reuse"], "true")
                self.assertEqual(log["decision"], "would_reuse")
                log = self.assert_runs_fresh(name, required, "--ffi-changed", "true")
                self.assertEqual(log["changed"], ["ffi_changed"])
                # WHEN/THEN: Missing or invalid selection evidence also requires fresh validation.
                for selection in (None, "", "unknown"):
                    with self.subTest(selection=selection):
                        options = [] if selection is None else ["--ffi-changed", selection]
                        log = self.assert_runs_fresh(name, required, *options)
                        self.assertIn("require FFI", log["message"])

    def test_missing_or_foreign_source_and_queue_rerun_never_reuse(self):
        source = self.prepare_matching_source()
        for raw in ("", "{"):
            self.assert_runs_fresh(CI_REUSE_SOURCE=raw)
        for changes in (dict(queue_sha=OTHER), dict(base_sha=OTHER), dict(repository=FORK),
                        dict(jobs={})):
            with self.subTest(changes=changes):
                self.assert_runs_fresh(CI_REUSE_SOURCE=json.dumps({**source, **changes}))
        log = self.assert_runs_fresh(GITHUB_RUN_ATTEMPT="2")
        self.assertEqual(log["reason"], "rerun")

    def test_pr_omits_identity_when_an_input_is_missing(self):
        self.checkout = CHECKOUT
        for name in ("ImageOS", "ImageVersion", "RUNNER_OS", "RUNNER_ARCH", "RUSTUP_TOOLCHAIN"):
            with self.subTest(name=name):
                self.assert_runs_fresh(event="pull_request", **{name: ""})
        self.versions["rustc"] = "unknown"
        log = self.assert_runs_fresh(event="pull_request")
        self.assertIn("version is unavailable", log["message"])

    def test_windows_image_keys_must_agree_regardless_of_case(self):
        expected = ci.runtime_inputs(self.env, "stable", [], False, None, self.read_version)
        windows = {name.upper(): value for name, value in self.env.items()}
        actual = ci.runtime_inputs(windows, "stable", [], False, None, self.read_version)
        self.assertEqual(actual, expected)
        windows["ImageVersion"] = "another-image"
        with self.assertRaisesRegex(ci.ReuseUnavailable, "ambiguous"):
            ci.runtime_inputs(windows, "stable", [], False, None, self.read_version)

    def test_optional_tool_versions_belong_to_jobs_that_use_them(self):
        self.env["RUSTUP_TOOLCHAIN"] = "nightly"
        base = ci.runtime_inputs(self.env, "nightly", [], False, None, self.read_version)
        full = ci.runtime_inputs(self.env, "nightly", ["miri", "clippy"], True, None,
                                 self.read_version)
        self.assertEqual(full["rustdoc"], self.versions["rustdoc"])
        self.assertEqual({key: full[key] for key in full.keys() - base.keys()},
                         {"clippy": "clippy 0.1.94", "miri": "miri 0.1.0",
                          "nextest": "cargo-nextest 0.9.132"})

    def test_non_queue_preflight_and_main_push_job_do_no_work(self):
        self.read_head = self.read_version = Mock(side_effect=AssertionError("unexpected probe"))
        for event in ("push", "pull_request"):
            self.assertEqual(self.invoke(["prepare"], event)[0], {"source": ""})
        self.assertEqual(self.job(event="push")[0], {"reuse": "false"})
        self.assertEqual(self.api.calls, [])


if __name__ == "__main__":
    unittest.main()
