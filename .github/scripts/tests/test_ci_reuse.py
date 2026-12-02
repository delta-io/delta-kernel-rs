"""Exercise the CI proof through recorded GitHub objects and isolated runtime probes."""

from __future__ import annotations

import argparse
import copy
import importlib.util
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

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


def run_metadata(**changes):
    value = {"id": RUN, "repository": {"full_name": REPO},
             "head_repository": {"full_name": FORK}, "head_branch": "feature",
             "head_sha": HEAD, "event": "pull_request", "workflow_id": WORKFLOW["id"],
             "path": WORKFLOW["path"], "run_attempt": 1, "status": "completed",
             "conclusion": "success", "created_at": "2026-12-01T00:00:00Z"}
    return {**value, **changes}


def marker(fingerprint="4" * 64, checkout=CHECKOUT, base=BASE, head=HEAD):
    return ci.MARKER_PREFIX + ":".join(("v1", checkout, base, head, fingerprint))


def source_job(name="docs", fingerprint="4" * 64):
    return {"id": 301, "run_id": RUN, "run_attempt": 1, "name": name,
            "runner_id": 101, "status": "completed", "conclusion": "success",
            "steps": [{"name": "Set up job", "status": "completed", "conclusion": "success"},
                      {"name": marker(fingerprint), "status": "completed",
                       "conclusion": "success"}]}


def queue_event():
    return {"merge_group": {"head_sha": CANDIDATE, "base_sha": BASE,
                            "base_ref": "refs/heads/main",
                            "head_ref": f"refs/heads/gh-readonly-queue/main/pr-7-{BASE}"}}


def pull_event():
    return {"pull_request": {"base": {"sha": BASE, "ref": "main",
                                      "repo": {"full_name": REPO}},
                             "head": {"sha": HEAD}}}


def git_commit(sha, tree, parents):
    return {"sha": sha, "tree": {"sha": tree}, "parents": [{"sha": p} for p in parents]}


class FakeGitHub(ci.GitHub):
    def __init__(self):
        self.responses = {
            PREFIX + "/git/ref/heads/main": {"object": {"sha": BASE}},
            PREFIX + "/pulls/7": {"state": "open", "draft": False,
                                   "base": {"sha": BASE, "ref": "main",
                                            "repo": {"full_name": REPO}},
                                   "head": {"sha": HEAD, "ref": "feature",
                                            "repo": {"full_name": FORK}}},
            PREFIX + "/actions/workflows/build.yml": copy.deepcopy(WORKFLOW),
            PREFIX + f"/actions/workflows/{WORKFLOW['id']}/runs": {
                "total_count": 1, "workflow_runs": [run_metadata()]},
            PREFIX + f"/actions/runs/{RUN}/jobs": {"total_count": 1, "jobs": [source_job()]},
            PREFIX + f"/actions/runs/{RUN}": run_metadata(),
            PREFIX + "/git/commits/" + BASE: git_commit(BASE, BASE_TREE, [OTHER]),
            PREFIX + "/git/commits/" + HEAD: git_commit(HEAD, HEAD_TREE, [BASE]),
            PREFIX + "/git/commits/" + CHECKOUT: git_commit(CHECKOUT, TREE, [BASE, HEAD]),
            PREFIX + "/git/commits/" + CANDIDATE: git_commit(CANDIDATE, TREE, [BASE]),
        }
        for tree in (TREE, BASE_TREE, HEAD_TREE):
            self.responses[PREFIX + "/git/trees/" + tree] = {
                "sha": tree, "truncated": False,
                "tree": [{"path": ".github", "type": "tree", "sha": POLICY}]}
        self.calls = []

    def get(self, path, params=None):
        self.calls.append((path, params))
        key = (path, params.get("page", 1)) if params else path
        value = self.responses.get(key, self.responses.get(path))
        if isinstance(value, Exception):
            raise value
        if value is None:
            raise AssertionError(f"unexpected API request: {path} {params}")
        return copy.deepcopy(value)


class FixtureTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.env = {"GITHUB_EVENT_NAME": "merge_group", "GITHUB_REPOSITORY": REPO,
                    "GITHUB_SHA": CANDIDATE, "GITHUB_RUN_ATTEMPT": "1",
                    "GITHUB_RUN_ID": "101", "GITHUB_TOKEN": "test-token",
                    "RUSTUP_TOOLCHAIN": "stable", "RUNNER_TEMP": self.directory.name,
                    "ImageOS": "ubuntu24", "ImageVersion": "20261201.1",
                    "RUNNER_OS": "Linux", "RUNNER_ARCH": "X64"}
        self.api = FakeGitHub()
        self.args = argparse.Namespace(toolchain="stable", component=[], nextest=False,
                                       ffi_changed=None, job_name="docs")

    def prepare(self):
        return ci.prepare(queue_event(), self.env, self.api, "build.yml")

    def probe(self, command, directory):
        self.assertEqual(directory, self.directory.name)
        self.assertEqual(command[:3], ["rustup", "run", self.args.toolchain])
        tool = command[3]
        if tool == "cargo" and command[4:] == ["nextest", "--version"]:
            return "cargo-nextest 0.9.132"
        if tool == "cargo" and command[4:] == ["miri", "--version"]:
            return "miri 0.1.0 (123)"
        return {"rustc": "rustc 1.94.0\nbinary: rustc\ncommit-hash: 123",
                "rustdoc": "rustdoc 1.94.0\ncommit-hash: 123",
                "cargo": "cargo 1.94.0\ncommit-hash: 456", "miri": "miri 0.1.0 (123)",
                "clippy-driver": "clippy 0.1.94 (123)",
                "rustfmt": "rustfmt 1.8.0 (123)"}[tool]

    def source(self):
        fingerprint = ci.runtime_fingerprint(self.env, self.args.toolchain, self.args.component,
                                             self.args.nextest, self.args.ffi_changed, self.probe)
        source = self.prepare()
        source["jobs"] = {self.args.job_name: fingerprint}
        self.env["CI_REUSE_SOURCE"] = json.dumps(source)
        return source

    def invoke(self, command, event, env=None):
        target = Path(self.directory.name)
        event_path, output_path = target / "event.json", target / "output"
        event_path.write_text(json.dumps(event))
        output_path.write_text("")
        values = {**self.env, **(env or {}), "GITHUB_EVENT_PATH": str(event_path),
                  "GITHUB_OUTPUT": str(output_path)}
        with redirect_stdout(io.StringIO()) as logs:
            status = ci.main(command, values, self.api, self.probe)
        self.assertEqual(status, 0)
        outputs = dict(line.split("=", 1) for line in output_path.read_text().splitlines())
        return outputs, logs.getvalue()


class PrepareTest(FixtureTest):
    def test_accepts_same_base_and_tree_from_successful_fork_pr(self):
        # GIVEN: GitHub reports an executed source job on the same base and file tree.
        source = self.prepare()
        # THEN: only authenticated job input fingerprints are returned for runtime comparison.
        self.assertEqual(source["jobs"], {"docs": "4" * 64})
        self.assertEqual(source["checkout_sha"], CHECKOUT)
        self.assertEqual(source["queue_sha"], CANDIDATE)
        self.assertEqual(source["head_repository"], FORK)
        self.assertIn((PREFIX + f"/actions/runs/{RUN}/jobs",
                       {"filter": "all", "per_page": 100, "page": 1}), self.api.calls)

    def test_rejects_candidate_base_tree_and_policy_mismatches(self):
        cases = [
            (PREFIX + "/git/ref/heads/main", lambda v: v["object"].update(sha=OTHER)),
            (PREFIX + "/git/commits/" + CANDIDATE,
             lambda v: v.update(parents=[{"sha": OTHER}])),
            (PREFIX + "/git/commits/" + CANDIDATE,
             lambda v: v.update(parents=[{"sha": BASE}, {"sha": OTHER}])),
            (PREFIX + "/git/commits/" + CHECKOUT,
             lambda v: v.update(parents=[{"sha": OTHER}, {"sha": HEAD}])),
            (PREFIX + "/git/commits/" + CHECKOUT,
             lambda v: v.update(tree={"sha": OTHER})),
            (PREFIX + "/git/trees/" + HEAD_TREE,
             lambda v: v["tree"][0].update(sha=OTHER)),
            (PREFIX + "/git/trees/" + BASE_TREE, lambda v: v.update(truncated=True)),
        ]
        for path, mutate in cases:
            with self.subTest(path=path, mutate=mutate):
                self.api = FakeGitHub()
                mutate(self.api.responses[path])
                with self.assertRaises(ci.ReuseUnavailable):
                    self.prepare()

    def test_rejects_wrong_event_repository_workflow_head_fork_and_rerun(self):
        cases = [dict(event="push"), dict(repository={"full_name": FORK}),
                 dict(head_repository={"full_name": REPO}), dict(workflow_id=92),
                 dict(path=".github/workflows/other.yml"), dict(head_sha=OTHER),
                 dict(run_attempt=2), dict(status="in_progress", conclusion=None),
                 dict(conclusion="failure"), dict(conclusion="cancelled"),
                 dict(head_branch="another-feature")]
        for changes in cases:
            with self.subTest(changes=changes):
                self.api = FakeGitHub()
                self.api.responses[PREFIX + f"/actions/workflows/{WORKFLOW['id']}/runs"][
                    "workflow_runs"] = [run_metadata(**changes)]
                with self.assertRaises(ci.ReuseUnavailable):
                    self.prepare()

    def test_latest_unsuccessful_run_does_not_revive_an_older_success(self):
        # GIVEN: the same PR head has an old successful run and a newer pending run.
        self.api.responses[PREFIX + f"/actions/workflows/{WORKFLOW['id']}/runs"] = {
            "total_count": 2, "workflow_runs": [run_metadata(),
                run_metadata(id=RUN + 1, status="queued", conclusion=None,
                             created_at="2026-12-01T01:00:00Z")]}
        # WHEN/THEN: selecting the latest run rejects reuse before reading jobs from the old run.
        with self.assertRaisesRegex(ci.ReuseUnavailable, "did not complete"):
            self.prepare()
        self.assertFalse(any(path.endswith("/jobs") for path, _ in self.api.calls))

    def test_rejects_forged_missing_duplicate_and_unsuccessful_markers(self):
        changes = [lambda j: j.update(runner_id=None), lambda j: j.update(run_attempt=2),
                   lambda j: j.update(run_id=RUN + 1), lambda j: j.update(conclusion="skipped"),
                   lambda j: j["steps"][1].update(conclusion="skipped"),
                   lambda j: j["steps"][1].update(name=marker(base=OTHER)),
                   lambda j: j["steps"][1].update(name=marker(head=OTHER)),
                   lambda j: j["steps"].append(copy.deepcopy(j["steps"][1])),
                   lambda j: j.update(steps=[]),
                   lambda j: j["steps"][1].update(name=ci.MARKER_PREFIX + "v1:bad")]
        for mutate in changes:
            with self.subTest(mutate=mutate):
                self.api = FakeGitHub()
                mutate(self.api.responses[PREFIX + f"/actions/runs/{RUN}/jobs"]["jobs"][0])
                with self.assertRaises(ci.ReuseUnavailable):
                    self.prepare()

    def test_duplicate_job_names_do_not_hide_a_missing_worker(self):
        jobs = self.api.responses[PREFIX + f"/actions/runs/{RUN}/jobs"]
        jobs["jobs"].append(copy.deepcopy(jobs["jobs"][0]))
        jobs["total_count"] = 2
        with self.assertRaisesRegex(ci.ReuseUnavailable, "duplicate"):
            self.prepare()

    def test_optional_jobs_need_not_publish_input_markers(self):
        jobs = self.api.responses[PREFIX + f"/actions/runs/{RUN}/jobs"]
        jobs["jobs"].append({"name": "optional", "steps": [], "conclusion": "skipped"})
        jobs["total_count"] = 2
        self.assertEqual(self.prepare()["jobs"], {"docs": "4" * 64})

    def test_new_attempt_during_preflight_invalidates_the_source(self):
        self.api.responses[PREFIX + f"/actions/runs/{RUN}"] = run_metadata(run_attempt=2)
        with self.assertRaisesRegex(ci.ReuseUnavailable, "reruns"):
            self.prepare()

    def test_prepare_entrypoint_publishes_one_complete_source_output(self):
        outputs, logs = self.invoke(["prepare", "--workflow", "build.yml"], queue_event())
        self.assertEqual(set(outputs), {"source"})
        self.assertEqual(json.loads(outputs["source"])["run_id"], RUN)
        self.assertIn("verified PR build", logs)

    def test_api_failure_writes_only_empty_proof_and_explains_fallback(self):
        self.api.responses[PREFIX + "/pulls/7"] = OSError("API temporarily unavailable")
        outputs, logs = self.invoke(["prepare"], queue_event())
        self.assertEqual(outputs, {"source": ""})
        self.assertIn("fresh validation", logs)
        self.assertIn("API temporarily unavailable", logs)

    def test_main_push_and_pr_prepare_do_not_contact_github(self):
        for event in ("push", "pull_request"):
            with self.subTest(event=event):
                self.api = FakeGitHub()
                output, _ = self.invoke(["prepare"], {}, {"GITHUB_EVENT_NAME": event})
                self.assertEqual(output, {"source": ""})
                self.assertEqual(self.api.calls, [])

    def test_malformed_event_and_queue_rerun_request_fresh_validation(self):
        cases = [(queue_event(), {"GITHUB_RUN_ATTEMPT": "2"}),
                 (queue_event(), {"GITHUB_SHA": OTHER}), ({"merge_group": {}}, {})]
        for event, env in cases:
            with self.subTest(event=event, env=env):
                outputs, _ = self.invoke(["prepare"], event, env)
                self.assertEqual(outputs, {"source": ""})


class PaginationTest(unittest.TestCase):
    def test_reads_all_pages_and_preserves_job_filter(self):
        api = FakeGitHub()
        api.responses["items"] = {"total_count": 101, "jobs": [{"id": i} for i in range(100)]}
        api.responses[("items", 2)] = {"total_count": 101, "jobs": [{"id": 100}]}
        self.assertEqual(len(api.collection("items", "jobs", {"filter": "all"})), 101)
        self.assertEqual(api.calls[-1][1], {"filter": "all", "per_page": 100, "page": 2})

    def test_missing_changing_and_overlarge_collections_are_not_evidence(self):
        cases = [{"total_count": 1, "jobs": []}, {"total_count": 1001, "jobs": []},
                 {"total_count": 1}, {"total_count": -1, "jobs": []},
                 {"total_count": True, "jobs": [{}]},
                 {"total_count": 0, "jobs": [{}]}]
        for response in cases:
            with self.subTest(response=response):
                api = FakeGitHub()
                api.responses["items"] = response
                with self.assertRaises(ci.ReuseUnavailable):
                    api.collection("items", "jobs")
        api.responses["items"] = {"total_count": 101, "jobs": [{}] * 100}
        api.responses[("items", 2)] = {"total_count": 102, "jobs": [{}, {}]}
        with self.assertRaisesRegex(ci.ReuseUnavailable, "changed"):
            api.collection("items", "jobs")

    def test_http_requests_are_get_only_and_bounded(self):
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=None)
        response.read.return_value = b'{"ok":true}'
        api = ci.GitHub("test-token")
        api.opener = Mock()
        api.opener.open.return_value = response
        self.assertEqual(api.get("repos/test/repo", {"page": 1}), {"ok": True})
        request = api.opener.open.call_args.args[0]
        self.assertEqual(request.get_method(), "GET")
        self.assertEqual(request.full_url, "https://api.github.com/repos/test/repo?page=1")
        self.assertEqual(api.opener.open.call_args.kwargs["timeout"], ci.TIMEOUT_SECONDS)
        self.assertEqual(response.read.call_args.args, (ci.MAX_RESPONSE_BYTES + 1,))
        response.read.return_value = b"x" * (ci.MAX_RESPONSE_BYTES + 1)
        with self.assertRaisesRegex(ci.ReuseUnavailable, "size limit"):
            api.get("repos/test/repo")

    def test_api_redirect_never_forwards_the_token(self):
        with self.assertRaisesRegex(ci.ReuseUnavailable, "redirected"):
            ci.NoRedirects().redirect_request(None, None, 302, "redirect", {},
                                             "https://example.com/")


class JobTest(FixtureTest):
    def test_pr_records_actual_merge_checkout_without_contacting_github(self):
        outputs, _ = self.invoke(["job", "--toolchain", "stable", "--job-name", "docs"],
                                 pull_event(), {"GITHUB_EVENT_NAME": "pull_request",
                                                "GITHUB_SHA": CHECKOUT})
        self.assertEqual(outputs["reuse"], "false")
        self.assertTrue(outputs["identity"].startswith(f"v1:{CHECKOUT}:{BASE}:{HEAD}:"))
        self.assertEqual(self.api.calls, [])

    def test_matching_runtime_reuses_only_a_current_successful_source(self):
        # GIVEN: a trusted preflight selected a job whose installed inputs match this runner.
        self.source()
        # WHEN: this queue worker rechecks the source run after acquiring its runner.
        result = ci.job_result(queue_event(), self.env, self.args, self.api, self.probe)
        # THEN: it may omit validation, with the queue candidate retained in its own identity.
        self.assertEqual(result["reuse"], "true")
        self.assertTrue(result["identity"].startswith(f"v1:{CANDIDATE}:{BASE}:{HEAD}:"))
        self.assertEqual(self.api.calls[-1][0], PREFIX + f"/actions/runs/{RUN}")

    def test_queue_entrypoint_publishes_reuse_only_after_complete_verification(self):
        self.source()
        outputs, logs = self.invoke(["job", "--toolchain", "stable", "--job-name", "docs"],
                                    queue_event())
        self.assertEqual(outputs["reuse"], "true")
        self.assertIn("reusing matching successful PR job", logs)

    def test_image_and_compiler_changes_force_fresh_validation(self):
        self.source()
        self.env["ImageVersion"] = "20261202.1"
        with self.assertRaisesRegex(ci.ReuseUnavailable, "changed"):
            ci.job_result(queue_event(), self.env, self.args, self.api, self.probe)
        self.env["ImageVersion"] = "20261201.1"
        original = self.probe

        def changed(command, directory):
            return original(command, directory).replace("commit-hash: 123", "commit-hash: 999")

        with self.assertRaisesRegex(ci.ReuseUnavailable, "changed"):
            ci.job_result(queue_event(), self.env, self.args, self.api, changed)

    def test_failed_or_rerun_source_invalidates_previously_verified_inputs(self):
        self.source()
        for changes in (dict(run_attempt=2), dict(status="in_progress", conclusion=None),
                        dict(conclusion="failure"), dict(repository={"full_name": FORK})):
            with self.subTest(changes=changes):
                self.api.responses[PREFIX + f"/actions/runs/{RUN}"] = run_metadata(**changes)
                with self.assertRaises(ci.ReuseUnavailable):
                    ci.job_result(queue_event(), self.env, self.args, self.api, self.probe)

    def test_ffi_changed_flag_is_part_of_native_test_identity(self):
        self.args.job_name = "test (ubuntu-latest)"
        self.args.ffi_changed = "false"
        self.source()
        self.args.ffi_changed = "true"
        with self.assertRaisesRegex(ci.ReuseUnavailable, "selection changed"):
            ci.job_result(queue_event(), self.env, self.args, self.api, self.probe)
        self.args.ffi_changed = None
        with self.assertRaisesRegex(ci.ReuseUnavailable, "require FFI"):
            ci.job_result(queue_event(), self.env, self.args, self.api, self.probe)

    def test_missing_or_foreign_source_and_target_rerun_never_reuse(self):
        source = self.source()
        variants = ["", "{", json.dumps({**source, "queue_sha": OTHER}),
                    json.dumps({**source, "base_sha": OTHER}),
                    json.dumps({**source, "repository": FORK}),
                    json.dumps({**source, "jobs": {}})]
        for raw in variants:
            with self.subTest(raw=raw):
                outputs, _ = self.invoke(
                    ["job", "--toolchain", "stable", "--job-name", "docs"], queue_event(),
                    {"CI_REUSE_SOURCE": raw})
                self.assertEqual(outputs, {"reuse": "false"})
        outputs, _ = self.invoke(["job", "--toolchain", "stable", "--job-name", "docs"],
                                 queue_event(), {"GITHUB_RUN_ATTEMPT": "2"})
        self.assertEqual(outputs, {"reuse": "false"})

    def test_missing_versions_or_image_do_not_publish_partial_identity(self):
        for name in ("ImageOS", "ImageVersion", "RUNNER_OS", "RUNNER_ARCH", "RUSTUP_TOOLCHAIN"):
            with self.subTest(name=name):
                outputs, _ = self.invoke(
                    ["job", "--toolchain", "stable", "--job-name", "docs"], pull_event(),
                    {"GITHUB_EVENT_NAME": "pull_request", "GITHUB_SHA": CHECKOUT, name: ""})
                self.assertEqual(outputs, {"reuse": "false"})
        with self.assertRaisesRegex(ci.ReuseUnavailable, "version is unavailable"):
            ci.runtime_fingerprint(self.env, "stable", [], False, None, lambda *_: "unknown")

    def test_windows_uppercase_environment_keys_preserve_image_identity(self):
        # GIVEN: Python's Windows environment mapping uppercases every variable name.
        expected = ci.runtime_fingerprint(self.env, "stable", [], False, None, self.probe)
        windows_keys = {name.upper(): value for name, value in self.env.items()}
        # WHEN/THEN: canonicalizing key case preserves the observed image and compiler inputs.
        actual = ci.runtime_fingerprint(windows_keys, "stable", [], False, None, self.probe)
        self.assertEqual(actual, expected)

    def test_conflicting_image_key_cases_are_not_reusable_evidence(self):
        self.env["IMAGEVERSION"] = "another-image"
        with self.assertRaisesRegex(ci.ReuseUnavailable, "ambiguous"):
            ci.runtime_fingerprint(self.env, "stable", [], False, None, self.probe)

    def test_miri_clippy_and_nextest_versions_are_included(self):
        calls = []
        self.args.toolchain = "nightly"
        self.env["RUSTUP_TOOLCHAIN"] = "nightly"

        def probe(command, directory):
            calls.append(command)
            return self.probe(command, directory)

        base = ci.runtime_fingerprint(self.env, "nightly", [], False, None, probe)
        full = ci.runtime_fingerprint(self.env, "nightly", ["miri", "clippy"], True, None, probe)
        self.assertNotEqual(base, full)
        self.assertIn(["rustup", "run", "nightly", "cargo", "miri", "--version"], calls)
        self.assertIn(["rustup", "run", "nightly", "clippy-driver", "--version"], calls)
        self.assertIn(["rustup", "run", "nightly", "cargo", "nextest", "--version"], calls)
        self.assertIn(["rustup", "run", "nightly", "rustdoc", "-Vv"], calls)

    def test_source_api_failure_commits_no_reuse_or_identity_output(self):
        self.source()
        self.api.responses[PREFIX + f"/actions/runs/{RUN}"] = OSError("timeout")
        outputs, logs = self.invoke(["job", "--toolchain", "stable", "--job-name", "docs"],
                                    queue_event())
        self.assertEqual(outputs, {"reuse": "false"})
        self.assertIn("timeout", logs)

    def test_main_push_performs_no_probe_and_never_reuses(self):
        with patch.object(ci, "runtime_fingerprint",
                          side_effect=AssertionError("unexpected probe")):
            output, _ = self.invoke(["job", "--toolchain", "stable", "--job-name", "docs"],
                                     {}, {"GITHUB_EVENT_NAME": "push"})
        self.assertEqual(output, {"reuse": "false"})
        self.assertEqual(self.api.calls, [])


if __name__ == "__main__":
    unittest.main()
