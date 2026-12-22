#!/usr/bin/env python3
"""Determine whether a merge queue job can reuse a successful PR job.

Before a PR workload runs, the job command logs the full runtime inputs. The workflow records
the checked-out commit and a fingerprint of those inputs in an Actions step name.
On the queue, prepare runs once from the queue base. It verifies the PR run and file tree,
then gives each queue job the fingerprint from the PR job of the same name. The queue job
runs the job command again to compare the inputs on its own runner.

The candidate's build.yml controls which workloads participate and whether to act on a match.
Only opt in workloads whose results depend on the tested files and the inputs recorded here.
A workload that reads the event name or commit history can differ between a PR and a queue run.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

SHA = re.compile(r"[0-9a-f]{40}\Z")
# Tag i in a fingerprint describes RUNTIME_FIELDS[i]. Tags locate differences for the log, while
# the full SHA-256 digest covers every input, including fields whose short tags collide.
RUNTIME_FIELDS = ("image", "toolchain", "rustc", "cargo", "rustdoc", "clippy", "miri", "nextest",
                  "ffi_changed")
FINGERPRINT = re.compile(r"[0-9a-f]{64}" + r"\.[0-9a-f]{4}" * len(RUNTIME_FIELDS))
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
QUEUE_REF = re.compile(r"refs/heads/gh-readonly-queue/main/pr-([1-9][0-9]*)-[0-9a-f]{40}\Z")
MARKER_PREFIX = "CI result identity "
MARKER = re.compile(
    re.escape(MARKER_PREFIX) + r"v2:([0-9a-f]{40}):([0-9a-f]{40}):"
    r"([0-9a-f]{40}):(" + FINGERPRINT.pattern + r")\Z"
)
MAX_PAGES = 10
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_SOURCE_BYTES = 128 * 1024
TIMEOUT_SECONDS = 8


class ReuseUnavailable(Exception):
    """An input or observation cannot establish a reusable result."""

    def __init__(self, message: str, reason: str = "invalid_evidence"):
        super().__init__(message)
        self.reason = reason


class NoRedirects(urllib.request.HTTPRedirectHandler):
    """Keep the job's read-only token on the fixed GitHub API origin."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise ReuseUnavailable("GitHub API redirected the request")


class GitHub:
    """Read bounded JSON responses from GitHub without retrying a failing proof."""

    def __init__(self, token: str):
        require(bool(token), "GitHub token is unavailable")
        self.token = token
        self.opener = urllib.request.build_opener(NoRedirects())

    def get(self, path: str, params: dict | None = None) -> dict:
        require(not path.startswith(("/", "http")), "invalid GitHub API path")
        url = "https://api.github.com/" + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        request = urllib.request.Request(
            url,
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": "Bearer " + self.token,
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": "delta-kernel-ci-reuse",
            },
        )
        with self.opener.open(request, timeout=TIMEOUT_SECONDS) as response:
            raw = response.read(MAX_RESPONSE_BYTES + 1)
        require(len(raw) <= MAX_RESPONSE_BYTES, "GitHub API response exceeded the size limit")
        result = json.loads(raw)
        require(isinstance(result, dict), "GitHub API returned a non-object response")
        return result

    def collection(self, path: str, key: str, params: dict | None = None) -> list:
        """Read every reported page, or reject an incomplete or changing collection."""
        values = []
        total = None
        for page in range(1, MAX_PAGES + 1):
            response = self.get(path, {**(params or {}), "per_page": 100, "page": page})
            count = response.get("total_count")
            require(isinstance(count, int) and not isinstance(count, bool) and count >= 0,
                    "GitHub API did not report a valid collection size")
            require(count <= MAX_PAGES * 100, "GitHub API collection exceeds the page limit")
            require(total is None or total == count, "GitHub API collection changed while reading")
            total = count
            batch = response.get(key)
            require(isinstance(batch, list), "GitHub API omitted the collection")
            require(len(batch) <= 100 and all(isinstance(item, dict) for item in batch),
                    "GitHub API returned an invalid page")
            values.extend(batch)
            require(len(values) <= total, "GitHub API returned too many collection entries")
            if len(values) == total:
                return values
            require(bool(batch), "GitHub API returned an incomplete collection")
        raise ReuseUnavailable("GitHub API collection exceeded the page limit")


def require(condition: bool, message: str, reason: str = "invalid_evidence") -> None:
    if not condition:
        raise ReuseUnavailable(message, reason)


def checked_sha(value: object, description: str) -> str:
    require(isinstance(value, str) and SHA.fullmatch(value) is not None,
            description + " is not a full Git SHA")
    return value


def read_event(env: dict) -> dict:
    event = json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text())
    require(isinstance(event, dict), "GitHub event is not an object")
    return event


def repository_name(env: dict) -> str:
    name = env.get("GITHUB_REPOSITORY", "")
    require(REPOSITORY.fullmatch(name) is not None, "repository name is invalid")
    return name


def queue_context(event: dict, env: dict) -> tuple[str, str, int]:
    require(env.get("GITHUB_EVENT_NAME") == "merge_group", "this is not a merge queue run")
    require(env.get("GITHUB_RUN_ATTEMPT") == "1", "queue reruns use fresh validation", "queue_rerun")
    group = event.get("merge_group", {})
    require(isinstance(group, dict), "merge group is missing")
    require(group.get("base_ref") == "refs/heads/main", "queue base is not main")
    candidate = checked_sha(group.get("head_sha"), "queue candidate")
    base = checked_sha(group.get("base_sha"), "queue base")
    require(candidate == env.get("GITHUB_SHA"), "workflow SHA differs from queue candidate")
    match = QUEUE_REF.fullmatch(group.get("head_ref", ""))
    require(match is not None, "merge queue reference does not identify one PR")
    return candidate, base, int(match[1])


def validate_run(run: dict, repository: str, workflow: dict, head: str, fork: str) -> None:
    require(run.get("repository", {}).get("full_name") == repository,
            "source run belongs to another repository")
    require(run.get("head_repository", {}).get("full_name") == fork,
            "source run belongs to another PR fork")
    require(run.get("event") == "pull_request", "source run is not a pull_request run")
    require(run.get("workflow_id") == workflow["id"] and run.get("path") == workflow["path"],
            "source run uses another workflow")
    require(run.get("head_sha") == head, "source run tests another PR head")
    require(run.get("run_attempt") == 1, "source reruns use fresh validation", "source_rerun")
    require(run.get("status") == "completed" and run.get("conclusion") == "success",
            "latest source run did not complete successfully", "source_not_successful")


def prepare(event: dict, env: dict, api: GitHub, workflow_file: str, details: dict) -> dict:
    """Return the source run and a job-name-to-fingerprint map for this queue candidate.

    An absent identity leaves that worker out of the map. Conflicting evidence about
    the run, checkout, or CI policy invalidates the source for every worker.
    """
    require(workflow_file == "build.yml", "workflow is not supported for result reuse")
    repository = repository_name(env)
    prefix = "repos/" + repository
    candidate, base, number = queue_context(event, env)
    require(api.get(prefix + "/git/ref/heads/main").get("object", {}).get("sha") == base,
            "main advanced beyond the queue base", "base_changed")
    pull = api.get(prefix + f"/pulls/{number}")
    require(pull.get("state") == "open" and not pull.get("draft", False),
            "queue PR is not open and ready")
    require(pull.get("base", {}).get("ref") == "main"
            and pull.get("base", {}).get("repo", {}).get("full_name") == repository
            and pull.get("base", {}).get("sha") == base,
            "PR base differs from the queue base", "base_changed")
    head = checked_sha(pull.get("head", {}).get("sha"), "PR head")
    fork = pull.get("head", {}).get("repo", {}).get("full_name", "")
    require(isinstance(fork, str) and REPOSITORY.fullmatch(fork) is not None,
            "PR fork identity is missing")
    workflow = api.get(prefix + "/actions/workflows/" + workflow_file)
    require(isinstance(workflow.get("id"), int)
            and workflow.get("path") == ".github/workflows/" + workflow_file,
            "workflow identity is unavailable")
    # Multiple PR branches can point to the same commit. Choose the newest run for this PR
    # before checking its conclusion so an older success cannot hide a pending or failed build.
    runs = api.collection(prefix + f"/actions/workflows/{workflow['id']}/runs", "workflow_runs",
                          {"event": "pull_request", "head_sha": head})
    branch = pull["head"].get("ref")
    require(isinstance(branch, str) and bool(branch), "PR branch identity is missing")
    runs = [r for r in runs if r.get("head_branch") == branch
            and (r.get("head_repository") or {}).get("full_name") == fork]
    require(bool(runs), "no PR workflow run exists for this fork, branch and head", "no_source_run")
    require(all(isinstance(run.get("id"), int) and isinstance(run.get("created_at"), str)
                for run in runs), "source run ordering is unavailable")
    run = max(runs, key=lambda item: (item["created_at"], item["id"]))
    details["source_run"] = f"https://github.com/{repository}/actions/runs/{run['id']}"
    validate_run(run, repository, workflow, head, fork)

    # A job contributes a fingerprint only if Actions ran both the job and its identity step.
    # All contributing jobs must agree on which merge commit they checked out.
    jobs = api.collection(prefix + f"/actions/runs/{run['id']}/jobs", "jobs", {"filter": "all"})
    require(bool(jobs), "source workflow jobs are missing")
    names = [job.get("name") for job in jobs]
    require(all(isinstance(name, str) for name in names) and len(names) == len(set(names)),
            "source workflow has duplicate or invalid job names")
    markers = {}
    checkout = None
    for job in jobs:
        steps = job.get("steps", [])
        require(isinstance(steps, list), "source job steps are invalid")
        records = [step for step in steps
                   if isinstance(step, dict)
                   and str(step.get("name", "")).startswith(MARKER_PREFIX)]
        if not records:
            continue
        require(len(records) == 1, "source job has multiple input records")
        record = records[0]
        # Actions retains the bare step-name prefix when the PR probe produced no identity.
        if (record.get("name") == MARKER_PREFIX and record.get("status") == "completed"
                and record.get("conclusion") == "skipped"):
            continue
        marker = MARKER.fullmatch(record.get("name", ""))
        require(marker is not None, "source job input record is malformed")
        require(job.get("run_id") == run["id"] and job.get("run_attempt") == 1
                and isinstance(job.get("runner_id"), int) and job["runner_id"] > 0
                and job.get("status") == "completed" and job.get("conclusion") == "success",
                "input record does not belong to a successful executed source job")
        require(record.get("status") == "completed" and record.get("conclusion") == "success",
                "source input record did not execute successfully")
        actual, recorded_base, recorded_head, fingerprint = marker.groups()
        require(recorded_base == base and recorded_head == head,
                "source input record tests another base or PR head")
        require(checkout is None or checkout == actual, "source jobs checked out different commits")
        checkout = actual
        markers[job["name"]] = fingerprint
    require(checkout is not None and bool(markers), "source run has no usable input records")
    commits = {}

    def commit(sha: str) -> dict:
        if sha not in commits:
            value = api.get(prefix + "/git/commits/" + sha)
            require(value.get("sha") == sha, "GitHub returned another Git commit")
            checked_sha(value.get("tree", {}).get("sha"), "Git tree")
            require(isinstance(value.get("parents"), list), "Git commit parents are missing")
            commits[sha] = value
        return commits[sha]

    queued = commit(candidate)
    tested = commit(checkout)
    # The queue squashes onto main, while PR CI checks out a two-parent merge. Compare parents
    # to establish which revisions were combined, then compare trees to establish identical files.
    require([parent.get("sha") for parent in queued["parents"]] == [base],
            "queue candidate is not a single PR on its base", "queue_parents_changed")
    require([parent.get("sha") for parent in tested["parents"]] == [base, head],
            "PR build did not test this exact base and PR head", "tested_parents_changed")
    require(queued["tree"]["sha"] == tested["tree"]["sha"],
            "PR and queue runs have different file trees", "tree_changed")
    # A workflow can publish its own step names. Check the CI policy against the trusted base
    # on the API-reported PR head as well as the commits named in the evidence.
    policy_trees = []
    build_scripts = []
    root_trees = {}
    for sha in (base, head, checkout, candidate):
        root = commit(sha)["tree"]["sha"]
        if root not in root_trees:
            root_trees[root] = api.get(prefix + "/git/trees/" + root, {"recursive": "1"})
        tree = root_trees[root]
        require(tree.get("sha") == root, "GitHub returned another Git tree")
        require(tree.get("truncated") is False and isinstance(tree.get("tree"), list),
                "GitHub returned an incomplete Git tree")
        paths = set()
        scripts = []
        for entry in tree["tree"]:
            require(isinstance(entry, dict) and isinstance(entry.get("path"), str)
                    and bool(entry["path"]), "Git tree entry has no valid path")
            path = entry["path"]
            require(path not in paths, "Git tree contains duplicate paths")
            paths.add(path)
            if path.split("/")[-1] == "build.rs":
                require((entry.get("mode"), entry.get("type")) in (
                    ("100644", "blob"), ("100755", "blob"), ("120000", "blob"),
                    ("040000", "tree"), ("160000", "commit")),
                    "build script has an invalid Git mode or type")
                scripts.append((path, entry["mode"], entry["type"],
                                checked_sha(entry.get("sha"), "build script")))
        build_scripts.append(sorted(scripts))
        policies = [entry for entry in tree["tree"]
                    if entry.get("path") == ".github" and entry.get("type") == "tree"]
        require(len(policies) == 1, "CI policy tree is missing or ambiguous")
        policy_trees.append(checked_sha(policies[0].get("sha"), "CI policy tree"))
    require(len(set(policy_trees)) == 1, "CI workflow or helper policy changed", "policy_changed")
    require(all(scripts == build_scripts[0] for scripts in build_scripts),
            "repository build scripts changed", "build_script_changed")
    current = api.get(prefix + f"/actions/runs/{run['id']}")
    validate_run(current, repository, workflow, head, fork)
    require(current.get("id") == run["id"], "source run identity changed")
    return {"version": 2, "repository": repository, "workflow": workflow_file,
            "workflow_id": workflow["id"], "path": workflow["path"], "run_id": run["id"],
            "head_repository": fork, "head_sha": head, "base_sha": base,
            "checkout_sha": checkout, "queue_sha": candidate, "jobs": markers}


def read_checkout_head(directory: str) -> str:
    """Return the checkout's HEAD commit using a fixed Git query."""
    return subprocess.run(["git", "rev-parse", "--verify", "HEAD"], cwd=directory,
                          check=True, capture_output=True, encoding="utf-8",
                          timeout=TIMEOUT_SECONDS).stdout.strip()


def read_rust_tool_version(tool: str, toolchain: str, directory: str) -> str:
    """Read a supported Rust tool's version from the stable or nightly toolchain."""
    commands = {"rustc": ["rustc", "-Vv"],
                "rustdoc": ["rustdoc", "-Vv"],
                "cargo": ["cargo", "-Vv"],
                "clippy": ["clippy-driver", "--version"],
                "miri": ["cargo", "miri", "--version"],
                "nextest": ["cargo", "nextest", "--version"]}
    require(tool in commands, "Rust tool is unsupported")
    require(toolchain in ("stable", "nightly"), "Rust toolchain is unsupported")
    return subprocess.run(["rustup", "run", toolchain, *commands[tool]], cwd=directory,
                          check=True, capture_output=True, encoding="utf-8",
                          timeout=TIMEOUT_SECONDS).stdout.strip()


def runtime_inputs(env: dict, toolchain: str, components: list[str], nextest: bool,
                   ffi_changed: str | None, read_version=read_rust_tool_version) -> dict:
    """Read the hosted image and probe Rust tools outside the checkout."""
    require(env.get("RUSTUP_TOOLCHAIN") == toolchain,
            "job does not retain the fingerprinted Rust toolchain")
    image = {}
    for name in ("ImageOS", "ImageVersion", "RUNNER_OS", "RUNNER_ARCH"):
        value = env.get(name, env.get(name.upper()))
        require(env.get(name.upper(), value) == value, "runner image identity is ambiguous")
        require(isinstance(value, str) and bool(value) and len(value) <= 256
                and "\n" not in value and "\r" not in value,
                "runner image identity is unavailable")
        image[name] = value
    require(ffi_changed in (None, "true", "false"), "FFI test selection is invalid")
    require(set(components) <= {"clippy", "miri"}, "Rust component is unsupported")
    directory = env.get("RUNNER_TEMP")
    require(bool(directory) and Path(directory).is_dir(),
            "runner temporary directory is unavailable")
    tools = [("rustc", "rustc "), ("rustdoc", "rustdoc "), ("cargo", "cargo ")]
    for component in sorted(set(components)):
        expected = "clippy " if component == "clippy" else "miri "
        tools.append((component, expected))
    if nextest:
        tools.append(("nextest", "cargo-nextest "))
    versions = {}
    for name, expected in tools:
        output = read_version(name, toolchain, directory).strip()
        require(output.startswith(expected) and len(output) <= 16 * 1024,
                name + " version is unavailable")
        versions[name] = output
    return {"toolchain": toolchain, "image": image, **versions, "ffi_changed": ffi_changed}


def runtime_fingerprint(inputs: dict) -> str:
    # Image revisions can change unrelated software without changing the job's platform or tools.
    inputs = {**inputs, "image": {key: value for key, value in inputs["image"].items()
                                 if key != "ImageVersion"}}

    def digest(value):
        return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()

    tags = [digest(inputs.get(key))[:4] for key in RUNTIME_FIELDS]
    return ".".join([digest(inputs), *tags])


def job_result(event: dict, env: dict, args: argparse.Namespace, details: dict, api=None,
               read_head=read_checkout_head, read_version=read_rust_tool_version) -> dict:
    """Publish a PR identity or report whether this queue worker matches its source job."""
    result = {"reuse": "false"}
    event_name = env.get("GITHUB_EVENT_NAME")
    if event_name not in ("pull_request", "merge_group"):
        return result
    repository = repository_name(env)
    require(env.get("GITHUB_RUN_ATTEMPT") == "1", "reruns use fresh validation", "rerun")
    # The all-features workload uses the path filter to select an extra FFI test. PR and queue
    # events obtain the changed files differently. Other native configurations pass a fixed value.
    if args.require_ffi_selection:
        require(args.ffi_changed in ("true", "false"),
                "native tests require FFI selection evidence")
    source = None
    if event_name == "merge_group":
        candidate, base, _ = queue_context(event, env)
        raw = env.get("CI_REUSE_SOURCE", "")
        require(bool(raw) and len(raw) <= MAX_SOURCE_BYTES, "see Find reusable PR build",
                "no_preflight_proof")
        source = json.loads(raw)
        require(isinstance(source, dict) and source.get("version") == 2
                and source.get("repository") == repository
                and source.get("workflow") == "build.yml"
                and source.get("path") == ".github/workflows/build.yml"
                and source.get("queue_sha") == candidate and source.get("base_sha") == base,
                "source proof belongs to another queue candidate")
        head = checked_sha(source.get("head_sha"), "source PR head")
        checked_sha(source.get("checkout_sha"), "source checkout")
        checkout = candidate
        require(isinstance(source.get("jobs"), dict)
                and isinstance(source.get("run_id"), int) and source["run_id"] > 0
                and isinstance(source.get("workflow_id"), int) and source["workflow_id"] > 0,
                "source proof identity is incomplete")
        details["source_run"] = f"https://github.com/{repository}/actions/runs/{source['run_id']}"
    else:
        pull = event.get("pull_request", {})
        require(pull.get("base", {}).get("ref") == "main"
                and pull.get("base", {}).get("repo", {}).get("full_name") == repository,
                "PR base is not main in this repository")
        base = checked_sha(pull.get("base", {}).get("sha"), "PR base")
        head = checked_sha(pull.get("head", {}).get("sha"), "PR head")
        checkout = checked_sha(env.get("GITHUB_SHA"), "PR merge checkout")
    # A workflow can set a checkout ref independently of the event SHA. Both the producer and
    # the consumer must be on the commit they claim to validate.
    require(read_head(env["GITHUB_WORKSPACE"]) == checkout,
            "checked-out HEAD differs from the event SHA", "checkout_mismatch")
    inputs = runtime_inputs(env, args.toolchain, args.component, args.nextest,
                            args.ffi_changed, read_version)
    details["inputs"] = inputs
    fingerprint = runtime_fingerprint(inputs)
    result["identity"] = ":".join(("v2", checkout, base, head, fingerprint))
    if source is None:
        return result
    expected = source["jobs"].get(args.job_name)
    require(isinstance(expected, str) and FINGERPRINT.fullmatch(expected) is not None,
            "source job did not publish an authenticated input record", "no_job_record")
    if expected != fingerprint:
        changed = [key for key, old, new in zip(RUNTIME_FIELDS, expected.split(".")[1:],
                                                fingerprint.split(".")[1:]) if old != new]
        details["changed"] = changed
        raise ReuseUnavailable("compare runtime inputs with the source job log", "runtime_changed")
    if api is None:
        api = GitHub(env.get("GITHUB_TOKEN", ""))
    # A source rerun can start while this worker is waiting for a runner.
    current = api.get(f"repos/{repository}/actions/runs/{source['run_id']}")
    validate_run(current, repository,
                 {"id": source["workflow_id"], "path": source["path"]}, head,
                 source.get("head_repository", ""))
    require(current.get("id") == source["run_id"], "source run identity changed")
    result["reuse"] = "true"
    return result


def write_outputs(outputs: dict, env: dict) -> None:
    destination = env.get("GITHUB_OUTPUT")
    require(bool(destination), "GitHub output file is unavailable")
    with open(destination, "a", encoding="utf-8") as output:
        for name, value in outputs.items():
            require(isinstance(value, str) and "\n" not in value and "\r" not in value,
                    "output must be a single line")
            output.write(name + "=" + value + "\n")


def main(argv=None, env=None, api=None, read_head=read_checkout_head,
         read_version=read_rust_tool_version) -> int:
    """Write verified reuse outputs, or request fresh CI when evidence is unavailable."""
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    prepare_parser = subparsers.add_parser("prepare")
    prepare_parser.add_argument("--workflow", default="build.yml")
    job_parser = subparsers.add_parser("job")
    job_parser.add_argument("--toolchain", choices=("stable", "nightly"), required=True)
    job_parser.add_argument("--job-name", required=True)
    job_parser.add_argument("--component", choices=("clippy", "miri"), action="append",
                            default=[])
    job_parser.add_argument("--nextest", action="store_true")
    job_parser.add_argument("--require-ffi-selection", action="store_true")
    job_parser.add_argument("--ffi-changed")
    args = parser.parse_args(argv)
    env = dict(os.environ if env is None else env)
    outputs = {"source": ""} if args.command == "prepare" else {"reuse": "false"}
    details = {"decision": "run_fresh", "reason": "unsupported_event"}
    if args.command == "job":
        details["job"] = args.job_name
    try:
        event_name = env.get("GITHUB_EVENT_NAME")
        if args.command == "prepare" and event_name == "merge_group":
            api = api or GitHub(env.get("GITHUB_TOKEN", ""))
            source = prepare(read_event(env), env, api, args.workflow, details)
            serialized = json.dumps(source, sort_keys=True, separators=(",", ":"))
            require(len(serialized) <= MAX_SOURCE_BYTES, "source proof exceeds the output limit")
            outputs["source"] = serialized
            details.update(decision="source_verified", reason="matching_pr_build")
        elif args.command == "job" and event_name in ("pull_request", "merge_group"):
            outputs = job_result(read_event(env), env, args, details, api, read_head, read_version)
            if outputs["reuse"] == "true":
                details.update(decision="would_reuse", reason="matching_inputs")
            else:
                details.update(decision="recorded", reason="pr_inputs")
    except (ReuseUnavailable, OSError, ValueError, KeyError, TypeError, AttributeError,
            subprocess.SubprocessError) as error:
        outputs = {"source": ""} if args.command == "prepare" else {"reuse": "false"}
        reason = error.reason if isinstance(error, ReuseUnavailable) else "evidence_unavailable"
        details.update(reason=reason, message=str(error))
    print("CI result reuse: " + json.dumps(details, sort_keys=True))
    write_outputs(outputs, env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
