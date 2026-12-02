#!/usr/bin/env python3
"""Verify an existing PR result before omitting merge queue build work.

The prepare command authenticates a successful PR run and its tested Git objects against the
queue candidate. The job command compares the current runner and installed Rust tools with an
executed source job. GitHub stores each job's input identity in a successful step name; uploaded
artifacts and PR-authored success flags are not evidence. Missing or uncertain evidence means
fresh validation, including when GitHub's APIs or local version probes are unavailable.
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
FINGERPRINT = re.compile(r"[0-9a-f]{64}\Z")
REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+\Z")
QUEUE_REF = re.compile(r"refs/heads/gh-readonly-queue/main/pr-([1-9][0-9]*)-[0-9a-f]{40}\Z")
MARKER_PREFIX = "CI result identity "
MARKER = re.compile(
    re.escape(MARKER_PREFIX) + r"v1:([0-9a-f]{40}):([0-9a-f]{40}):"
    r"([0-9a-f]{40}):([0-9a-f]{64})\Z"
)
MAX_PAGES = 10
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_SOURCE_BYTES = 128 * 1024
TIMEOUT_SECONDS = 8


class ReuseUnavailable(Exception):
    """An input or observation cannot establish a reusable result."""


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


def require(condition: bool, reason: str) -> None:
    if not condition:
        raise ReuseUnavailable(reason)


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
    require(env.get("GITHUB_RUN_ATTEMPT") == "1", "queue reruns use fresh validation")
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
    require(run.get("run_attempt") == 1, "source reruns use fresh validation")
    require(run.get("status") == "completed" and run.get("conclusion") == "success",
            "latest source run did not complete successfully")


def prepare(event: dict, env: dict, api: GitHub, workflow_file: str) -> dict:
    """Authenticate one prior successful run; individual jobs still compare runtime inputs."""
    require(workflow_file == "build.yml", "workflow is not supported for result reuse")
    repository = repository_name(env)
    prefix = "repos/" + repository
    candidate, base, number = queue_context(event, env)
    require(api.get(prefix + "/git/ref/heads/main").get("object", {}).get("sha") == base,
            "main advanced beyond the queue base")
    pull = api.get(prefix + f"/pulls/{number}")
    require(pull.get("state") == "open" and not pull.get("draft", False),
            "queue PR is not open and ready")
    require(pull.get("base", {}).get("ref") == "main"
            and pull.get("base", {}).get("repo", {}).get("full_name") == repository
            and pull.get("base", {}).get("sha") == base,
            "PR base differs from the queue base")
    head = checked_sha(pull.get("head", {}).get("sha"), "PR head")
    fork = pull.get("head", {}).get("repo", {}).get("full_name", "")
    require(isinstance(fork, str) and REPOSITORY.fullmatch(fork) is not None,
            "PR fork identity is missing")
    workflow = api.get(prefix + "/actions/workflows/" + workflow_file)
    require(isinstance(workflow.get("id"), int)
            and workflow.get("path") == ".github/workflows/" + workflow_file,
            "workflow identity is unavailable")
    runs = api.collection(prefix + f"/actions/workflows/{workflow['id']}/runs", "workflow_runs",
                          {"event": "pull_request", "head_sha": head})
    require(bool(runs), "no PR workflow run exists for this head")
    require(all(isinstance(run.get("id"), int) and isinstance(run.get("created_at"), str)
                for run in runs), "source run ordering is unavailable")
    run = max(runs, key=lambda item: (item["created_at"], item["id"]))
    validate_run(run, repository, workflow, head, fork)
    require(run.get("head_branch") == pull.get("head", {}).get("ref"),
            "source run belongs to another PR branch")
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
        marker = MARKER.fullmatch(records[0].get("name", ""))
        require(marker is not None, "source job input record is malformed")
        require(job.get("run_id") == run["id"] and job.get("run_attempt") == 1
                and isinstance(job.get("runner_id"), int) and job["runner_id"] > 0
                and job.get("status") == "completed" and job.get("conclusion") == "success",
                "input record does not belong to a successful executed source job")
        require(records[0].get("status") == "completed"
                and records[0].get("conclusion") == "success",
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
    require([parent.get("sha") for parent in queued["parents"]] == [base],
            "queue candidate is not a single PR on its base")
    require([parent.get("sha") for parent in tested["parents"]] == [base, head],
            "PR build did not test this exact base and PR head")
    require(queued["tree"]["sha"] == tested["tree"]["sha"],
            "PR and queue runs have different file trees")
    policy_trees = []
    root_trees = {}
    for sha in (base, head, checkout, candidate):
        root = commit(sha)["tree"]["sha"]
        if root not in root_trees:
            root_trees[root] = api.get(prefix + "/git/trees/" + root)
        tree = root_trees[root]
        require(tree.get("sha") == root, "GitHub returned another Git tree")
        require(not tree.get("truncated", False) and isinstance(tree.get("tree"), list),
                "GitHub returned an incomplete Git tree")
        policies = [entry for entry in tree["tree"]
                    if entry.get("path") == ".github" and entry.get("type") == "tree"]
        require(len(policies) == 1, "CI policy tree is missing or ambiguous")
        policy_trees.append(checked_sha(policies[0].get("sha"), "CI policy tree"))
    # The API's PR-head SHA is authoritative. Checking it also prevents a modified PR workflow
    # from authenticating its own fabricated marker by naming an unrelated merge commit.
    require(len(set(policy_trees)) == 1, "CI workflow or helper policy changed")
    current = api.get(prefix + f"/actions/runs/{run['id']}")
    validate_run(current, repository, workflow, head, fork)
    require(current.get("id") == run["id"], "source run identity changed")
    return {"version": 1, "repository": repository, "workflow": workflow_file,
            "workflow_id": workflow["id"], "path": workflow["path"], "run_id": run["id"],
            "head_repository": fork, "head_sha": head, "base_sha": base,
            "checkout_sha": checkout, "queue_sha": candidate, "jobs": markers}


def runtime_fingerprint(env: dict, toolchain: str, components: list[str], nextest: bool,
                        ffi_changed: str | None, probe=None) -> str:
    """Hash the installed Rust tools, runner image, and event-dependent test selection."""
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
    commands = [("rustc", ["rustc", "-Vv"], "rustc "),
                ("rustdoc", ["rustdoc", "-Vv"], "rustdoc "),
                ("cargo", ["cargo", "-Vv"], "cargo ")]
    for component in sorted(set(components)):
        command = (["clippy-driver", "--version"] if component == "clippy"
                   else ["cargo", "miri", "--version"])
        expected = "clippy " if component == "clippy" else "miri "
        commands.append((component, command, expected))
    if nextest:
        commands.append(("nextest", ["cargo", "nextest", "--version"], "cargo-nextest "))
    versions = {}
    for name, command, expected in commands:
        arguments = ["rustup", "run", toolchain, *command]
        if probe is None:
            result = subprocess.run(arguments, cwd=directory, check=True, capture_output=True,
                                    text=True, timeout=TIMEOUT_SECONDS)
            output = result.stdout.strip()
        else:
            output = probe(arguments, directory).strip()
        require(output.startswith(expected) and len(output) <= 16 * 1024,
                name + " version is unavailable")
        versions[name] = output
    data = {"version": 1, "toolchain": toolchain, "image": image, "tools": versions,
            "ffi_changed": ffi_changed}
    encoded = json.dumps(data, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def job_result(event: dict, env: dict, args: argparse.Namespace, api=None, probe=None) -> dict:
    """Record PR inputs, or reuse one authenticated job with identical current runtime inputs."""
    result = {"reuse": "false"}
    event_name = env.get("GITHUB_EVENT_NAME")
    if event_name not in ("pull_request", "merge_group"):
        return result
    repository = repository_name(env)
    require(env.get("GITHUB_RUN_ATTEMPT") == "1", "reruns use fresh validation")
    if args.job_name.startswith("test ("):
        require(args.ffi_changed in ("true", "false"),
                "native tests require FFI selection evidence")
    source = None
    if event_name == "merge_group":
        candidate, base, _ = queue_context(event, env)
        raw = env.get("CI_REUSE_SOURCE", "")
        require(bool(raw) and len(raw) <= MAX_SOURCE_BYTES, "no verified PR source is available")
        source = json.loads(raw)
        require(isinstance(source, dict) and source.get("version") == 1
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
    else:
        pull = event.get("pull_request", {})
        require(pull.get("base", {}).get("ref") == "main"
                and pull.get("base", {}).get("repo", {}).get("full_name") == repository,
                "PR base is not main in this repository")
        base = checked_sha(pull.get("base", {}).get("sha"), "PR base")
        head = checked_sha(pull.get("head", {}).get("sha"), "PR head")
        checkout = checked_sha(env.get("GITHUB_SHA"), "PR merge checkout")
    fingerprint = runtime_fingerprint(env, args.toolchain, args.component, args.nextest,
                                      args.ffi_changed, probe)
    result["identity"] = ":".join(("v1", checkout, base, head, fingerprint))
    if source is None:
        return result
    expected = source["jobs"].get(args.job_name)
    require(isinstance(expected, str) and FINGERPRINT.fullmatch(expected) is not None,
            "source job did not publish an authenticated input record")
    require(expected == fingerprint, "compiler, runner image, or test selection changed")
    if api is None:
        api = GitHub(env.get("GITHUB_TOKEN", ""))
    current = api.get(f"repos/{repository}/actions/runs/{source['run_id']}")
    validate_run(current, repository,
                 {"id": source["workflow_id"], "path": source["path"]}, head,
                 source.get("head_repository", ""))
    require(current.get("id") == source["run_id"], "source run identity changed")
    # A partial queue rerun cannot reuse an earlier preflight output; queue_context rejects it.
    # This read also rejects a PR run that was rerun or invalidated while this runner waited.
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


def main(argv=None, env=None, api=None, probe=None) -> int:
    """Write only complete proofs; every expected evidence failure requests normal CI."""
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
    job_parser.add_argument("--ffi-changed", choices=("true", "false"))
    args = parser.parse_args(argv)
    env = dict(os.environ if env is None else env)
    outputs = {"source": ""} if args.command == "prepare" else {"reuse": "false"}
    try:
        if args.command == "prepare" and env.get("GITHUB_EVENT_NAME") != "merge_group":
            reason = "fresh validation outside the merge queue"
        elif args.command == "job" and env.get("GITHUB_EVENT_NAME") not in (
                "pull_request", "merge_group"):
            reason = "fresh validation outside PR and queue runs"
        else:
            event = read_event(env)
            if args.command == "prepare":
                api = api or GitHub(env.get("GITHUB_TOKEN", ""))
                source = prepare(event, env, api, args.workflow)
                serialized = json.dumps(source, sort_keys=True, separators=(",", ":"))
                require(len(serialized) <= MAX_SOURCE_BYTES,
                        "source proof exceeds the output limit")
                outputs["source"] = serialized
                reason = f"verified PR build run {source['run_id']} for per-job input comparison"
            else:
                outputs = job_result(event, env, args, api, probe)
                reason = ("reusing matching successful PR job" if outputs["reuse"] == "true"
                          else "recorded inputs; running validation")
    except (ReuseUnavailable, OSError, ValueError, KeyError, TypeError, AttributeError,
            subprocess.SubprocessError) as error:
        # Outputs are committed together only after verification; a failed proof never leaves a
        # partially written reuse=true or source result for subsequent steps to consume.
        outputs = {"source": ""} if args.command == "prepare" else {"reuse": "false"}
        reason = "fresh validation: " + str(error)
    print("CI result reuse: " + reason.replace("\n", " ").replace("\r", " "))
    write_outputs(outputs, env)
    return 0


if __name__ == "__main__":
    sys.exit(main())
