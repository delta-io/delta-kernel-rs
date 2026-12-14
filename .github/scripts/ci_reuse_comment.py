"""Post one CI reuse summary for the queue build that actually merged a PR."""

import json
import os
import re
import subprocess
from pathlib import Path

MARKER = "<!-- merge-queue-ci-reuse -->"
QUEUE_BRANCH = re.compile(r"gh-readonly-queue/main/pr-([1-9][0-9]*)-[0-9a-f]{40}")


def summary(jobs):
    workers = []
    mode = None
    for job in jobs:
        steps = {step["name"]: step["conclusion"] for step in job.get("steps", [])}
        if job["name"] == "Find reusable PR build":
            for value in ("observe", "enforce"):
                if steps.get(f"Verified PR build: {value}") == "success":
                    mode = value
        if steps.get("Check for a matching job result") in ("success", "failure"):
            workers.append(steps)
    if not workers or mode is None:
        return None
    total = len(workers)
    if mode == "enforce":
        hits = sum(w.get("Reuse verified PR job") == "success" for w in workers)
        emoji = "🚀" if hits else "⚡"
        body = (f"{emoji} **[Merge Queue CI Result]** · "
                f"**{hits} of {total} jobs** reused passing PR results.")
        return body + " Those jobs skipped fresh validation." if hits else body
    hits = sum(w.get("Would reuse verified PR job") == "success" for w in workers)
    body = (f"👀 **[Merge Queue CI Result]** · Observe mode · "
            f"**{hits} of {total} jobs** matched passing PR results.")
    return body + " The queue ran them again." if hits else body


def api(path, *options, body=None):
    args = ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{path}", *options]
    if body is not None:
        args.extend(["--method", "POST", "--input", "-"])
    return json.loads(subprocess.check_output(
        args, input=json.dumps(body) if body is not None else None, text=True))


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    if "workflow_run" in event:
        run = event["workflow_run"]
        branch = QUEUE_BRANCH.fullmatch(run["head_branch"])
        if not branch:
            return
        pr = api(f"pulls/{branch[1]}")
        if pr["merge_commit_sha"] != run["head_sha"]:
            return
    else:
        pr = event["pull_request"]
    if not pr["merged_at"] or pr["base"]["ref"] != "main":
        return

    number = pr["number"]
    sha = pr["merge_commit_sha"]
    pages = api(f"actions/workflows/build.yml/runs?event=merge_group&head_sha={sha}&per_page=100",
                "--paginate", "--slurp")
    runs = [r for page in pages for r in page["workflow_runs"]
            if (branch := QUEUE_BRANCH.fullmatch(r["head_branch"])) and int(branch[1]) == number
            and r["head_sha"] == sha and r["created_at"] <= pr["merged_at"]]
    if len(runs) != 1:
        return
    run = runs[0]
    attempt = run["run_attempt"]
    path = f"actions/runs/{run['id']}/attempts"
    # A manual retry after merge cannot describe the attempt used to merge this PR.
    while attempt > 1 and run["run_started_at"] > pr["merged_at"]:
        attempt -= 1
        run = api(f"{path}/{attempt}")
    if run["status"] != "completed" or run["run_started_at"] > pr["merged_at"]:
        return
    pages = api(f"{path}/{attempt}/jobs?per_page=100", "--paginate", "--slurp")
    body = summary([job for page in pages for job in page["jobs"]])
    if body:
        comments = f"issues/{number}/comments"
        pages = api(comments + "?per_page=100", "--paginate", "--slurp")
        if not any(c["user"]["login"] == "github-actions[bot]" and MARKER in c["body"]
                   for page in pages for c in page):
            link = f"{run['html_url']}/attempts/{attempt}"
            api(comments, body={"body": f"{body}\n\n[Merge queue run]({link})\n\n{MARKER}"})


if __name__ == "__main__":
    main()
