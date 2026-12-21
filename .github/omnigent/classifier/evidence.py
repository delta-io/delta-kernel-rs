"""Collect the full scoped change and human discussion at the verdict's verified revision."""

import json
from pathlib import Path, PurePosixPath
import re
import subprocess
from urllib.parse import quote

from finding_publication import PublicationError
from review_diff import changed_lines, file_sections, section_paths
from review_guidance import discover_guidance
from review_scope import resolve_review_base
from verdict import fingerprint, pr_problem, read_comments

from .golden import is_golden, is_test

ROOT = Path(__file__).resolve().parents[3]
FILE_KINDS = ("tests", "goldens", "docs", "generated", "other")
THREADS = """query($owner:String!, $name:String!, $number:Int!, $endCursor:String) {
  repository(owner:$owner, name:$name) { pullRequest(number:$number) {
    reviewThreads(first:100, after:$endCursor) {
      nodes { isResolved isOutdated comments(first:1) { nodes { fullDatabaseId } } }
      pageInfo { hasNextPage endCursor }
    }
  } }
}"""
COMMAND = re.compile(r"/(?:review(?:\s+full)?|verdict|automerge|trigger|target-commit)", re.I)


class Superseded(Exception):
    """The verdict no longer describes an open, ready PR at this revision."""


def current_pr(github, revision):
    pr = github.read(f"repos/{revision['repository']}/pulls/{revision['pr_number']}")
    if pr_problem(pr, revision["head"], revision["base"]):
        raise Superseded()
    return pr


def author_identity(user):
    """Return the GitHub account to check, or None when the author cannot be identified."""
    if not isinstance(user, dict):
        return None
    login, user_id = user.get("login"), user.get("id")
    if not isinstance(login, str) or not login or type(user_id) is not int or user_id <= 0:
        return None
    return {"login": login, "id": user_id}


def author_write_access(github, repo, author) -> bool | None:
    """Check the PR author's access to the target repository. None means unverified."""
    if author is None:
        return None

    # The command requester can be a maintainer reviewing someone else's fork. Bind the
    # login lookup to the account on the PR, even if that login has since been reassigned.
    try:
        login = quote(author["login"], safe="")
        permission = github.read(f"repos/{repo}/collaborators/{login}/permission")
    except PublicationError:
        return None
    user = permission.get("user") if isinstance(permission, dict) else None
    if not isinstance(user, dict) or type(user.get("id")) is not int or user["id"] != author["id"]:
        return None
    if permission.get("permission") in ("write", "maintain", "admin"):
        return True
    if permission.get("permission") in ("none", "read", "triage"):
        return False
    return None


def collect(github, revision, pr, coverage=None, *, expected_scope=None):
    """Return the material inputs and their fingerprints. Incomplete evidence cannot be scored."""
    repo, number = revision["repository"], revision["pr_number"]
    try:
        base = resolve_review_base(pr, repo, github.read)
    except ValueError:
        # A stack parent can diverge while its child's head and target branch stay put.
        # During publication this invalidates a previously resolved scope.
        if expected_scope:
            raise Superseded() from None
        raise
    if expected_scope and base != expected_scope:
        raise Superseded()
    if coverage is None:
        coverage = {}
    files, merge_base, guidance, gaps = _change(github, repo, base, pr, coverage)
    discussion = _discussion(github, repo, number)
    coverage["discussion"] = True
    author = author_identity(pr.get("user"))
    identity = {
        "url": f"https://github.com/{repo}/pull/{number}",
        "author": author["login"] if author else "unknown",
        "title": pr["title"], "body": pr.get("body") or "", "state": pr["state"],
        "draft": pr["draft"], "head": revision["head"], "base": revision["base"],
        "scoped_base": base, "merge_base": merge_base,
        "team_membership": "unknown",
    }
    previous = {file["previous_filename"]: file["previous_url"]
                for file in files if file.get("previous_filename")}
    current = {file["path"]: file["url"] for file in files}
    paths = previous | current
    urls = [identity["url"], *(c["url"] for c in discussion if c.get("url"))]
    projects = sorted({name for path in paths if "/" in path
                       and (name := path.split("/")[0]) not in ("", ".", "..")
                       and (ROOT / name / "Cargo.toml").is_file()})
    # Count the verified comparison before the model sees any summaries. A rename can have
    # two citation paths, but it contributes its additions and deletions only once.
    counts = dict.fromkeys(FILE_KINDS, 0)
    for file in files:
        counts[_file_kind(file["path"])] += file["additions"] + file["deletions"]
    sources = {"author": author, "files": paths, "line_counts": counts,
               "discussion": urls, "projects": projects,
               "areas": sorted({path.split("/")[0] for path in paths})}
    # A replacement at a rename's old path makes that path alone ambiguous.
    if reused := previous.keys() & current.keys():
        sources["previous_files"] = {path: previous[path] for path in sorted(reused)}
    # Amending a commit message changes file links but leaves the patch intact. Rebasing the
    # same patch onto a different merge base changes the code it applies to.
    diff = [{k: v for k, v in f.items() if k not in ("url", "previous_url")} for f in files]
    digests = {"diff": fingerprint([merge_base, diff]), "guidance": fingerprint([guidance, gaps]),
               "discussion": fingerprint([identity, discussion])}
    # A role change alone should not cause a model call. Association is supplementary
    # context and cannot establish the author's current repository permissions.
    identity["association"] = pr.get("author_association") or "unknown"
    return ({"completeness": coverage, "pr": identity, "discussion": discussion,
             "files": files, "guidance": guidance,
             "areas": sources["areas"], "projects": projects, "gaps": gaps}, sources, digests)


def lines_changed(sources):
    """Count every changed line, including files with no recognized category."""
    counts = sources["line_counts"]
    if (counts.keys() != set(FILE_KINDS)
            or any(type(n) is not int or n < 0 for n in counts.values())):
        raise ValueError("Invalid line counts")
    return sum(counts.values())


def _file_kind(filename):
    # Categories are estimates for tuning only. In particular, inline Rust tests share
    # their implementation's path. No path or file extension can reduce the size minimum.
    path = PurePosixPath(filename)
    if is_golden(path):
        return "goldens"
    if is_test(path):
        return "tests"
    if "docs" in path.parts or path.suffix in (".md", ".mdx", ".rst"):
        return "docs"
    if ("generated" in path.parts or path.stem == "generated"
            or path.name in ("Cargo.lock", "package-lock.json")):
        return "generated"
    return "other"


def _discussion(github, repo, number):
    comments = []
    threads = {}
    for item in read_comments(github, repo, number, set()):
        author = (item["author"] or "").lower()
        body = (item.get("body") or "").strip()
        if (not author or item["author_type"] == "Bot" or author.endswith("[bot]")
                or author in ("dependabot", "renovate")
                or (body and all(COMMAND.fullmatch(line.strip())
                                 for line in body.splitlines() if line.strip()))):
            continue
        comments.append(item)
        if item["id"].startswith("inline-"):
            root = item.get("in_reply_to_id") or int(item["id"].split("-")[1])
            threads.setdefault(root, []).append(item)
    if threads:
        owner, name = repo.split("/")
        for page in github.pages("graphql", "-f", f"query={THREADS}", "-f", f"owner={owner}",
                                 "-f", f"name={name}", "-F", f"number={number}"):
            for thread in page["data"]["repository"]["pullRequest"]["reviewThreads"]["nodes"]:
                nodes = thread["comments"]["nodes"]
                if not nodes:
                    raise ValueError("Incomplete review threads")
                # REST reply IDs can exceed GraphQL's signed 32-bit databaseId.
                root = int(nodes[0]["fullDatabaseId"])
                for item in threads.pop(root, []):
                    item.update(resolved=thread["isResolved"], outdated=thread["isOutdated"])
        if threads:
            raise ValueError("Incomplete review threads")
    return comments


def _raw_diff(endpoint, *, timeout):
    result = subprocess.run(["gh", "api", "-H", "Accept: application/vnd.github.diff", endpoint],
                            capture_output=True, timeout=timeout, check=True)
    return result.stdout.decode("utf-8")


def _empty_file(status, headers):
    # Empty files have no hunks. A zero line count alone could also mean a missing patch.
    modes = {"added": "new", "removed": "deleted"}
    if status not in modes:
        return False
    index = re.search(rf"^{modes[status]} file mode [0-7]+\n"
                      r"index ([0-9a-f]{7,40})\.\.([0-9a-f]{7,40})$", headers, re.M)
    if not index:
        return False
    absent, blob = index.groups() if status == "added" else index.groups()[::-1]
    return not absent.strip("0") and "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391".startswith(blob)


def _change(github, repo, base, pr, coverage):
    head = pr["head"]["sha"]
    endpoint = f"repos/{repo}/compare/{base}...{head}"
    comparison = github.read(endpoint)
    metadata = comparison["files"]
    # GitHub caps comparison metadata at 300 files. A stack child's changed_files counts
    # inherited files as well, so it cannot certify the scoped comparison.
    if (not metadata or len(metadata) >= 300
            or (base == pr["base"]["sha"] and len(metadata) != pr["changed_files"])):
        raise ValueError("Incomplete file inventory")
    coverage["files"] = True
    merge_base = comparison["merge_base_commit"]["sha"]
    if not isinstance(merge_base, str) or not re.fullmatch("[0-9a-f]{40}", merge_base):
        raise ValueError("Invalid comparison base")

    # Read the unified diff even when the per-file API omits patches. It also carries mode
    # changes and rename headers that would otherwise disappear from the reuse decision.
    sections = {}
    for section in file_sections(_raw_diff(endpoint, timeout=github.timeout(60))):
        old, new = section_paths(section)
        path = new or old
        if not section.startswith("diff --git ") or not path or path in sections:
            raise ValueError("Unrecognized diff section")
        sections[path] = old, new, section

    def link(sha, path):
        return f"https://github.com/{repo}/blob/{sha}/{quote(path)}"

    files = []
    for entry in metadata:
        path, status = entry["filename"], entry["status"]
        if any(type(entry[k]) is not int or entry[k] < 0 for k in ("additions", "deletions")):
            raise ValueError("Invalid line counts")
        old, new, section = sections.pop(path)
        headers, separator, hunks = section.partition("\n@@")
        patch = (separator + hunks).removeprefix("\n")
        previous = entry.get("previous_filename")
        mode_change = re.search(r"^old mode [0-7]+\nnew mode [0-7]+$", headers, re.M)
        added = deleted = 0
        if patch:
            parsed = changed_lines(section)
            if parsed is None:
                raise ValueError("Incomplete patch")
            lines, added = parsed
            deleted = len(lines) - added
        if ((not patch and status != "renamed" and not mode_change
             and not _empty_file(status, headers))
                or (status == "renamed" and (not previous or (old, new) != (previous, path)))
                or added != entry["additions"] or deleted != entry["deletions"]
                or "Binary files " in headers or "GIT binary patch" in headers):
            raise ValueError("Incomplete patch")
        file = {"path": path, "status": status, "patch": patch, "headers": headers,
                "additions": entry["additions"], "deletions": entry["deletions"],
                "url": link(merge_base if status == "removed" else head, path)}
        if not patch:
            file["metadata_only"] = True
        if previous:
            file.update(previous_filename=previous, previous_url=link(merge_base, previous))
        files.append(file)
    if sections:
        raise ValueError("Incomplete comparison metadata")

    coverage["patches"] = True
    selection = discover_guidance(ROOT, "", metadata)
    guidance = [{"path": path, "directories": scopes, "text": (ROOT / path).read_text()}
                for path, scopes in {"AGENTS.md": ["."], **selection.guides}.items()]
    gaps = list(selection.gaps)
    _add_referenced_guidance(files, guidance, gaps)
    return files, merge_base, guidance, gaps


def _add_referenced_guidance(files, guidance, gaps):
    paths = {PurePosixPath(name) for file in files
             for name in (file["path"], file.get("previous_filename")) if name}
    # Select task-specific guides without following arbitrary links in Markdown.
    references = {}
    # A hunk inside an inline Rust test can omit both the test attribute and the module name.
    rust = any(path.suffix == ".rs" for path in paths)
    if rust or any(is_test(path) or path.is_relative_to("test-utils") or path.stem == "test_utils"
                   for path in paths):
        references["AGENTS/testing.md"] = {"scope": "Tests, test helpers and test tables"}
    if rust:
        references["AGENTS/api-naming.md"] = {"scope": "Rust function names and rustdoc verbs"}
    for name, directories in (
        (".github/omnigent/TESTING.md", (".github/omnigent",)),
        ("kernel/tests/README.md", ("kernel/tests/data",)),
        ("kernel/src/metrics/README.md", ("kernel/src/metrics",)),
        ("kernel/error_catalog/README.md",
         ("kernel/error_catalog", "kernel/src/error/delta_error_condition")),
        ("docs/user-guide/README.md", ("docs/user-guide",)),
    ):
        applicable = [directory for directory in directories
                      if any(path.is_relative_to(directory) for path in paths)]
        if applicable:
            references[name] = {"directories": applicable}

    root = ROOT.resolve(strict=True)
    for name, scope in references.items():
        try:
            reference = (root / name).resolve(strict=True)
            reference.relative_to(root)
            contents = reference.read_text(encoding="utf-8")
        except (OSError, RuntimeError, ValueError):
            gaps.append(f"Unavailable guidance: {name}")
        else:
            guidance.append({"path": name, **scope, "text": contents})


def add_context(github, packet, repo):
    """Bound supplementary context separately. Never shorten the patch or human feedback."""
    gaps = packet["gaps"]
    gaps.extend(["team membership unavailable", "no external correction history",
                 "related stack diffs not loaded"])
    try:
        history = github.read(f"repos/{repo}/pulls?state=closed&sort=updated&per_page=10")
        packet["recent_merges"] = [{"title": p["title"], "url": p["html_url"]}
                                   for p in history if p.get("merged_at")]
    except PublicationError:
        gaps.append("history unavailable")
    try:
        head = packet["pr"]["head"]
        runs = github.read(f"repos/{repo}/actions/runs?head_sha={head}&per_page=100")
        packet["repository_checks"] = [
            {key: run[key] for key in ("name", "status", "conclusion", "html_url")}
            for run in runs["workflow_runs"]]
        if runs["total_count"] > len(runs["workflow_runs"]):
            gaps.append("additional workflow runs omitted")
    except PublicationError:
        gaps.append("repository checks unavailable")
    # Allocate short guides first so longer ones can share the unused space. Keep prompt order.
    guides = packet["guidance"]
    remaining = 32_000 - len(json.dumps([dict(g, text="") for g in guides]))

    def text_size(text):
        # The empty strings above already account for the two JSON quotes per guide.
        return len(json.dumps(text)) - 2

    by_size = sorted(guides, key=lambda g: text_size(g["text"]))
    for index, guide in enumerate(by_size):
        allowance = max(0, remaining // (len(guides) - index))
        text = guide["text"]
        if text_size(text) > allowance:
            gaps.append(f"Shortened guidance: {guide['path']}")
            end = allowance
            while end and text_size(text[:end]) > allowance:
                end = end * 9 // 10
            guide["text"] = text[:end]
        remaining -= text_size(guide["text"])

    for name, limit in (("recent_merges", 22_000), ("repository_checks", 10_000)):
        items = packet.get(name, [])
        while len(json.dumps(items).encode()) > limit:
            items.pop()
            if f"{name} shortened" not in gaps:
                gaps.append(f"{name} shortened")
