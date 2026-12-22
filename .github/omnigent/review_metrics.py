"""Record sizes at review preparation and dispatch without capturing message content.

Only real review steps opt in. A failed observation must never reject an assignment or make
a review publishable. The final Actions step renders only known labels, revisions and counts.
"""

from __future__ import annotations

import json
import os
import re
from collections import Counter, defaultdict
from pathlib import Path

import yaml

from review_events import CHECKER_ROLE, REVIEWER, guide_key, record, roles
from review_history import MAX_HISTORY_CHARS
from review_incremental import DECLARATIONS, FULL_REASONS
from source_context import REPOSITORIES, SOURCE_TOOLS

PATCH_KIND = {"full": "full", "incremental": "update", "metadata_only": "none"}
TRIGGERS = {"pull_request_target", "issue_comment", "workflow_dispatch"}
REASONS = {*FULL_REASONS, "eligible_update", "unchanged_revision"}
UNKNOWN = "unknown"


def size(text: str) -> list[int]:
    return [len(text), len(text.encode("utf-8"))]


def record_preparation(selection, *, base, head, github_base, full, description, history, root):
    if not os.getenv("REVIEW_METRICS"):
        return
    record(
        "scope", trigger=os.getenv("GITHUB_EVENT_NAME"),
        forced=os.getenv("FORCE_FULL_REVIEW") == "true",
        mode=selection.mode, reason=selection.reason, base=base, head=head,
        files=selection.file_count, changed=selection.line_count, declaration=selection.declaration,
        previous=selection.previous_head, stacked=base != github_base, full=size(full),
        code=size(selection.diff), description=size(description), history=size(history),
        root=size(root),
    )
    try:
        for role in ["orchestrator", *roles()]:
            folder = REVIEWER if role == "orchestrator" else REVIEWER / "agents" / role
            record("instructions", role=role, length=size((folder / "REVIEW.md").read_text()))
    except (OSError, ValueError, KeyError, TypeError, yaml.YAMLError):
        record("warning")


def record_guidance(revision, root, guides):
    """Only the resolver can supply file names for the summary."""
    if guides is None:
        return
    record("guidance", revision=revision, root=size(root.rstrip()), listing=size(guides.text),
           selected=len(guides.guides), gaps=len(guides.gaps))
    for name, scopes in list(guides.guides.items())[:20]:
        # Bound the event before appending. An oversized line would hide subsequent sends.
        visible = [scope for scope in scopes[:5] if len(scope) <= 160]
        if len(name) <= 240:
            record("guide", name=name, scopes=visible, omitted=len(scopes) - len(visible))


def record_task(role=None, *, task, assignment, guidance="", extra=None, continuation=False):
    """Measure the final join, including its separators, separately from role instructions."""
    if not os.getenv("REVIEW_METRICS"):
        return
    try:
        if role is None:
            role = "orchestrator"
        elif role not in roles():
            role = UNKNOWN
        record("task", role=role, total=size(task), assignment=size(assignment),
               guidance=size(guidance), extra=size(extra or ""), supplement=extra is not None,
               continuation=continuation)
    except (OSError, ValueError, KeyError, TypeError, yaml.YAMLError):
        record("warning")


def count(event, field, unit=0):
    pair = event.get(field)
    if isinstance(pair, list) and len(pair) == 2:
        value = pair[unit]
        if type(value) is int and 0 <= value <= 10**12:
            return value
    return UNKNOWN


def label(value, allowed):
    return value if isinstance(value, str) and value in allowed else UNKNOWN


def revision(value):
    return value if isinstance(value, str) and re.fullmatch("[0-9a-f]{40}", value) else UNKNOWN


def number(event, field):
    value = event.get(field)
    return value if type(value) is int and 0 <= value <= 10**12 else UNKNOWN


def history_summary(history, copies):
    fetch = label(history.get("fetch"), {"ok", "failed"})
    pages = label(history.get("upstream_more"), {"yes", "no", "possible"})
    lines = [
        "", "### Previous findings", "",
        f"Fetch {fetch} | More pages {pages} | Copies observed {copies}",
    ]
    if fetch != "ok":
        return lines + ["", "Previous findings unknown."]
    lines += [
        "",
        f"Runs {number(history, 'prior_runs')} | Raw characters {number(history, 'raw')} | "
        f"After cleanup {number(history, 'cleaned_needed')} | "
        f"Sent per task {number(history, 'sent')} of {MAX_HISTORY_CHARS}",
        "",
        f"Over total budget {flag(history, 'total_exceeded')} | "
        f"Item limit reached {number(history, 'item_clips')} | "
        f"Shortened {number(history, 'shortened')} | Omitted {number(history, 'omitted')}",
        "",
        "Fetched history | Available | Selected | Omitted",
        "---|---:|---:|---:",
    ]
    for group in ("blocker", "should_fix", "nit", "unclassified"):
        counts = [number(history, f"{key}_{group}") for key in ("available", "selected", "omitted")]
        lines.append(" | ".join([group.replace("_", " ").title(), *map(str, counts)]))
    return lines


def _guide_name(value):
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_./+ -]{1,240}", value):
        return f"`{value}`"
    return "(name omitted)"


def guidance_summary(events, mode):
    lines = ["", "### Trusted guidance", ""]
    if mode == "metadata_only":
        return lines + ["No code assignment. Directory guidance does not apply."]
    info = next((e for e in events if e.get("event") == "guidance"), {})
    selected = number(info, "selected")
    lines += [
        f"Revision `{revision(info.get('revision'))}` | Selected guides {selected} | "
        f"Discovery gaps {number(info, 'gaps')}",
        "",
        "Maintainer | Attempt | Root chars | Guide list chars | Guides sent | Full reads",
        "---|---:|---:|---:|---:|---",
    ]
    attempts = Counter()
    for event in events:
        role = event.get("role")
        if event.get("event") != "task" or role not in (
            "maintainer-claude-reviewer", "maintainer-codex-reviewer"
        ):
            continue
        if count(event, "guidance") in (0, UNKNOWN):
            continue
        attempts[role] += 1
        lines.append(f"{role} | {attempts[role]} | {count(info, 'root')} | "
                     f"{count(info, 'listing')} | {selected} | unknown")

    # The tool subprocess receives no session identifier. Joining pages across independent
    # reviewers could create apparent coverage that neither reviewer actually received.
    reads = [e for e in events if e.get("event") == "source"
             and e.get("repository") == "guidance" and e.get("tool") == "read_source_file"]
    lines += ["", "Reader observations span all sessions. Pages cannot establish who read a guide."]
    guides = [e for e in events if e.get("event") == "guide"]
    for guide in guides:
        name, scopes = guide.get("name"), guide.get("scopes")
        if not isinstance(name, str) or not isinstance(scopes, list):
            continue
        digest = guide_key(name)
        pages = [e for e in reads if e.get("guide") == digest]
        whole = sum(e.get("start") == 1 and e.get("status") == "eof" for e in pages)
        scope = ", ".join(_guide_name(d) for d in scopes[:5])
        if omitted := number(guide, "omitted"):
            scope += f" ({omitted} more)"
        lines.append(f"- {_guide_name(name)} in {scope}, pages {len(pages)}, "
                     f"single reads from start through EOF {whole}")
    if isinstance(selected, int) and selected > len(guides):
        lines.append(f"- {selected - len(guides)} more guides omitted from this list.")
    return lines


def source_summary(events):
    """Aggregate returned text by tool and repository across all reviewer sessions."""
    groups = defaultdict(list)
    observed = [event for event in events if event.get("event") == "source"]
    for event in observed:
        tool = label(event.get("tool"), SOURCE_TOOLS)
        repository = label(event.get("repository"), REPOSITORIES)
        groups[tool, repository].append(event)

    lines = ["", "### Source tool results", ""]
    if not groups:
        return lines + ["No calls observed. Source volume unknown."]
    lines += [
        "Run totals include retries. Session identity and repeated reads are unknown.",
        "A cursor means more lines are available. A limit can also produce a cursor or error.", "",
        "Tool | Repository | Calls | Returned chars | Errors | Cursors | Limits reached",
        "---|---|---:|---:|---:|---:|---:",
    ]
    for (tool, repository), calls in [*sorted(groups.items()), (("All tools", "All"), observed)]:
        lengths = [number(call, "chars") for call in calls]
        chars = UNKNOWN if UNKNOWN in lengths else sum(lengths)
        errors = sum(call.get("status") == "error" for call in calls)
        cursors = sum(call.get("status") == "cursor" for call in calls)
        limits = sum(call.get("limited") is True for call in calls)
        lines.append(f"{tool} | {repository} | {len(calls)} | {chars} | "
                     f"{errors} | {cursors} | {limits}")
    return lines


def result_summary(events):
    """The delayed policy knows the child session, but sees neither send order nor task status."""
    lines = [
        "", "### Reviewer responses", "",
        "Rows follow first observed response per child session. "
        "Task status and quorum are unknown.",
        "Gap counts include all reported limitations, including missed guidance.", "",
        "Role | Response | JSON | Reported gaps | Full chars | Preview chars",
        "---|---:|---|---:|---:|---:",
    ]
    counts = Counter()
    seen = set()
    for event in events:
        if event.get("event") not in ("result", "checker"):
            continue
        checker = event["event"] == "checker"
        role = CHECKER_ROLE if checker else label(event.get("role"), roles())
        attempt = event.get("attempt")
        # A delivery without an ID could be a replay of any prior response.
        if not isinstance(attempt, str) or not attempt or attempt in seen:
            continue
        seen.add(attempt)
        counts[role] += 1
        state = "n/a" if checker else UNKNOWN
        if not checker and isinstance(event.get("valid"), bool):
            state = "valid" if event["valid"] else "invalid"
        lines.append(f"{role} | {counts[role]} | {state} | {number(event, 'gaps')} | "
                     f"{number(event, 'full')} | {number(event, 'preview')}")
    if not counts:
        return ["", "### Reviewer responses", "",
                "No identifiable responses observed. Status unknown."]
    return lines


def summary(events):
    roster = ["orchestrator", *roles()]
    scope = next((e for e in events if e.get("event") == "scope"), {})
    mode = label(scope.get("mode"), PATCH_KIND)
    kind = PATCH_KIND.get(mode, UNKNOWN)
    reason = label(scope.get("reason"), REASONS)
    category = label(scope.get("declaration"), DECLARATIONS) if reason == "rust_declaration" else "n/a"
    base, previous, head = (revision(scope.get(k)) for k in ("base", "previous", "head"))
    start = previous if mode == "incremental" else base
    code_range = "none" if mode == "metadata_only" else f"{start}...{head}"
    instructions = {
        label(e.get("role"), roster): count(e, "length")
        for e in events if e.get("event") == "instructions"
    }
    lines = [
        "## AI review inputs",
        f"Trigger `{label(scope.get('trigger'), TRIGGERS)}` | "
        f"Full override {flag(scope, 'forced')} | Mode `{mode}` | "
        f"Reason `{reason}`",
        "",
        f"Update files {number(scope, 'files')} | Added and removed lines {number(scope, 'changed')} | "
        f"Rust match `{category}`",
        "",
        f"Effective base `{base}` | GitHub base differs {flag(scope, 'stacked')} | "
        f"Previous head `{previous}` | Head `{head}`",
        "",
        f"Code range `{code_range}` | Selected patch `{kind}`",
        "",
        "Characters per input (task totals include labels and separators)",
        "",
        " | ".join(f"{key} {count(scope, key)}"
                   for key in ("full", "code", "description", "history", "root")),
        "",
        "Role | Attempt | Code kind | Code | Extra full | History | Guidance | Assignment | Task",
        "---|---|---|---:|---:|---:|---:|---:|---:",
    ]
    attempts = Counter()
    copies = extra = volume = history_copies = 0
    for event in events:
        if event.get("event") != "task" or count(event, "total") == UNKNOWN:
            continue
        role = label(event.get("role"), roster)
        attempts[role] += 1
        attempt = "prepared" if role == "orchestrator" else str(attempts[role])
        continued = event.get("continuation") is True
        history_copies += int(not continued)
        if continued:
            attempt += " (continuation)"
        elif kind == "full":
            copies += 1
        if event.get("supplement") is True:
            extra += 1
            length = count(event, "extra", 1)
            volume = volume + length if UNKNOWN not in (volume, length) else UNKNOWN
        lines.append(" | ".join(map(str, (
            role, attempt, "none" if continued else kind,
            0 if continued else count(scope, "code"), count(event, "extra"),
            0 if continued else count(scope, "history"), count(event, "guidance"),
            count(event, "assignment"), count(event, "total"),
        ))))
    if attempts:
        lines += ["", f"Observed full code copies {copies} | Extra full copies {extra} "
                  f"({volume} UTF-8 bytes) | Docs attempts {attempts['docs-reviewer']}"]
    else:
        lines += ["", "Task preparation and dispatch attempts unknown."]
    lines += ["", "Expanded instructions (characters) | Size", "---|---:"]
    lines.extend(f"{role} | {instructions.get(role, UNKNOWN)}" for role in roster)
    lines += ["", "Allowed sends may fail before startup. Completion and quorum are unknown."]
    for event in events:
        if event.get("event") == "incomplete":
            agents = event.get("agents")
            missing = [role for role in roster if isinstance(agents, list) and role in agents]
            lines.append("Orchestrator reported incomplete review. Failed roles " +
                         (", ".join(missing) or UNKNOWN))
    history = next((e for e in events if e.get("event") == "history"), {})
    report = next((e for e in events if e.get("event") == "report"), {})
    publication = next((e for e in events if e.get("event") == "publication"), {})
    check = next((e for e in events if e.get("event") == "check"), {})
    lines += [
        "", "### Review publication", "",
        f"Validated report chars {number(report, 'length')} | "
        f"Truncated stream copies {number(report, 'replays')} | "
        f"In scope {number(report, 'findings')} | Out of scope {number(report, 'notes')}",
        "",
        f"Check summary chars {number(check, 'length')} | "
        f"Comment publication complete {flag(publication, 'complete')}",
    ]
    lines.extend(source_summary(events))
    lines.extend(result_summary(events))
    lines.extend(history_summary(history, history_copies if attempts else UNKNOWN))
    lines.extend(guidance_summary(events, mode))
    return "\n".join(lines) + "\n"


def flag(event, key):
    value = event.get(key)
    return str(value).lower() if isinstance(value, bool) else UNKNOWN


def write_summary():
    path = Path(os.environ["REVIEW_METRICS"])
    events = []
    try:
        if path.exists():
            with path.open("rb") as stream:
                for _ in range(2048):
                    line = stream.readline(16385)
                    if not line:
                        break
                    if len(line) > 16384:
                        events.append({"event": "warning"})
                        break
                    try:
                        event = json.loads(line)
                    except (ValueError, RecursionError):
                        event = None
                    events.append(event if isinstance(event, dict) else {"event": "warning"})
                else:
                    events.append({"event": "warning"})
        observed = {e.get("event") for e in events if isinstance(e.get("event"), str)}
        if "warning" in observed or not {"scope", "task", "instructions"} <= observed:
            print("::warning::AI review measurements unavailable or incomplete.")
        with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as output:
            output.write(summary(events))
    finally:
        path.unlink(missing_ok=True)


if __name__ == "__main__":
    write_summary()
