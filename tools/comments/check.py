"""Inventory source comments and reject additions to the implementation-comment baseline."""

import argparse
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from functools import cache
import hashlib
import json
from pathlib import Path
import re
import subprocess

from tree_sitter_language_pack import get_parser


ROOT = Path(__file__).resolve().parents[2]
BASELINE = ROOT / "tools/comments/baseline.json"
LANGUAGES = {
    ".rs": "rust", ".c": "c", ".h": "c", ".cpp": "cpp", ".hpp": "cpp",
    ".py": "python", ".sh": "bash", ".toml": "toml", ".yml": "yaml",
    ".yaml": "yaml", ".proto": "proto", ".js": "javascript", ".css": "css",
    ".hbs": "html",
}
FILENAMES = {
    "CMakeLists.txt": "cmake", "Makefile": "make", "justfile": "bash",
    "run_integration_test.yml.disabled": "yaml",
}
EXCLUDED = {
    "docs/user-guide/mermaid.min.js": "third-party",
    "kernel/src/error/delta_error_condition/generated.rs": "generated",
    "xtask/tests/golden/delta_error_conditions.rs": "generated",
}
DIRECTIVE = re.compile(
    r"^(?:#!|#\s*(?:shellcheck|type:\s*ignore|noqa|fmt:|ruff:|pragma:|coding[:=])"
    r"|//\s*(?:cbindgen:|rustfmt:|noinspection|NOLINT|clang-format|@ts-))"
)


@dataclass
class Comment:
    path: str
    line: int
    end_line: int
    kind: str
    text: str
    start_byte: int
    end_byte: int
    standalone_lines: tuple[int, ...]

    @property
    def fingerprint(self):
        return hashlib.sha256(self.text.encode()).hexdigest()


def language(path):
    return FILENAMES.get(path.name, LANGUAGES.get(path.suffix))


def comment_kind(text, lang):
    if lang == "rust" and (
        text.startswith(("//!", "/*!"))
        or (text.startswith("///") and not text.startswith("////"))
        or (text.startswith("/**") and not text.startswith("/***") and text != "/**/")
    ):
        return "documentation"
    if re.match(r"(?://|/\*)\s*SAFETY\b", text):
        return "safety"
    if DIRECTIVE.match(text):
        return "directive"
    if re.search(
        r"Copyright\s+(?:\(c\)\s*)?\d{4}|SPDX-License-Identifier:|Licensed under"
        r"|This Source Code Form is subject to", text,
    ):
        return "license"
    return "implementation"


@cache
def parser_for(lang):
    return get_parser(lang)


def comments_in(path, source):
    lang = language(Path(path))
    if not lang:
        return []
    root = parser_for(lang).parse(source).root_node
    stack, spans = [root], []
    while stack:
        node = stack.pop()
        if node.type in {"comment", "line_comment", "block_comment", "bracket_comment"}:
            spans.append((node.start_byte, node.end_byte))
        else:
            stack.extend(reversed(node.children))
    groups = []
    for start, end in spans:
        kind = comment_kind(source[start:end].decode(), lang)
        if groups and (groups[-1][2] == kind or (
            groups[-1][2] in {"safety", "license"} and kind == "implementation"
        )) and source[groups[-1][1]:start].strip() == b"" and (
            source[groups[-1][1] - 1:start].count(b"\n") <= 1
        ):
            groups[-1] = (groups[-1][0], end, groups[-1][2])
        else:
            groups.append((start, end, kind))
    stripped = bytearray(source)
    for start, end in spans:
        stripped[start:end] = bytes(10 if ch == 10 else 32 for ch in source[start:end])
    lines = stripped.splitlines()
    result = []
    for start, end, kind in groups:
        text = source[start:end].decode().replace("\r\n", "\n").rstrip("\r\n")
        first_line = source.count(b"\n", 0, start) + 1
        last_line = source.count(b"\n", 0, end - 1) + 1
        standalone = tuple(n for n in range(first_line, last_line + 1) if not lines[n - 1].strip())
        result.append(Comment(
            path, first_line, last_line, EXCLUDED.get(path, kind),
            text, start, end, standalone,
        ))
    return result


def inventory(root=ROOT):
    names = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"], cwd=root,
    ).decode().split("\0")
    comments = []
    for name in sorted(set(names) - {""}):
        path = root / name
        if language(path) and path.is_file():
            comments.extend(comments_in(name, path.read_bytes()))
    return comments


def identities(comments):
    files = defaultdict(Counter)
    for comment in comments:
        if comment.kind == "implementation":
            files[comment.path][comment.fingerprint] += 1
    return dict(files)


def differences(current, baseline):
    added, removed = {}, {}
    for path in current.keys() | baseline.keys():
        new = Counter(current.get(path, {})) - Counter(baseline.get(path, {}))
        old = Counter(baseline.get(path, {})) - Counter(current.get(path, {}))
        if new:
            added[path] = new
        if old:
            removed[path] = old
    return added, removed


def check(comments, baseline_path, prune=False, prior_baseline=None):
    baseline = json.loads(baseline_path.read_text())
    if prior_baseline is not None and differences(baseline, prior_baseline)[0]:
        print("The comment baseline grew relative to the base revision; only deletions are allowed")
        return 1
    current = identities(comments)
    added, removed = differences(current, baseline)
    if added:
        for comment in comments:
            if comment.fingerprint in added.get(comment.path, {}):
                print(f"{comment.path}:{comment.line}: new implementation comment; use an ADR or issue")
        return 1
    if prune:
        baseline_path.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
    elif removed:
        print("Deleted comments remain in the baseline; run python3 tools/comments/check.py --prune")
        return 1
    print(f"Comment ratchet passed: {sum(sum(v.values()) for v in current.values())} legacy groups")
    return 0


def baseline_at(ref):
    path = BASELINE.relative_to(ROOT).as_posix()
    exists = subprocess.check_output(["git", "ls-tree", "--name-only", ref, "--", path], cwd=ROOT)
    if not exists.strip():
        return None
    return json.loads(subprocess.check_output(["git", "show", f"{ref}:{path}"], cwd=ROOT))


def statistics(comments):
    counts = Counter()
    lines = defaultdict(set)
    line_kinds = defaultdict(set)
    for comment in comments:
        counts[comment.kind] += 1
        for line in comment.standalone_lines:
            key = (comment.path, line)
            lines[comment.kind].add(key)
            line_kinds[key].add(comment.kind)
    result = {
        kind: {
            "groups": counts[kind],
            "standalone_lines": sum(line_kinds[line] == {kind} for line in lines[kind]),
        }
        for kind in sorted(counts)
    }
    result["total"] = {"groups": len(comments), "standalone_lines": len(line_kinds)}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--prune", action="store_true", help="shrink the baseline; refuse new comments")
    mode.add_argument("--inventory", action="store_true", help="emit every comment group as JSON")
    mode.add_argument("--stats", action="store_true", help="count groups and removable physical lines")
    parser.add_argument("--base-ref", help="also forbid baseline growth relative to this Git revision")
    args = parser.parse_args()
    comments = inventory()
    if args.inventory:
        print(json.dumps([asdict(c) for c in comments], indent=2))
        return 0
    if args.stats:
        print(json.dumps(statistics(comments), indent=2))
        return 0
    prior = baseline_at(args.base_ref) if args.base_ref else None
    return check(comments, BASELINE, args.prune, prior)


if __name__ == "__main__":
    raise SystemExit(main())
