#!/usr/bin/env python3
"""Run the repository's structural Rust checks without baselines or source edits."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


VERSION = "0.37.0"
ROOT = Path(__file__).resolve().parents[2]


class LintError(Exception):
    pass


def invoke(command, root):
    result = subprocess.run(command, cwd=root, capture_output=True, text=True)
    if result.returncode not in (0, 1):
        raise LintError(result.stderr.strip() or "ast-grep failed")
    try:
        matches = json.loads(result.stdout)
    except ValueError as error:
        raise LintError("Invalid ast-grep JSON output") from error
    if not isinstance(matches, list):
        raise LintError("Expected an ast-grep JSON array")
    return matches


def source_files(root, paths):
    if paths:
        selected = []
        for name in paths:
            path = (root / name).resolve()
            try:
                path.relative_to(root)
            except ValueError as error:
                raise LintError("Source path is outside the repository: " + str(path)) from error
            if not path.exists():
                raise LintError("Source path does not exist: " + name)
            selected.extend(path.rglob("*.rs") if path.is_dir() else [path])
    else:
        result = subprocess.run(
            ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.rs"],
            cwd=root, capture_output=True, text=True,
        )
        if result.returncode:
            raise LintError("Pass source paths outside a Git checkout")
        selected = [root / name for name in result.stdout.split("\0") if name]
    files = set()
    for path in selected:
        path = path.resolve()
        try:
            path.relative_to(root)
        except ValueError as error:
            raise LintError("Source path is outside the repository: " + str(path)) from error
        if path.suffix == ".rs" and path.is_file():
            files.add(path.relative_to(root).as_posix())
    if not files:
        raise LintError("No Rust source files selected")
    return sorted(files)


def scan(root, binary, paths):
    files = source_files(root, paths)
    return invoke(
        [binary, "scan", "--config", str(root / "sgconfig.yml"), "--json=compact", "--", *files], root,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("test")
    for name in ["scan", "check"]:
        command = commands.add_parser(name)
        command.add_argument("paths", nargs="*")
        command.add_argument("--format", choices=["text", "json"], default="text")
    args = parser.parse_args(argv)
    root = args.root.resolve()
    try:
        binary = shutil.which(os.environ.get("AST_GREP", "ast-grep"))
        if not binary:
            raise LintError("Install @ast-grep/cli@" + VERSION + " or set AST_GREP")
        version = subprocess.run([binary, "--version"], capture_output=True, text=True)
        if version.returncode or version.stdout.strip() != "ast-grep " + VERSION:
            raise LintError("Expected ast-grep " + VERSION)
        if args.command == "test":
            return subprocess.run(
                [binary, "test", "--config", str(root / "sgconfig.yml")], cwd=root,
            ).returncode
        findings = scan(root, binary, args.paths)
        if args.format == "json":
            print(json.dumps({"astGrepVersion": VERSION, "findings": findings,
                              "summary": {"total": len(findings)}}))
        else:
            for finding in findings:
                print("{}:{}: {}: {}".format(
                    finding["file"], finding["range"]["start"]["line"] + 1,
                    finding["ruleId"], finding["message"],
                ))
            print("{} finding(s)".format(len(findings)))
        return int(args.command == "check" and bool(findings))
    except (LintError, OSError, KeyError, TypeError, ValueError) as error:
        print("kernel-lint: " + str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
