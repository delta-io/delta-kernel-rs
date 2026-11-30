#!/usr/bin/env python3
"""Verify only this advisory's diagnostics; other Kernel advisories may also report."""

import collections
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def main() -> int:
    fixture = Path(__file__).resolve().parent
    lint_dir = fixture.parent.parent
    source = fixture / "src" / "lib.rs"
    paths = [lint_dir / "Cargo.lock", fixture / "Cargo.lock", source]
    before = {path: hashlib.sha256(path.read_bytes()).digest() for path in paths}
    expected = collections.Counter(
        line_number + 1
        for line_number, line in enumerate(source.read_text().splitlines(), 1)
        if "// expect-next: kernel_manual_by_ref_collect" in line
    )
    if not expected:
        raise RuntimeError("the fixture must contain expected diagnostics")
    command = [
        os.environ.get("CARGO", "cargo"),
        "dylint",
        "--path",
        str(lint_dir),
        "--manifest-path",
        str(fixture / "Cargo.toml"),
        "--fail-on-no-libraries",
        "--",
        "--locked",
        "--message-format=json",
    ]
    env = dict(os.environ)
    env.setdefault("CARGO_BUILD_JOBS", "4")
    result = subprocess.run(command, cwd=fixture, env=env, text=True, capture_output=True)
    actual = collections.Counter()
    rendered = []
    for line in result.stdout.splitlines():
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            continue
        if record.get("reason") != "compiler-message":
            continue
        message = record["message"]
        code = (message.get("code") or {}).get("code", "")
        if message["level"] == "error" or code == "kernel_manual_by_ref_collect":
            rendered.append(message.get("rendered") or message["message"])
        if code == "kernel_manual_by_ref_collect":
            if Path(record["target"]["src_path"]).resolve() != source:
                raise RuntimeError(f"unexpected source: {record['target']['src_path']}")
            for span in message["spans"]:
                if span["is_primary"]:
                    actual[span["line_start"]] += 1
            if any(child.get("spans") for child in message.get("children", [])):
                raise RuntimeError("the advisory must not emit edits or secondary replacements")
    changed = [str(path) for path, digest in before.items() if hashlib.sha256(path.read_bytes()).digest() != digest]
    if result.returncode or expected != actual or changed:
        print(result.stderr, file=sys.stderr)
        print("\n".join(rendered), file=sys.stderr)
        print(f"Missing diagnostics: {dict(expected - actual)}", file=sys.stderr)
        print(f"Unexpected diagnostics: {dict(actual - expected)}", file=sys.stderr)
        print(f"Changed source/lockfiles: {changed}", file=sys.stderr)
        return 1
    print(f"Manual by-ref collection fixtures passed: {sum(actual.values())} expected diagnostics; negatives clean")
    return 0


if __name__ == "__main__":
    sys.exit(main())
