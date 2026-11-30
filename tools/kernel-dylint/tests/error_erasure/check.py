#!/usr/bin/env python3
"""Check typed review diagnostics, portable reasons, and fulfilled native expectations."""

from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def main():
    fixture = Path(__file__).resolve().parent
    library = fixture.parent.parent
    source = fixture / "src/lib.rs"
    files = (source, fixture / "Cargo.lock", library / "Cargo.lock")
    before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in files}
    expected = Counter(
        number + 1 for number, line in enumerate(source.read_text().splitlines(), 1)
        if "// expect-next: kernel_filter_map_error_erasure" in line
    )
    if not expected:
        raise RuntimeError("the fixture needs positive diagnostics")
    env = dict(os.environ)
    env.setdefault("CARGO_BUILD_JOBS", "4")
    env["DYLINT_RUSTFLAGS"] = (
        "-Wkernel_filter_map_error_erasure -Dunknown_lints -Dunexpected_cfgs "
        "-Dunfulfilled_lint_expectations"
    )
    command = ["cargo", "dylint", "--path", str(library), "--manifest-path",
               str(fixture / "Cargo.toml"), "--fail-on-no-libraries", "--",
               "--locked", "--tests", "--message-format=json"]
    result = subprocess.run(command, cwd=fixture, env=env, text=True, capture_output=True)
    actual, rendered = Counter(), []
    for line in result.stdout.splitlines():
        try:
            record = json.loads(line)
        except ValueError:
            continue
        if record.get("reason") != "compiler-message":
            continue
        message = record["message"]
        code = (message.get("code") or {}).get("code", "")
        if message["level"] == "error" or code == "kernel_filter_map_error_erasure":
            rendered.append(message.get("rendered") or message["message"])
        if code != "kernel_filter_map_error_erasure":
            continue
        if Path(record["target"]["src_path"]).resolve() != source:
            raise RuntimeError("unexpected diagnostic outside the fixture")
        if any(child.get("spans") for child in message.get("children", [])):
            raise RuntimeError("review warnings must not contain edits or secondary replacements")
        actual.update(span["line_start"] for span in message["spans"] if span["is_primary"])
    changed = [str(path) for path, digest in before.items()
               if hashlib.sha256(path.read_bytes()).hexdigest() != digest]
    if result.returncode or actual != expected or changed:
        print(result.stderr, file=sys.stderr)
        print("\n".join(rendered), file=sys.stderr)
        print(f"Missing: {dict(expected - actual)}; unexpected: {dict(actual - expected)}; changed: {changed}", file=sys.stderr)
        return 1
    print(f"Error-erasure fixtures passed: {sum(actual.values())} exact review warnings; negatives and scoped allow/expect clean")
    return 0


if __name__ == "__main__":
    sys.exit(main())
