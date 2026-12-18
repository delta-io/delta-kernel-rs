#!/usr/bin/env python3
"""Probe unchanged LogSegment entry points in an isolated checkout; failures are not proofs."""

import argparse
import json
from pathlib import Path
import subprocess
import tempfile

from extract import HERE, ROOT, pinned_configuration, require_complete_llbc


TARGETS = {
    "original-continuity": "delta_kernel::log_segment::validate_commit_files_contiguous",
    "constructor": "delta_kernel::log_segment::LogSegment::try_new_impl",
    "compaction-selector": "delta_kernel::log_segment::LogSegment::find_commit_cover_paths_in_range",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--constants", choices=("initializers", "values"), default="initializers")
    args = parser.parse_args()
    lock, aeneas, charon, environment = pinned_configuration()
    revision = lock["kernel_commit"]
    output = HERE / "build" / ("log-segment-boundary-" + args.constants)
    output.mkdir(parents=True, exist_ok=True)
    parent = Path.home() / ".worktrees/delta-kernel-rs"
    parent.mkdir(parents=True, exist_ok=True)
    results = []
    with tempfile.TemporaryDirectory(prefix="aeneas-boundary-", dir=parent) as temporary:
        checkout = Path(temporary) / "checkout"
        subprocess.run(["git", "worktree", "add", "--detach", str(checkout), revision],
                       cwd=ROOT, check=True, capture_output=True)
        try:
            environment = dict(environment, CARGO_TARGET_DIR=str(HERE / "build/boundary-target"))
            for label, target in TARGETS.items():
                directory = output / label
                directory.mkdir(exist_ok=True)
                llbc = directory / "kernel.llbc"
                command = [charon, "cargo", "--preset=aeneas", "--sysroot", "default",
                           "--consts", args.constants, "--start-from", target, "--dest-file", str(llbc), "--", "--locked",
                           "-p", "delta_kernel", "--lib", "--no-default-features"]
                with (directory / "charon.log").open("w") as log:
                    translated = subprocess.run(command, cwd=checkout, env=environment,
                                                stdout=log, stderr=subprocess.STDOUT)
                complete = False
                if translated.returncode == 0 and llbc.exists():
                    try:
                        require_complete_llbc(llbc)
                        complete = True
                    except SystemExit:
                        pass
                result = dict(target=target, charon_exit=translated.returncode, complete_llbc=complete)
                if complete:
                    command = [str(aeneas), "-backend", "lean", "-namespace", "BoundaryProbe",
                               "-dest", str(directory), "-subdir", "Generated", "-split-files",
                               "-no-progress-bar", "-abort-on-error", str(llbc)]
                    with (directory / "aeneas.log").open("w") as log:
                        extracted = subprocess.run(command, cwd=checkout, env=environment,
                                                   stdout=log, stderr=subprocess.STDOUT)
                    result["aeneas_exit"] = extracted.returncode
                    result["diagnostic"] = next((line for line in
                        (directory / "aeneas.log").read_text().splitlines() if "Error" in line), "")
                results.append(dict(case=label, **result))
                print(json.dumps(results[-1]), flush=True)
        finally:
            subprocess.run(["git", "worktree", "remove", "--force", str(checkout)],
                           cwd=ROOT, check=True, capture_output=True)
    (output / "report.json").write_text(json.dumps(dict(
        revision=revision, constants=args.constants, source="Unmodified production revision; no opaque application bodies",
        cases=results), indent=2) + "\n")


if __name__ == "__main__":
    main()
