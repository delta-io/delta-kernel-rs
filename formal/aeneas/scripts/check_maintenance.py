#!/usr/bin/env python3
"""Measure a cursor-representation refactor with fixed protocol contracts and a local proof repair."""

import argparse
import json
import subprocess
import sys
import time

from extract import HERE, component_path, link_dependency_cache, pinned_configuration, run_logged
from sandbox import experiment_checkout
from verify import check_tools, digest, prepare_protocol, proof_inputs


RUST_SOURCE = "kernel/src/log_segment/commit_versions.rs"


def proof_parts(source):
    """Select only the implementation proof body, preserving its statement and all other text."""
    theorem = source.index("theorem first_gap_spec ")
    start = source.index(":= by\n", theorem) + len(":= by\n")
    end = source.index("/-- The extracted check terminates", start)
    return source[:start], source[start:end], source[end:]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--keep-worktree", action="store_true", help="Retain checkout for debugging")
    args = parser.parse_args()
    configuration = pinned_configuration()
    lake = check_tools()
    fixed = proof_inputs()
    output = HERE / "build/maintenance"
    output.mkdir(parents=True, exist_ok=True)
    report = {}
    with experiment_checkout(configuration, "aeneas-maintenance-", args.keep_worktree) as (checkout, local):
        prepare_protocol(local)
        package = component_path("log_segment", local)
        link_dependency_cache(package, local)
        environment = dict(configuration[3], CARGO_TARGET_DIR=str(HERE / "build/mutation-rust-target"))
        source = checkout / RUST_SOURCE
        replacement = (HERE / "fixtures/log_segment/countdown.rs").read_text()
        source.write_text(replacement)
        extractor = str(local / "scripts/extract.py")
        stale = subprocess.run([sys.executable, extractor, "--component", "log_segment", "--check"],
                               cwd=checkout, env=environment, capture_output=True, text=True)
        if stale.returncode == 0 or "Source differs" not in stale.stderr:
            raise SystemExit("Refactor was not detected by source pins")
        report["source_drift_rejected"] = True

        def extract(label):
            lock = json.loads((local / "toolchain.lock.json").read_text())
            lock["source_sha256"][RUST_SOURCE] = digest(source)
            (local / "toolchain.lock.json").write_text(json.dumps(lock, indent=2) + "\n")
            run_logged([sys.executable, extractor, "--component", "log_segment"],
                       output / (label + "-extract.log"), environment)

        def check(label, should_pass):
            log = output / (label + "-proof.log")
            started = time.monotonic()
            with log.open("w") as stream:
                result = subprocess.run([lake, "build"], cwd=package, env=environment,
                                        stdout=stream, stderr=subprocess.STDOUT)
            errors = [line for line in log.read_text().splitlines() if line.startswith("error:")]
            if (result.returncode == 0) != should_pass:
                raise SystemExit("Unexpected maintenance result: " + str(log))
            if not should_pass and not any("LogSegmentContracts.lean:" in line for line in errors):
                raise SystemExit("Expected a failure in the implementation proof: " + str(log))
            if label == "skip-final-adjacency" and not any(
                    "LogSegmentContracts.lean:" in line and "scalar_tac failed to prove" in line
                    for line in errors):
                raise SystemExit("Mutation failed before the arithmetic proof obligation: " + str(log))
            report[label] = dict(proof_passed=result.returncode == 0, errors=errors,
                                 seconds=round(time.monotonic() - started, 2))
            print(label + ": " + ("passes" if should_pass else "requires proof repair/rejects mutation"), flush=True)

        extract("countdown")
        check("unchanged-proof", False)
        if proof_inputs(local) != fixed:
            raise SystemExit("A proof input changed before the maintenance check")
        theorem = package / "LogSegmentContracts.lean"
        before, old_body, after = proof_parts(theorem.read_text())
        repair = (HERE / "fixtures/log_segment/countdown.proof").read_text() + "\n"
        theorem.write_text(before + repair + after)
        check("local-repair", True)
        changed = {path for path, sha in proof_inputs(local).items() if fixed.get(path) != sha}
        expected = {str(theorem.relative_to(local.parent))}
        if changed != expected or proof_parts(theorem.read_text())[::2] != (before, after):
            raise SystemExit("The repair changed more than the designated implementation proof body")
        report["repair"] = dict(old_body_lines=len(old_body.splitlines()),
                                new_body_lines=len(repair.splitlines()),
                                protocol_contracts_unchanged=True, theorem_statements_unchanged=True,
                                downstream_proofs_unchanged=True)
        source.write_text(replacement.replace("while remaining > 1", "while remaining > 2"))
        extract("skip-final-adjacency")
        check("skip-final-adjacency", False)
        if proof_inputs() != fixed:
            raise SystemExit("The user's proof inputs changed during the experiment")
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Report: " + str(output / "report.json"))


if __name__ == "__main__":
    main()
