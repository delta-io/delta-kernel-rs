#!/usr/bin/env python3
"""Regenerate production translations, check proofs, and optionally exercise isolated mutations."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

from extract import (
    HERE, ROOT, component_path, link_dependency_cache, pinned_configuration, run_logged,
)
from sandbox import experiment_checkout


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def prepare_protocol(here=HERE):
    """Use exact protocol sources with a separate Lean-version build cache."""
    formal = here.parent
    destination = here / "build/protocol"
    destination.mkdir(parents=True, exist_ok=True)
    source = formal / "DeltaProtocol"
    copied = destination / "DeltaProtocol"
    if copied.exists():
        shutil.rmtree(copied)
    shutil.copytree(source, copied)
    for name in ("DeltaProtocol.lean", "lakefile.toml", "lean-toolchain"):
        shutil.copyfile(formal / name, destination / name)


def proof_inputs(here=HERE):
    paths = list((here / "models").glob("*.lean"))
    for component in (here / "components").iterdir():
        if not component.is_dir():
            continue
        paths += list(component.glob("*.lean"))
        for generated in ("Generated", "DomainGenerated", "ReplayGenerated"):
            paths += [path for name in ("FunsExternal.lean", "TypesExternal.lean")
                      if (path := component / generated / name).is_file()]
        paths += [path for name in ("lakefile.toml", "lake-manifest.json", "lean-toolchain",
                                    "demo.lock.json") if (path := component / name).is_file()]
    paths += list((here.parent / "DeltaProtocol").glob("*.lean"))
    paths += [here.parent / "protocol/PROTOCOL.md"]
    return {str(p.relative_to(here.parent)): digest(p) for p in sorted(paths)}


def check_tools():
    lake = os.environ.get("LAKE") or shutil.which("lake")
    if not lake:
        raise SystemExit("Set LAKE to the Lean 4.35.0 lake executable")
    lake = str(Path(lake).resolve())
    lean = Path(lake).with_name("lean")
    version = subprocess.check_output([str(lean), "--version"], text=True)
    if "version 4.35.0" not in version:
        raise SystemExit("Expected Lean 4.35.0, got " + version)
    return lake


def mutations(lake, configuration, components):
    """Never patch the user's worktrees: use a disposable detached worktree."""
    build = HERE / "build/mutations"
    build.mkdir(parents=True, exist_ok=True)
    fixed = proof_inputs()
    accounting = "kernel/src/crc/file_stats.rs"
    continuity = "kernel/src/log_segment/commit_versions.rs"
    cases = [
        ("equivalent-local-variable", "accounting", accounting, "self.gross_add_files += 1;",
         "let count = self.gross_add_files + 1;\n        self.gross_add_files = count;",
         True, "Accounting.lean:"),
        ("omit-add-count", "accounting", accounting, "self.gross_add_files += 1;",
         "self.gross_add_files += 0;", False, "Accounting.lean:"),
        ("skip-first-adjacency", "log_segment", continuity, "let mut index = 1;",
         "let mut index = 2;", False, "LogSegmentContracts.lean:"),
    ]
    cases = [case for case in cases if case[1] in components]
    baselines = {relative: (ROOT / relative).read_text() for _, _, relative, *_ in cases}
    results = []
    with experiment_checkout(configuration, "aeneas-mutations-") as (sandbox, local):
        prepare_protocol(local)
        environment = configuration[3].copy()
        environment["CARGO_TARGET_DIR"] = str(HERE / "build/mutation-rust-target")
        baseline_lock = json.loads((HERE / "toolchain.lock.json").read_text())
        for label, component, relative, needle, replacement, expected, contract in cases:
            package = component_path(component, local)
            link_dependency_cache(package, local)
            for baseline_path, baseline_text in baselines.items():
                (sandbox / baseline_path).write_text(baseline_text)
            baseline = baselines[relative]
            if baseline.count(needle) != 1:
                raise SystemExit("Expected exactly one mutation site: " + label)
            sandbox_source = sandbox / relative
            case = build / label
            case.mkdir(exist_ok=True)
            sandbox_source.write_text(baseline.replace(needle, replacement))
            (local / "toolchain.lock.json").write_text(json.dumps(baseline_lock, indent=2) + "\n")
            extractor = str(local / "scripts/extract.py")
            stale = subprocess.run([sys.executable, extractor, "--component", component, "--check"],
                                   cwd=sandbox, env=environment, capture_output=True, text=True)
            if stale.returncode == 0 or "Source differs" not in stale.stderr:
                raise SystemExit("Source drift was not rejected before extraction")
            lock = dict(baseline_lock, source_sha256=dict(baseline_lock["source_sha256"]))
            lock["source_sha256"][relative] = digest(sandbox_source)
            (local / "toolchain.lock.json").write_text(json.dumps(lock, indent=2) + "\n")
            run_logged([sys.executable, extractor, "--component", component],
                       case / "extract.log", environment)
            start = time.monotonic()
            with (case / "proof.log").open("w") as output:
                result = subprocess.run([lake, "build"], cwd=package, env=environment,
                                        stdout=output, stderr=subprocess.STDOUT)
            errors = [line for line in (case / "proof.log").read_text().splitlines()
                      if line.startswith("error:")]
            if not expected and not any(contract in line and "unsolved goals" in line
                                        for line in errors):
                raise SystemExit("Mutation did not fail the intended contract: " + str(case))
            if (result.returncode == 0) != expected:
                raise SystemExit("Unexpected mutation outcome: " + str(case))
            if proof_inputs(local) != fixed or proof_inputs() != fixed:
                raise SystemExit("A protocol, mapping, or proof changed during mutation checks")
            results.append(dict(case=label, component=component,
                                source_drift_rejected=True, extraction_succeeded=True,
                                proof_passed=result.returncode == 0,
                                seconds=round(time.monotonic() - start, 2), errors=errors))
            print(label + ": " + ("fixed proofs pass" if expected else "fixed contract rejects"), flush=True)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mutations", action="store_true")
    names = json.loads((HERE / "toolchain.lock.json").read_text())["components"]
    parser.add_argument("--component", choices=names,
                        help="Select accounting or log_segment; the default checks both")
    args = parser.parse_args()
    started = time.monotonic()
    lake = check_tools()
    configuration = pinned_configuration()
    components = [args.component] if args.component else list(names)
    build = HERE / "build"
    build.mkdir(exist_ok=True)
    prepare_protocol()
    for component in components:
        package = component_path(component)
        link_dependency_cache(package)
        output_dir = build / component
        output_dir.mkdir(exist_ok=True)
        run_logged([sys.executable, str(HERE / "scripts/extract.py"), "--component", component,
                    "--check"], output_dir / "verify-extraction.log", configuration[3])
        with (output_dir / "verify-proofs.log").open("w") as output:
            result = subprocess.run([lake, "build"], cwd=package, env=configuration[3],
                                    stdout=output, stderr=subprocess.STDOUT)
        if result.returncode:
            raise SystemExit("Proof build failed; see " + str(output_dir / "verify-proofs.log"))
    print("Fresh production extraction, proofs, and axiom audit pass.", flush=True)
    cases = mutations(lake, configuration, components) if args.mutations else []
    report = dict(source_revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT,
                                                         text=True).strip(),
                  source_sha256=configuration[0]["source_sha256"],
                  extraction_targets={name: configuration[0]["components"][name]["targets"]
                                      for name in components},
                  proof_inputs=proof_inputs(), mutations=cases,
                  seconds=round(time.monotonic() - started, 2),
                  scope="Gross accounting and commit-continuity loop; not whole LogSegment/CRC/snapshot refinement")
    (build / "verification.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Report: " + str(build / "verification.json"))


if __name__ == "__main__":
    main()
