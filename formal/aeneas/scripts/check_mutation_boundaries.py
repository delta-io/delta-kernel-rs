#!/usr/bin/env python3
"""Measure proof maintenance, detected faults, unsupported refactors, and uncovered callers."""

import argparse
import difflib
import importlib.util
import json
from pathlib import Path
import shutil
import subprocess
import time

from check_maintenance import proof_parts
from extract import HERE, ROOT, component_path, link_dependency_cache, pinned_configuration
from sandbox import experiment_checkout
from verify import check_tools, digest, prepare_protocol, proof_inputs


LOOP = "kernel/src/log_segment/commit_versions.rs"
CALLER = "kernel/src/log_segment/mod.rs"
CONTRACT = "LogSegmentContracts.lean"
CASES = {
    "baseline": ("pass", LOOP, None, None),
    "swap-comparison-operands": (
        "pass", LOOP,
        "if expected != version(&commits[index])",
        "if version(&commits[index]) != expected",
    ),
    "skip-first-adjacency": (
        "reject", LOOP, "let mut index = 1;", "let mut index = 2;",
    ),
    "skip-every-other-adjacency": (
        "reject", LOOP, "index += 1;", "index += 2;",
    ),
    "wrong-gap-index": (
        "reject", LOOP,
        "return Some((previous_index, Some(expected)));",
        "return Some((index, Some(expected)));",
    ),
    "accept-overflow": (
        "reject", LOOP, "return Some((previous_index, None));", "return None;",
    ),
    "remaining-counter": ("repair", LOOP, None, "countdown.rs"),
    "array-windows": ("unsupported", LOOP, None, "array_windows.rs"),
    "bypass-caller-validation": (
        "uncovered", CALLER,
        "        validate_commit_files_contiguous(&listed_files.ascending_commit_files)?;\n",
        "",
    ),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--translator", type=Path,
                        help="Use an experimental translator without changing the normal proof gate")
    parser.add_argument("--case", choices=CASES, action="append")
    parser.add_argument("--keep-worktree", action="store_true")
    args = parser.parse_args()
    configuration = pinned_configuration()
    lake = check_tools()
    translator = args.translator.resolve(strict=True) if args.translator else configuration[1]
    fixed = proof_inputs()
    output = HERE / "build/mutation-boundaries"
    output.mkdir(parents=True, exist_ok=True)
    (output / "report.json").unlink(missing_ok=True)
    report = dict(
        source_revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT,
                                                text=True).strip(),
        translator=dict(path=str(translator), sha256=digest(translator),
                        version=subprocess.check_output([str(translator), "-version"],
                                                        text=True).strip()),
        fixed_inputs=fixed, complete_log_segment_proof=False, cases=[],
    )
    selected = list(dict.fromkeys(["baseline", *(args.case or CASES)]))
    baselines = {path: (ROOT / path).read_text() for path in (LOOP, CALLER)}
    baseline_generated = None
    with experiment_checkout(configuration, "aeneas-boundary-mutations-",
                             args.keep_worktree) as (checkout, local):
        prepare_protocol(local)
        package = component_path("log_segment", local)
        link_dependency_cache(package, local)
        proof = package / CONTRACT
        baseline_proof = proof.read_text()
        spec = importlib.util.spec_from_file_location("local_extract", local / "scripts/extract.py")
        extractor = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(extractor)
        environment = dict(configuration[3], CARGO_TARGET_DIR=str(HERE / "build/mutation-rust-target"))
        for label in selected:
            expected, relative, needle, replacement = CASES[label]
            print(label + ": extracting actual Rust ...", flush=True)
            started = time.monotonic()
            case = output / label
            case.mkdir(exist_ok=True)
            shutil.rmtree(case / "Generated", ignore_errors=True)
            (case / "net.llbc").unlink(missing_ok=True)
            proof.write_text(baseline_proof)
            for path, text in baselines.items():
                (checkout / path).write_text(text)
            lock = json.loads((HERE / "toolchain.lock.json").read_text())
            (local / "toolchain.lock.json").write_text(json.dumps(lock, indent=2) + "\n")
            source = checkout / relative
            if needle is not None:
                if source.read_text().count(needle) != 1:
                    raise SystemExit("Expected one mutation site: " + label)
                source.write_text(source.read_text().replace(needle, replacement))
            elif replacement:
                source.write_text((HERE / "fixtures/log_segment" / replacement).read_text())
            if label != "baseline":
                try:
                    extractor.pinned_configuration()
                except SystemExit as error:
                    if "Source differs" not in str(error):
                        raise
                else:
                    raise SystemExit("The source pin did not reject " + label)
            (case / "rust.patch").write_text("".join(difflib.unified_diff(
                baselines[relative].splitlines(True), source.read_text().splitlines(True),
                fromfile=relative, tofile=relative)))
            lock["source_sha256"][relative] = digest(source)
            (local / "toolchain.lock.json").write_text(json.dumps(lock, indent=2) + "\n")
            chosen = (lock, translator, configuration[2], environment)
            result = dict(case=label, expected=expected, rust_source_sha256=digest(source))
            try:
                generated, _ = extractor.translate(chosen, "log_segment", case, case)
            except SystemExit as error:
                if expected != "unsupported":
                    raise
                if "Unexpected generated files" not in str(error):
                    raise SystemExit("Unexpected extraction failure: " + str(case)) from error
                result.update(classification="new-library-interface", translation_compiled=False,
                              diagnostic=str(error), generated_files=sorted(
                                  p.name for p in (case / "Generated").iterdir()))
            else:
                hashes = {p.name: digest(p) for p in generated.iterdir()}
                if label == "baseline":
                    baseline_generated = hashes
                for path in generated.iterdir():
                    shutil.copyfile(path, package / "Generated" / path.name)

                def build(target, log_name):
                    with (case / log_name).open("w") as stream:
                        return subprocess.run([lake, "build", *target], cwd=package,
                                              env=environment, stdout=stream,
                                              stderr=subprocess.STDOUT).returncode

                if build(["Generated"], "translation.log"):
                    raise SystemExit("Generated Lean did not compile: " + str(case))
                result["translation_compiled"] = True
                status = build([], "proof.log")
                errors = [line for line in (case / "proof.log").read_text().splitlines()
                          if line.startswith("error:")]
                if expected in ("reject", "repair"):
                    if status == 0 or not any(CONTRACT + ":" in line for line in errors):
                        raise SystemExit("Expected a contract proof failure: " + str(case))
                    result.update(classification="proof-rejection", errors=errors)
                elif expected in ("pass", "uncovered"):
                    if status:
                        raise SystemExit("Expected unchanged proofs to pass: " + str(case))
                    result["classification"] = ("outside-proven-caller-boundary" if
                                                expected == "uncovered" else "unchanged-proof-pass")
                    if expected == "uncovered" and hashes != baseline_generated:
                        raise SystemExit("Uncovered caller edit unexpectedly changed extraction")
                else:
                    raise SystemExit("The iterator refactor became extractable; review its proof")
                if expected == "repair":
                    before, _, after = proof_parts(baseline_proof)
                    repair = (HERE / "fixtures/log_segment/countdown.proof").read_text()
                    proof.write_text(before + repair + "\n" + after)
                    if build([], "repaired-proof.log"):
                        raise SystemExit("Local implementation proof repair failed: " + str(case))
                    changed = {p for p, sha in proof_inputs(local).items() if fixed.get(p) != sha}
                    if changed != {str(proof.relative_to(local.parent))} or (
                            proof_parts(proof.read_text())[::2] != (before, after)):
                        raise SystemExit("The repair changed the contract or another proof input")
                    result["classification"] = "local-proof-repair"
                    result["theorem_statement_and_downstream_proofs_unchanged"] = True
                result["generated_sha256"] = hashes
            proof.write_text(baseline_proof)
            if proof_inputs(local) != fixed or proof_inputs() != fixed:
                raise SystemExit("A fixed protocol, model, or proof input changed")
            result["seconds"] = round(time.monotonic() - started, 2)
            report["cases"].append(result)
            (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
            print(label + ": " + result["classification"], flush=True)
    print("Report: " + str(output / "report.json"), flush=True)


if __name__ == "__main__":
    main()
