#!/usr/bin/env python3
"""Prove production domain reconciliation and exercise fixed proofs against Rust changes."""

import argparse
import difflib
import json
import re
import shutil
import subprocess
import time

from extract import HERE, ROOT, pinned_configuration, require_complete_llbc
from sandbox import experiment_checkout
from verify import check_tools, digest, prepare_protocol

DEMO = HERE / "domain-demo"
SOURCE = "kernel/src/crc/delta.rs"
GENERATED = {"Types.lean", "Funs.lean"}
TEMPLATES = {"TypesExternal_Template.lean", "FunsExternal_Template.lean"}
BASELINE = """        if dm.is_removed() {
            base.remove(&domain);
        } else {
            base.insert(domain, dm);
        }"""
REFACTOR = """        if !dm.is_removed() {
            base.insert(domain, dm);
        } else {
            base.remove(&domain);
        }"""
GUARDED = """        if dm.is_removed() {
            base.remove(&domain);
        }
        if !dm.is_removed() {
            base.insert(domain, dm);
        }"""
BUG = BASELINE.replace("if dm.is_removed()", "if !dm.is_removed()")


def run(command, cwd, log, environment):
    with log.open("w") as output:
        result = subprocess.run(command, cwd=cwd, env=environment,
                                stdout=output, stderr=subprocess.STDOUT)
    if result.returncode:
        raise SystemExit("Command failed; see " + str(log))


def fixed_inputs(local):
    demo = local / "domain-demo"
    paths = list((local.parent / "DeltaProtocol").glob("*.lean"))
    paths += [local.parent / "protocol/PROTOCOL.md"]
    paths += list(demo.glob("*.lean"))
    paths += list((local / "library").glob("*.lean"))
    external = ("TypesExternal.lean", "FunsExternal.lean")
    paths += [demo / "DomainGenerated" / name for name in external]
    settings = ("lakefile.toml", "lake-manifest.json", "lean-toolchain", "demo.lock.json")
    paths += [demo / name for name in settings]
    return {str(path.relative_to(local.parent)): digest(path) for path in paths}


def extract(checkout, local, output, configuration, lock):
    _, aeneas, charon, environment = configuration
    output.mkdir(parents=True, exist_ok=True)
    llbc = output / "domain.llbc"
    llbc.unlink(missing_ok=True)
    shutil.rmtree(output / "DomainGenerated", ignore_errors=True)
    command = [charon, "cargo", "--preset=aeneas", "--sysroot", "default"]
    for target in lock["targets"]:
        command += ["--start-from", target]
    command += ["--dest-file", str(llbc), "--", "--locked", "-p", "delta_kernel",
                "--lib", "--no-default-features"]
    run(command, checkout, output / "charon.log", environment)
    require_complete_llbc(llbc)
    run([str(aeneas), "-backend", "lean", "-namespace", "DomainKernel", "-dest", str(output),
         "-subdir", "DomainGenerated", "-split-files", "-abort-on-error",
         "-no-progress-bar", str(llbc)],
        checkout, output / "aeneas.log", environment)
    generated = output / "DomainGenerated"
    if {path.name for path in generated.iterdir()} != GENERATED | TEMPLATES:
        raise SystemExit("External dependency set changed; review library boundary: " + str(output))
    for name in TEMPLATES:
        if digest(generated / name) != lock["external_interfaces_sha256"][name]:
            raise SystemExit("External interface changed; review model: " + name)
    for name in GENERATED:
        shutil.copyfile(generated / name, local / "domain-demo/DomainGenerated" / name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-generated", action="store_true",
                        help="Refresh baseline translation; keeps proofs and library models fixed")
    parser.add_argument("--keep-worktree", action="store_true")
    args = parser.parse_args()
    configuration = pinned_configuration()
    lake = check_tools()
    lock = json.loads((DEMO / "demo.lock.json").read_text())
    for path, expected in lock["source_sha256"].items():
        if digest(ROOT / path) != expected:
            raise SystemExit("Source differs from domain demo pin: " + path)
    fixed = fixed_inputs(HERE)
    output = HERE / "build/domain-demo"
    output.mkdir(parents=True, exist_ok=True)
    (output / "report.json").unlink(missing_ok=True)
    baseline = (ROOT / SOURCE).read_text()
    if baseline.count(BASELINE) != 1:
        raise SystemExit("Expected exactly one production merge body")
    cases = [("baseline", BASELINE, True), ("equivalent-branch-refactor", REFACTOR, True),
             ("equivalent-guarded-updates", GUARDED, True),
             ("inverted-tombstone-test", BUG, False)]
    results = []
    baseline_program = None
    print("Contract: latest domain update wins; tombstones remove; incremental = full.", flush=True)
    sandbox = experiment_checkout(configuration, "aeneas-domain-demo-", args.keep_worktree)
    with sandbox as (checkout, local):
        prepare_protocol(local)
        demo = local / "domain-demo"
        (demo / ".lake").mkdir(exist_ok=True)
        (demo / ".lake/packages").symlink_to((HERE / ".lake/packages").resolve())
        environment = dict(
            configuration[3], CARGO_TARGET_DIR=str(HERE / "build/domain-demo-rust-target")
        )
        selected = (*configuration[:3], environment)
        for label, replacement, expected in cases:
            case = output / label
            print(label + ": extracting production Rust ...", flush=True)
            started = time.monotonic()
            (checkout / SOURCE).write_text(baseline.replace(BASELINE, replacement))
            case.mkdir(parents=True, exist_ok=True)
            (case / "rust.patch").write_text("".join(difflib.unified_diff(
                baseline.splitlines(keepends=True),
                (checkout / SOURCE).read_text().splitlines(keepends=True),
                fromfile=SOURCE, tofile=SOURCE)))
            extract(checkout, local, case, selected, lock)
            if label == "baseline":
                for name in GENERATED:
                    fresh, saved = demo / "DomainGenerated" / name, DEMO / "DomainGenerated" / name
                    if args.refresh_generated:
                        shutil.copyfile(fresh, saved)
                    elif fresh.read_bytes() != saved.read_bytes():
                        raise SystemExit(
                            "Stale translation: " + name + "; use --refresh-generated and review"
                        )
            generated_text = (demo / "DomainGenerated/Funs.lean").read_text()
            program = re.sub(r"/-.*?-/|--[^\n]*", "", generated_text, flags=re.DOTALL)
            if label == "baseline":
                baseline_program = program
            if label == "equivalent-guarded-updates" and program == baseline_program:
                raise SystemExit("Guarded refactor did not change the extracted program")
            # Compile the translation separately: rejection must occur in the semantic proof.
            run([lake, "build", "DomainGenerated"], demo,
                case / "translation-build.log", environment)
            with (case / "proof.log").open("w") as stream:
                result = subprocess.run([lake, "build"], cwd=demo, env=environment,
                                        stdout=stream, stderr=subprocess.STDOUT)
            errors = [line for line in (case / "proof.log").read_text().splitlines()
                      if line.startswith("error:")]
            if (result.returncode == 0) != expected:
                raise SystemExit("Unexpected proof outcome: " + str(case / "proof.log"))
            semantic_failure = any("DomainProof.lean:" in line and "unsolved goals" in line
                                   for line in errors)
            if not expected and not semantic_failure:
                raise SystemExit(
                    "Bug failed before semantic obligation: " + str(case / "proof.log")
                )
            if fixed_inputs(local) != fixed or fixed_inputs(HERE) != fixed:
                raise SystemExit("Protocol, model, contract, or proof changed during experiment")
            results.append(dict(case=label, extraction_succeeded=True, translation_compiled=True,
                                proof_passed=result.returncode == 0, fixed_inputs_unchanged=True,
                                extracted_program_changed=program != baseline_program,
                                generated_sha256={name: digest(demo / "DomainGenerated" / name)
                                                  for name in GENERATED},
                                rust_source_sha256=digest(checkout / SOURCE), errors=errors,
                                seconds=round(time.monotonic() - started, 2)))
            outcome = ("PASS (same proof + axiom audit)" if expected else
                       "REJECTED by the unchanged protocol refinement proof")
            print(label + ": " + outcome, flush=True)
    report = dict(source_revision=subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT,
                                                          text=True).strip(),
                  sources=lock["source_sha256"], fixed_inputs=fixed, results=results,
                  scope="Domain merge: Vec iteration and trusted logical String-key HashMap")
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Report: " + str(output / "report.json"), flush=True)


if __name__ == "__main__":
    main()
