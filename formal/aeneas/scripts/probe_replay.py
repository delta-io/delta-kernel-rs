#!/usr/bin/env python3
"""Probe production replay boundaries without editing Rust or hiding application functions."""

import argparse
import difflib
import json
import subprocess

from extract import HERE, ROOT, pinned_configuration, require_complete_llbc
from sandbox import experiment_checkout
from verify import digest

TARGETS = {
    "file-key-equality":
        "{impl core::cmp::PartialEq for delta_kernel::log_replay::FileActionKey}::eq",
    "file-deduplication": "{impl delta_kernel::log_replay::deduplicator::Deduplicator for "
        "delta_kernel::log_replay::FileActionDeduplicator}::check_and_record_seen",
    "checkpoint-deduplication":
        "{impl delta_kernel::log_replay::deduplicator::Deduplicator for "
        "delta_kernel::log_replay::deduplicator::CheckpointDeduplicator}::check_and_record_seen",
    "file-reconciliation":
        "delta_kernel::action_reconciliation::log_replay::"
        "ActionReconciliationVisitor::check_file_action",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    logging = parser.add_mutually_exclusive_group()
    logging.add_argument("--without-tracing", action="store_true",
                         help="Enable tracing/max_level_off; the log facade remains enabled")
    logging.add_argument("--without-logging", action="store_true",
                         help="In the disposable manifest, replace tracing/log with max_level_off")
    logging.add_argument("--verification-cfg", action="store_true",
                         help="Compile the deduplicator trace calls out before macro expansion")
    parser.add_argument("--optimized-mir", action="store_true",
                        help="Try compiler simplification passes on optimized MIR")
    parser.add_argument("--target", choices=TARGETS)
    args = parser.parse_args()
    configuration = pinned_configuration()
    _, aeneas, charon, environment = configuration
    flavor = "logging-off" if args.without_logging else (
        "tracing-off" if args.without_tracing else "default")
    if args.verification_cfg:
        flavor = "verification-cfg"
    if args.optimized_mir:
        flavor += "-optimized"
    output = HERE / "build/replay-boundary" / flavor
    output.mkdir(parents=True, exist_ok=True)
    results = []
    source_paths = ("kernel/src/log_replay/mod.rs", "kernel/src/log_replay/deduplicator.rs",
                    "kernel/Cargo.toml", "formal/protocol/PROTOCOL.md")
    source_hashes = {path: digest(ROOT / path) for path in source_paths}
    with experiment_checkout(configuration, "aeneas-replay-probe-") as (checkout, _):
        manifest = checkout / "kernel/Cargo.toml"
        original_manifest = manifest.read_text()
        if args.without_logging:
            dependency = 'tracing = { version = "0.1", features = ["log"] }'
            if original_manifest.count(dependency) != 1:
                raise SystemExit("Tracing dependency changed; review the extraction configuration")
            manifest.write_text(original_manifest.replace(
                dependency, 'tracing = { version = "0.1", features = ["max_level_off"] }'))
        (output / "configuration.patch").write_text("".join(difflib.unified_diff(
            original_manifest.splitlines(keepends=True),
            manifest.read_text().splitlines(keepends=True),
            fromfile="kernel/Cargo.toml", tofile="kernel/Cargo.toml")))
        configuration_hash = digest(manifest)
        environment = dict(environment, CARGO_TARGET_DIR=str(HERE / "build/replay-probe-target"))
        targets = {args.target: TARGETS[args.target]} if args.target else TARGETS
        for label, target in targets.items():
            directory = output / label
            directory.mkdir(exist_ok=True)
            llbc = directory / "kernel.llbc"
            llbc.unlink(missing_ok=True)
            command = [charon, "cargo", "--preset=aeneas", "--sysroot", "default",
                       "--consts", "values", "--start-from", target, "--dest-file", str(llbc)]
            if args.verification_cfg:
                command += ["--rustc-arg=--cfg=delta_kernel_aeneas"]
            if args.optimized_mir:
                command += ["--mir", "optimized",
                            "--rustc-arg=-Zmir-enable-passes=+Inline,+DataflowConstProp,"
                            "+SimplifyConstCondition-after-const-prop,+SimplifyLocals-final"]
            command += ["--", "--locked", "-p", "delta_kernel", "--lib", "--no-default-features"]
            if args.without_tracing:
                command += ["--features", "tracing/max_level_off"]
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
            result["charon_command"] = command
            if complete:
                command = [str(aeneas), "-backend", "lean", "-namespace", "ReplayKernel",
                           "-dest", str(directory), "-subdir", "ReplayGenerated", "-split-files",
                           "-no-progress-bar", "-abort-on-error", str(llbc)]
                with (directory / "aeneas.log").open("w") as log:
                    extracted = subprocess.run(command, cwd=checkout, env=environment,
                                               stdout=log, stderr=subprocess.STDOUT)
                result["aeneas_exit"] = extracted.returncode
                result["diagnostic"] = next((line for line in
                    (directory / "aeneas.log").read_text().splitlines() if "Error" in line), "")
            results.append(dict(case=label, **result))
            print(json.dumps(results[-1]), flush=True)
        for path in source_paths:
            if path != "kernel/Cargo.toml" and digest(checkout / path) != source_hashes[path]:
                raise SystemExit("Probe changed a source input: " + path)
    if any(digest(ROOT / path) != expected for path, expected in source_hashes.items()):
        raise SystemExit("Source inputs changed during the probe")
    (output / (args.target or "all")).with_suffix(".json").write_text(json.dumps(dict(
        source="Unedited production Rust; no opaque application methods",
        source_sha256=source_hashes, extraction_manifest_sha256=configuration_hash,
        tracing=flavor, cases=results), indent=2) + "\n")


if __name__ == "__main__":
    main()
