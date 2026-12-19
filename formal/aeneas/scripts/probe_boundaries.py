#!/usr/bin/env python3
"""Probe real Kernel entry points in an isolated checkout; extraction outcomes are not proofs."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from extract import HERE, ROOT, pinned_configuration, require_complete_llbc


TARGETS = {
    "original-continuity": "delta_kernel::log_segment::validate_commit_files_contiguous",
    "constructor": "delta_kernel::log_segment::LogSegment::try_new_impl",
    "compaction-selector": "delta_kernel::log_segment::LogSegment::find_commit_cover_paths_in_range",
    "snapshot-build": "delta_kernel::snapshot::builder::SnapshotBuilder::build",
    "snapshot-constructor": "delta_kernel::snapshot::Snapshot::new_with_crc",
    "snapshot-post-commit": "delta_kernel::snapshot::Snapshot::new_post_commit",
    "snapshot-version": "delta_kernel::snapshot::Snapshot::version",
    "snapshot-file-stats": "delta_kernel::snapshot::Snapshot::get_file_stats_if_present",
    "snapshot-transactions": "delta_kernel::snapshot::reader::SnapshotReader::get_app_id_version",
    "snapshot-domains": "delta_kernel::snapshot::reader::SnapshotReader::get_domain_metadata",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--constants", choices=("initializers", "values"), default="initializers")
    parser.add_argument("--area", choices=("log_segment", "snapshot"), default="log_segment")
    parser.add_argument("--target", choices=TARGETS)
    parser.add_argument("--revision", choices=("pinned", "current"), default="pinned",
                        help="Probe the pinned baseline or the current committed HEAD")
    parser.add_argument("--no-normalize", action="store_true",
                        help="Keep associated types unnormalized; retain translation typechecks")
    parser.add_argument("--translator", type=Path,
                        help="Probe an experimental Aeneas binary; record its version and hash")
    args = parser.parse_args()
    lock, aeneas, charon, environment = pinned_configuration()
    if args.translator:
        aeneas = args.translator.resolve(strict=True)
    translator = dict(
        path=str(aeneas), sha256=hashlib.sha256(aeneas.read_bytes()).hexdigest(),
        version=subprocess.check_output([str(aeneas), "-version"], text=True).strip(),
        experimental=args.translator is not None,
    )
    revision = (subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
                if args.revision == "current" else lock["kernel_commit"])
    area = args.area
    if args.target:
        area = "snapshot" if args.target.startswith("snapshot-") else "log_segment"
    flavor = args.constants + ("-unnormalized" if args.no_normalize else "")
    output = HERE / "build/boundaries" / area / flavor
    if args.translator:
        output = output / ("translator-" + translator["sha256"][:12])
    if args.target:
        output = output / args.target
    output.mkdir(parents=True, exist_ok=True)
    (output / "report.json").unlink(missing_ok=True)
    parent = Path.home() / ".worktrees/delta-kernel-rs"
    parent.mkdir(parents=True, exist_ok=True)
    results = []
    with tempfile.TemporaryDirectory(prefix="aeneas-boundary-", dir=parent) as temporary:
        checkout = Path(temporary) / "checkout"
        subprocess.run(["git", "worktree", "add", "--detach", str(checkout), revision],
                       cwd=ROOT, check=True, capture_output=True)
        try:
            environment = dict(environment, CARGO_TARGET_DIR=str(HERE / "build/boundary-target"))
            selected = ({args.target: TARGETS[args.target]} if args.target else
                        {name: target for name, target in TARGETS.items()
                         if name.startswith("snapshot-") == (area == "snapshot")})
            for label, target in selected.items():
                directory = output if args.target else output / label
                directory.mkdir(parents=True, exist_ok=True)
                llbc = directory / "kernel.llbc"
                llbc.unlink(missing_ok=True)
                shutil.rmtree(directory / "Generated", ignore_errors=True)
                command = [charon, "cargo", "--preset=aeneas", "--sysroot", "default",
                           "--consts", args.constants, "--start-from", target, "--dest-file", str(llbc), "--", "--locked",
                           "-p", "delta_kernel", "--lib", "--no-default-features"]
                if args.no_normalize:
                    command.insert(command.index("--"), "--no-normalize")
                with (directory / "charon.log").open("w") as log:
                    translated = subprocess.run(command, cwd=checkout, env=environment,
                                                stdout=log, stderr=subprocess.STDOUT)
                complete = False
                roots = []
                if translated.returncode == 0 and llbc.exists():
                    artifact = json.loads(llbc.read_text())
                    roots = [item for item in artifact["translated"]["fun_decls"]
                             if item and item["item_meta"]["started_from"]]
                    try:
                        require_complete_llbc(llbc)
                        complete = bool(roots) and all(item["body"] != "Opaque" for item in roots)
                    except SystemExit:
                        pass
                result = dict(target=target, charon_exit=translated.returncode, complete_llbc=complete,
                              requested_function_count=len(roots), charon_command=command)
                result["charon_diagnostic"] = next((line for line in
                    (directory / "charon.log").read_text().splitlines()
                    if "error:" in line.lower() or "warning:" in line.lower()), "")
                if complete:
                    command = [str(aeneas), "-backend", "lean", "-namespace", "BoundaryProbe",
                               "-dest", str(directory), "-subdir", "Generated", "-split-files",
                               "-no-progress-bar", "-abort-on-error", str(llbc)]
                    with (directory / "aeneas.log").open("w") as log:
                        extracted = subprocess.run(command, cwd=checkout, env=environment,
                                                   stdout=log, stderr=subprocess.STDOUT)
                    result["aeneas_exit"] = extracted.returncode
                    result["aeneas_command"] = command
                    result["diagnostic"] = next((line for line in
                        (directory / "aeneas.log").read_text().splitlines()
                        if "error" in line.lower() or "exception" in line.lower()), "")
                    generated = directory / "Generated"
                    result["external_templates"] = sorted(
                        path.name for path in generated.glob("*_Template.lean"))
                results.append(dict(case=label, **result))
                print(json.dumps(results[-1]), flush=True)
        finally:
            subprocess.run(["git", "worktree", "remove", "--force", str(checkout)],
                           cwd=ROOT, check=True, capture_output=True)
    (output / "report.json").write_text(json.dumps(dict(
        revision=revision, constants=args.constants, area=area,
        translator=translator,
        normalize_associated_types=not args.no_normalize, proof_attempted=False,
        source="Unmodified committed production revision; no opaque application bodies",
        cases=results), indent=2) + "\n")


if __name__ == "__main__":
    main()
