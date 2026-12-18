#!/usr/bin/env python3
"""Extract the pinned production methods, or check that their Lean translation is unchanged."""

import argparse
import difflib
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
EXPECTED_FILES = {"Types.lean", "Funs.lean"}


def run_logged(command, log, environment):
    with log.open("w") as output:
        result = subprocess.run(
            command, cwd=ROOT, env=environment, stdout=output, stderr=subprocess.STDOUT
        )
    if result.returncode:
        raise SystemExit("Command failed; see {}".format(log))


def require_complete_llbc(path):
    """Charon can exit successfully with translation errors; reject that partial artifact."""
    artifact = json.loads(path.read_text())
    if artifact.get("has_errors") is not False:
        raise SystemExit("Incomplete Charon translation; refusing proof extraction: " + str(path))


def pinned_configuration():
    """Validate the baseline inputs and select the pinned experiment tools."""
    lock = json.loads((HERE / "toolchain.lock.json").read_text())
    for relative, expected in lock["source_sha256"].items():
        if hashlib.sha256((ROOT / relative).read_bytes()).hexdigest() != expected:
            raise SystemExit("Source differs from the experiment pin: " + relative)

    aeneas = Path(os.environ.get("AENEAS_DIR", str(HERE / "toolchain/aeneas"))) / "aeneas"
    charon = os.environ.get("CHARON") or shutil.which("charon")
    if not aeneas.is_file() or not charon:
        raise SystemExit("Set AENEAS_DIR and CHARON to the pinned tools described in README.md")
    version = subprocess.check_output([str(aeneas), "-version"], text=True).strip()
    if version != "aeneas " + lock["aeneas"]["release"]:
        raise SystemExit("Unexpected Aeneas version: " + version)
    toolchain = subprocess.check_output([charon, "toolchain-version"], text=True).strip()
    if toolchain != lock["charon"]["rust_toolchain"]:
        raise SystemExit("Unexpected Charon Rust toolchain: " + toolchain)
    environment = os.environ.copy()
    environment.setdefault("CARGO_TARGET_DIR", str(HERE / "build/kernel-target"))
    return lock, aeneas, charon, environment


def translate(configuration, output, logs):
    """Translate the selected production bodies, rejecting additional external templates."""
    lock, aeneas, charon, environment = configuration
    output.mkdir(parents=True, exist_ok=True)
    logs.mkdir(parents=True, exist_ok=True)
    llbc = output / "net.llbc"
    command = [charon, "cargo", "--preset=aeneas", "--sysroot", "default"]
    for target in lock["targets"]:
        command.extend(["--start-from", target])
    command.extend([
        "--dest-file", str(llbc), "--", "--locked", "-p", "delta_kernel",
        "--lib", "--no-default-features",
    ])
    run_logged(command, logs / "extraction-charon.log", environment)
    require_complete_llbc(llbc)
    run_logged([
        str(aeneas), "-backend", "lean", "-namespace", "KernelCrc", "-dest", str(output),
        "-subdir", "Generated", "-split-files", "-no-progress-bar", "-abort-on-error",
        str(llbc),
    ], logs / "extraction-aeneas.log", environment)
    generated = output / "Generated"
    if {file.name for file in generated.iterdir()} != EXPECTED_FILES:
        raise SystemExit("Unexpected generated files; review any new external dependencies")
    return generated, llbc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Compare without rewriting Lean files")
    arguments = parser.parse_args()
    configuration = pinned_configuration()
    build = HERE / "build"
    build.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="extract-", dir=build) as temporary:
        generated, llbc = translate(configuration, Path(temporary), build)
        changed = []
        for filename in sorted(EXPECTED_FILES):
            source = generated / filename
            destination = HERE / "Generated" / filename
            if arguments.check:
                if source.read_bytes() != destination.read_bytes():
                    changed.append(filename)
                    print("".join(difflib.unified_diff(
                        destination.read_text().splitlines(keepends=True),
                        source.read_text().splitlines(keepends=True),
                        fromfile=str(destination), tofile="regenerated/" + filename,
                    )), end="")
            else:
                shutil.copyfile(source, destination)
        if changed:
            raise SystemExit("Generated Lean differs: " + ", ".join(changed))
        shutil.copyfile(llbc, build / "net.llbc")
    print("Production extraction matches Generated/." if arguments.check else "Regenerated Lean.")


if __name__ == "__main__":
    main()
