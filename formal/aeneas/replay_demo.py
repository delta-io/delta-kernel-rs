#!/usr/bin/env python3
"""Verify production file identity, mutable recording, and checkpoint suppression with frozen-proof mutations."""

import argparse
import difflib
import json
import re
import shutil
import subprocess
import time

from domain_demo import run
from extract import HERE, ROOT, pinned_configuration, require_complete_llbc
from sandbox import experiment_checkout
from verify import check_tools, digest, prepare_protocol

PACKAGE = "replay-demo"
SOURCE = "kernel/src/log_replay/mod.rs"
GENERATED = {"Types.lean", "Funs.lean"}
TEMPLATES = {"FunsExternal_Template.lean", "TypesExternal_Template.lean"}
CHECKPOINT_SOURCE = "kernel/src/log_replay/deduplicator.rs"
CHECKPOINT_BODY = "        self.seen_file_keys.contains(&key)"
DERIVE = "#[derive(Debug, Hash, Eq, PartialEq, serde::Serialize, serde::Deserialize, Clone)]"
STRUCT_END = "    dv_unique_id: Option<String>,\n}\n"


def external_signatures(template):
    """Ignore template declaration order while requiring exactly the reviewed signatures."""
    declarations = re.findall(r"^axiom\s+.*?(?=\n/--|\Z)", template, re.MULTILINE | re.DOTALL)
    return sorted(" ".join(declaration.split()) for declaration in declarations)


def fixed_inputs(local):
    demo = local / PACKAGE
    paths = list((local.parent / "DeltaProtocol").glob("*.lean"))
    paths += [local.parent / "protocol/PROTOCOL.md"]
    paths += list(demo.glob("*.lean")) + list((local / "library").glob("*.lean"))
    paths += [demo / "ReplayGenerated" / name for name in
              ("FunsExternal.lean", "TypesExternal.lean")]
    settings = ("lakefile.toml", "lake-manifest.json", "lean-toolchain", "demo.lock.json")
    paths += [demo / name for name in settings]
    return {str(path.relative_to(local.parent)): digest(path) for path in paths}


def variant(baseline, body):
    if body is None:
        return baseline
    if baseline.count(DERIVE) != 1 or baseline.count(STRUCT_END) != 1:
        raise SystemExit("Expected exactly one FileActionKey derivation and structure")
    implementation = ("\nimpl PartialEq for FileActionKey {\n"
                      "    fn eq(&self, other: &Self) -> bool {\n"
                      + body + "\n    }\n}\n")
    return baseline.replace(DERIVE, DERIVE.replace("Eq, PartialEq,", "Eq,"))\
        .replace(STRUCT_END, STRUCT_END + implementation)


def extract(checkout, local, output, configuration, lock):
    _, aeneas, charon, environment = configuration
    output.mkdir(parents=True, exist_ok=True)
    llbc = output / "identity.llbc"
    llbc.unlink(missing_ok=True)
    shutil.rmtree(output / "ReplayGenerated", ignore_errors=True)
    command = [charon, "cargo", "--preset=aeneas", "--sysroot", "default", "--consts", "values"]
    command += ["--rustc-arg=" + argument for argument in lock["rustc_args"]]
    for target in lock["targets"]:
        command += ["--start-from", target]
    command += ["--dest-file", str(llbc), "--", "--locked", "-p", "delta_kernel",
                "--lib", "--no-default-features"]
    run(command, checkout, output / "charon.log", environment)
    require_complete_llbc(llbc)
    run([str(aeneas), "-backend", "lean", "-namespace", "ReplayKernel", "-dest", str(output),
         "-subdir", "ReplayGenerated", "-split-files", "-abort-on-error",
         "-no-progress-bar", str(llbc)], checkout, output / "aeneas.log", environment)
    generated = output / "ReplayGenerated"
    if {path.name for path in generated.iterdir()} != GENERATED | TEMPLATES:
        raise SystemExit("Unexpected generated files; review the library boundary")
    for template in TEMPLATES:
        actual = external_signatures((generated / template).read_text())
        if actual != lock["external_signatures"][template]:
            raise SystemExit("External interface changed; review the model: " + template)
    for name in GENERATED:
        shutil.copyfile(generated / name, local / PACKAGE / "ReplayGenerated" / name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--refresh-generated", action="store_true")
    args = parser.parse_args()
    configuration = pinned_configuration()
    lake = check_tools()
    lock = json.loads((HERE / PACKAGE / "demo.lock.json").read_text())
    for path, expected in lock["source_sha256"].items():
        if digest(ROOT / path) != expected:
            raise SystemExit("Source differs from replay demo pin: " + path)
    fixed = fixed_inputs(HERE)
    output = HERE / "build/replay-demo"
    output.mkdir(parents=True, exist_ok=True)
    (output / "report.json").unlink(missing_ok=True)
    baseline = (ROOT / SOURCE).read_text()
    checkpoint = (ROOT / CHECKPOINT_SOURCE).read_text()
    if checkpoint.count(CHECKPOINT_BODY) != 1:
        raise SystemExit("Expected exactly one checkpoint membership decision")
    cases = [
        ("baseline", None, True),
        ("compare-dv-before-path",
         "        self.dv_unique_id == other.dv_unique_id && self.path == other.path", True),
        ("ignore-deletion-vector",
         "        let _same_dv = self.dv_unique_id == other.dv_unique_id;\n"
         "        self.path == other.path", False),
        ("ignore-path",
         "        let _same_path = self.path == other.path;\n"
         "        self.dv_unique_id == other.dv_unique_id", False),
        ("equivalent-recording-branch", None, True),
        ("reverse-recording-mode", None, False),
        ("forget-unseen-commit-key", None, False),
        ("accept-duplicate-commit-key", None, False),
        ("keep-superseded-checkpoint-file", None, False),
        ("drop-unseen-checkpoint-file", None, False),
    ]
    results = []
    with experiment_checkout(configuration, "aeneas-replay-demo-") as (checkout, local):
        prepare_protocol(local)
        demo = local / PACKAGE
        (demo / ".lake").mkdir(exist_ok=True)
        (demo / ".lake/packages").symlink_to((HERE / ".lake/packages").resolve())
        environment = dict(configuration[3],
                           CARGO_TARGET_DIR=str(HERE / "build/replay-probe-target"))
        selected = (*configuration[:3], environment)
        for label, body, expected in cases:
            case = output / label
            case.mkdir(exist_ok=True)
            started = time.monotonic()
            source = variant(baseline, body)
            mode_condition = "            if self.is_log_batch {"
            if label in {"equivalent-recording-branch", "reverse-recording-mode",
                         "forget-unseen-commit-key"}:
                replacements = {
                    "equivalent-recording-branch": "            if !self.is_log_batch { } else {",
                    "reverse-recording-mode": "            if !self.is_log_batch {",
                    "forget-unseen-commit-key":
                        "            if self.is_log_batch && self.seen_file_keys.contains(&key) {",
                }
                if source.count(mode_condition) != 1:
                    raise SystemExit("Expected exactly one mutable recording condition")
                source = source.replace(mode_condition, replacements[label])
            if label == "accept-duplicate-commit-key":
                duplicate_return = "            true\n        } else {"
                if source.count(duplicate_return) != 1:
                    raise SystemExit("Expected exactly one duplicate return")
                source = source.replace(duplicate_return, "            false\n        } else {")
            checkpoint_source = checkpoint
            if label in {"keep-superseded-checkpoint-file", "drop-unseen-checkpoint-file"}:
                decision = "false" if label == "keep-superseded-checkpoint-file" else "true"
                checkpoint_source = checkpoint.replace(
                    CHECKPOINT_BODY,
                    "        let _seen = self.seen_file_keys.contains(&key);\n        " + decision)
            (checkout / SOURCE).write_text(source)
            (checkout / CHECKPOINT_SOURCE).write_text(checkpoint_source)
            (case / "rust.patch").write_text("".join(difflib.unified_diff(
                baseline.splitlines(keepends=True), source.splitlines(keepends=True),
                fromfile=SOURCE, tofile=SOURCE)))
            with (case / "rust.patch").open("a") as patch:
                patch.write("".join(difflib.unified_diff(
                    checkpoint.splitlines(keepends=True),
                    checkpoint_source.splitlines(keepends=True),
                    fromfile=CHECKPOINT_SOURCE, tofile=CHECKPOINT_SOURCE)))
            print(label + ": extracting production replay methods ...", flush=True)
            extract(checkout, local, case, selected, lock)
            if label == "baseline":
                for name in GENERATED:
                    fresh = demo / "ReplayGenerated" / name
                    saved = HERE / PACKAGE / "ReplayGenerated" / name
                    if args.refresh_generated:
                        shutil.copyfile(fresh, saved)
                    elif fresh.read_bytes() != saved.read_bytes():
                        raise SystemExit("Stale generated replay: " + name)
            run([lake, "build", "ReplayGenerated"], demo,
                case / "translation-build.log", environment)
            with (case / "proof.log").open("w") as stream:
                result = subprocess.run([lake, "build"], cwd=demo, env=environment,
                                        stdout=stream, stderr=subprocess.STDOUT)
            errors = [line for line in (case / "proof.log").read_text().splitlines()
                      if line.startswith("error:")]
            if (result.returncode == 0) != expected:
                raise SystemExit("Unexpected proof result: " + str(case / "proof.log"))
            if not expected and not any(
                    re.search(r"(?:ReplayProof|MutableReplay)\.lean:\d+:\d+: unsolved goals", line)
                    for line in errors):
                raise SystemExit("Mutation failed before its semantic obligation")
            if fixed_inputs(local) != fixed or fixed_inputs(HERE) != fixed:
                raise SystemExit("Protocol, abstraction, model, or proof changed during the run")
            results.append(dict(case=label, proof_passed=result.returncode == 0,
                                extraction_succeeded=True, translation_compiled=True,
                                fixed_inputs_unchanged=True,
                                rust_source_sha256={path: digest(checkout / path)
                                                    for path in lock["source_sha256"]},
                                generated_sha256={name: digest(demo / "ReplayGenerated" / name)
                                                  for name in GENERATED}, errors=errors,
                                seconds=round(time.monotonic() - started, 2)))
            print(label + ": " + ("PASS" if expected else "REJECTED by fixed proof"), flush=True)
    report = dict(source_sha256=lock["source_sha256"], rustc_args=lock["rustc_args"],
                  fixed_inputs=fixed, results=results,
                  scope="Extracted equality, mutable recording, and checkpoint membership; "
                        "call-sequence induction assumes decoded key coverage and phase handoff")
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Report: " + str(output / "report.json"))


if __name__ == "__main__":
    main()
