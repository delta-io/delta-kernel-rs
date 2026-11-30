#!/usr/bin/env python3
"""Run selected, immutable upstream libraries without changing Kernel's Dylint workspace."""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
CONFIG = json.loads((HERE / "libraries.json").read_text())

CATALOG = json.loads((HERE / "source-inventory.json").read_text())


def selected_rules(config, effects):
    for key in ("git", "rev"):
        if config[key] != CATALOG[key]:
            raise ValueError(f"{key} must match the audited source inventory")
    result = {}
    for group, status in (("advisory", "advisory"), ("effects", "opt-in-effects")):
        supported = {
            Path(item["path"]).name: item["path"]
            for item in CATALOG["libraries"] if item["status"] == status
        }
        for name, path in config[group].items():
            if supported.get(name) != path:
                raise ValueError(f"unsupported {group} lint name/path: {name} = {path}")
        if group == "advisory" or effects:
            result.update(config[group])
    if not result:
        raise ValueError("select at least one audited lint")
    return result


def fixture_expectations(source, rules):
    expected = set()
    for number, line in enumerate(source.splitlines(), 1):
        for kind, rule in re.findall(r"// expect(-effects|-next)?: (\w+)", line):
            if rule in rules:
                expected.add((number + (kind == "-next"), rule))
    missing = set(rules) - {rule for _, rule in expected}
    if missing:
        raise ValueError(f"selected lints lack positive fixture expectations: {sorted(missing)}")
    return expected


def reject_unknown_lints(output):
    for message in cargo_messages(output):
        if (message.get("code") or {}).get("code") == "unknown_lints":
            raise ValueError(f"compiler did not recognize a configured lint: {message['message']}")


def run(command, env, timeout):
    return subprocess.run(
        command, cwd=ROOT, env=env, text=True, capture_output=True, timeout=timeout
    )


def cargo_messages(output):
    for line in output.splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("reason") == "compiler-message":
            yield item["message"]


def diagnostics(output, rules):
    found = {}
    for message in cargo_messages(output):
        code = (message.get("code") or {}).get("code")
        if code not in rules:
            continue
        primary = next((span for span in message["spans"] if span["is_primary"]), None)
        if primary is None:
            raise RuntimeError(f"upstream diagnostic has no primary span: {code}")
        finding = {
            "lint": code,
            "file": primary["file_name"],
            "line": primary["line_start"],
            "column": primary["column_start"],
            "message": message["message"],
        }
        key = tuple(finding.values())
        found[key] = finding
    return sorted(found.values(), key=lambda item: (item["file"], item["line"], item["lint"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["fixture", "audit"])
    parser.add_argument("--effects", action="store_true", help="include the bounded MIR audit")
    parser.add_argument("--tests", action="store_true", help="audit Kernel test targets too")
    parser.add_argument("--output", type=Path, help="JSON inventory destination")
    parser.add_argument("--timeout", type=int, default=1800, help="seconds per Cargo invocation")
    args = parser.parse_args()
    rules = selected_rules(CONFIG, args.effects)
    expected = fixture_expectations((HERE / "fixture/src/lib.rs").read_text(), rules) if args.mode == "fixture" else None
    target_dir = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target/upstream-dylint")).resolve()
    output = (args.output or target_dir / f"{args.mode}-inventory.json").resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target_dir)
    env.setdefault("CARGO_BUILD_JOBS", "4")
    env["DYLINT_TOML"] = (HERE / "dylint.toml").read_text()
    env["DYLINT_RUSTFLAGS"] = " ".join(f"-W{rule}" for rule in rules)
    version = run(["cargo", "dylint", "--version"], env, args.timeout)
    if version.returncode or version.stdout.strip() != f"cargo-dylint {CONFIG['cli_version']}":
        sys.exit(
            f"Install cargo-dylint and dylint-link {CONFIG['cli_version']}; "
            f"see {HERE / 'README.md'}"
        )
    manifest = HERE / "fixture/Cargo.toml" if args.mode == "fixture" else ROOT / "Cargo.toml"
    lockfiles = [ROOT / "Cargo.lock", HERE / "fixture/Cargo.lock"]
    before = {str(path): path.read_bytes() for path in lockfiles}
    command = ["cargo", "dylint", "--git", CONFIG["git"], "--rev", CONFIG["rev"]]
    for path in rules.values():
        command.extend(["--pattern", path])
    command.extend(["--fail-on-no-libraries", "--no-deps", "--manifest-path", str(manifest)])
    if args.mode == "audit":
        command.extend(["-p", "delta_kernel"])
    command.extend(["--", "--tests" if args.mode == "fixture" or args.tests else "--lib"])
    if args.mode == "audit":
        command.append("--all-features")
    command.extend(["--locked", "--message-format=json"])
    print(f"Checking {args.mode} with {len(rules)} upstream libraries at {CONFIG['rev']}", flush=True)
    result = run(command, env, args.timeout)
    output.with_suffix(".cargo.jsonl").write_text(result.stdout)
    output.with_suffix(".stderr.log").write_text(result.stderr)
    reject_unknown_lints(result.stdout)
    findings = diagnostics(result.stdout, rules)
    limits = sorted({
        message["message"] for message in cargo_messages(result.stdout)
        if message["message"].startswith("reached work limit")
    })
    evidence = {
        "source": {key: CONFIG[key] for key in ["git", "rev", "cli_version", "toolchain"]},
        "mode": args.mode,
        "tests": args.mode == "fixture" or args.tests,
        "effects": args.effects,
        "repository_head": run(["git", "rev-parse", "HEAD"], env, args.timeout).stdout.strip(),
        "command": command,
        "config_sha256": hashlib.sha256(env["DYLINT_TOML"].encode()).hexdigest(),
        "source_inventory_sha256": hashlib.sha256(
            (HERE / "source-inventory.json").read_bytes()
        ).hexdigest(),
        "rules": rules,
        "cargo_exit_code": result.returncode,
        "counts": {rule: Counter(item["lint"] for item in findings)[rule] for rule in rules},
        "findings": findings,
        "work_limit_reached": bool(limits),
        "analysis_limits": limits,
        "status": "cargo_failed" if result.returncode else (
            "fixture_pending_validation" if args.mode == "fixture" else "audit_complete"
        ),
    }
    output.write_text(json.dumps(evidence, indent=2) + "\n")
    if result.returncode:
        errors = [
            message.get("rendered") or message["message"]
            for message in cargo_messages(result.stdout) if message["level"] == "error"
        ]
        sys.exit(
            f"Cargo failed; see {output.with_suffix('.stderr.log')}\n"
            + "".join(errors)[-8000:]
            + result.stderr[-8000:]
        )
    if any(path.read_bytes() != before[str(path)] for path in lockfiles):
        sys.exit("Dylint changed a lockfile")
    if args.mode == "fixture":
        actual = {(item["line"], item["lint"]) for item in findings}
        if (
            actual != expected
            or len(findings) != len(actual)
            or any(item["file"] != "src/lib.rs" for item in findings)
            or limits
        ):
            evidence["status"] = "fixture_diagnostics_mismatch"
            output.write_text(json.dumps(evidence, indent=2) + "\n")
            sys.exit(
                f"Fixture diagnostics differ: missing={expected - actual}; "
                f"extra={actual - expected}"
            )
        test = run(
            ["cargo", f"+{CONFIG['toolchain']}", "test", "--manifest-path", str(manifest), "--locked"],
            env,
            args.timeout,
        )
        output.with_suffix(".tests.log").write_text(test.stdout + test.stderr)
        evidence["fixture_test_exit_code"] = test.returncode
        evidence["status"] = "fixture_verified" if not test.returncode else "fixture_tests_failed"
        output.write_text(json.dumps(evidence, indent=2) + "\n")
        if test.returncode:
            sys.exit(test.stdout + test.stderr)
        print("Exact positive/negative diagnostics and fixture runtime tests passed.")
    print(f"Advisory findings: {evidence['counts']}; inventory: {output}")
    if limits:
        print(f"MIR exploration reached its work limit in {len(limits)} functions; see inventory.")


if __name__ == "__main__":
    main()
