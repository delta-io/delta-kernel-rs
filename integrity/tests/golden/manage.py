#!/usr/bin/env python3
"""Maintain offline golden bundles without rewriting their table evidence."""

import argparse
from contextlib import redirect_stdout
import difflib
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import platform
import shlex
import shutil
import subprocess
import sys
import tarfile
import tempfile


MTIME_NS = 1_700_000_000_000_000_000
ROOT = Path(__file__).resolve().parents[3]
SOURCE = ROOT / "kernel/tests/data/basic_partitioned"
PROVENANCE_FIELDS = {
    "source_revision", "source_path", "writer", "runtime", "build", "generation_commands",
    "mutation_recipe", "parent_tree_sha256", "table_tree_sha256", "dbr_evidence", "evidence_depth",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def safe_name(name):
    require(isinstance(name, str) and name and "\\" not in name and "\0" not in name,
            f"unsafe path: {name!r}")
    parts = name.rstrip("/").split("/")
    require(all(part not in ("", ".", "..") for part in parts), f"unsafe path: {name!r}")
    return "/".join(parts)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def file_paths(directory):
    paths = sorted(directory.rglob("*"))
    for path in paths:
        require(not path.is_symlink(), f"symlinks are forbidden: {path}")
        require(path.is_dir() or path.is_file(), f"unsupported file type: {path}")
        safe_name(path.relative_to(directory).as_posix())
    return [path for path in paths if path.is_file()]


def table_records(bundle):
    return {
        path.relative_to(bundle).as_posix(): {
            "sha256": sha256(path.read_bytes()), "mtime_ns": path.stat().st_mtime_ns,
        }
        for path in file_paths(bundle / "delta")
    }


def tree_digest(records):
    return sha256(b"".join(
        name.encode("utf-8") + b"\0" + record["sha256"].encode("ascii") + b"\n"
        for name, record in sorted(records.items())
    ))


def read_json(path):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, f"duplicate JSON key {key!r}: {path}")
            result[key] = value
        return result

    return json.loads(path.read_bytes(), object_pairs_hook=unique_object)


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def check_bundle(bundle):
    require(bundle.is_dir() and not bundle.is_symlink(),
            f"missing or symlinked bundle directory: {bundle}")
    require(safe_name(bundle.name) == bundle.name, "fixture must have a single-component name")
    files = {path.relative_to(bundle).as_posix() for path in file_paths(bundle)}
    require("manifest.json" in files, "missing manifest.json")
    manifest = read_json(bundle / "manifest.json")
    require(isinstance(manifest, dict) and set(manifest) == {"provenance", "files"},
            "manifest must contain only provenance and files")
    provenance = manifest["provenance"]
    require(isinstance(provenance, dict) and set(provenance) == PROVENANCE_FIELDS,
            "provenance fields do not match the bundle schema")
    require(provenance["dbr_evidence"] == "unverified"
            or isinstance(provenance["dbr_evidence"], dict),
            "DBR evidence must be explicitly unverified or a verified evidence object")
    records = table_records(bundle)
    require(records and records == manifest["files"],
            "table bytes, paths, or required mtimes differ")
    require(tree_digest(records) == provenance["table_tree_sha256"], "table-tree digest differs")
    cases = {PurePosixPath(name).stem for name in files
             if name.startswith("cases/") and name.count("/") == 1 and name.endswith(".json")}
    require(cases, "bundle has no case configurations")
    expected_files = {"manifest.json"} | set(records)
    for case in sorted(cases):
        expected_files.add(f"cases/{case}.json")
        expected_files.update(f"expected/{case}.{suffix}"
                              for suffix in ("report.json", "stdout", "stderr"))
        config = read_json(bundle / f"cases/{case}.json")
        require(isinstance(config, dict) and set(config) == {
            "version", "config", "format", "expected_exit", "input", "cli",
        }, f"invalid configuration fields: {case}")
        require(config["format"] in ("text", "json") and config["input"] in ("path", "url")
                and type(config["expected_exit"]) is int and config["expected_exit"] in (0, 1, 2)
                and isinstance(config["config"], dict)
                and set(config["config"]) == {"metadata", "content", "warnings_as_errors"}
                and all(type(value) is bool for value in config["config"].values())
                and type(config["cli"]) is bool
                and (config["version"] is None or type(config["version"]) is int
                     and config["version"] >= 0), f"invalid configuration values: {case}")
        report_path = bundle / f"expected/{case}.report.json"
        require(report_path.is_file(), f"missing expectation: {report_path}")
        envelope = read_json(report_path)
        require(isinstance(envelope, dict)
                and set(envelope) == {"report", "complete", "coverage_counts"}
                and isinstance(envelope["report"], dict) and type(envelope["complete"]) is bool
                and isinstance(envelope["coverage_counts"], dict),
                f"invalid report envelope: {case}")
    require(files == expected_files,
            f"bundle entries differ: missing={sorted(expected_files - files)}, "
            f"orphan={sorted(files - expected_files)}")
    return manifest


def archive_entries(archive):
    result = subprocess.run(["zstd", "-q", "-d", "-c", "--", str(archive)],
                            check=True, stdout=subprocess.PIPE)
    stream = tarfile.open(fileobj=io.BytesIO(result.stdout), mode="r:", encoding="utf-8")
    members = stream.getmembers()
    seen = set()
    roots = set()
    for member in members:
        name = safe_name(member.name)
        require(name not in seen, f"duplicate tar entry: {name}")
        require(member.isdir() or member.isfile(), f"unsupported tar entry: {name}")
        require(not member.pax_headers, f"extended tar headers are forbidden: {name}")
        seen.add(name)
        roots.add(name.split("/")[0])
    require(len(roots) == 1, "archive must contain exactly one fixture root")
    fixture = roots.pop()
    require(any(member.isfile() and member.name == f"{fixture}/manifest.json"
                for member in members),
            "archive is missing its manifest")
    return stream, members, fixture


def unpack(archive, destination):
    require(not destination.exists(), f"destination already exists: {destination}")
    stream, members, fixture = archive_entries(archive)
    require(destination.name == fixture, "destination basename must equal the fixture name")
    # Validate paths and duplicates before creating any output.
    with stream, tempfile.TemporaryDirectory(
        prefix="golden-unpack-", dir=destination.parent,
    ) as temp:
        staging = Path(temp) / fixture
        staging.mkdir()
        for member in members:
            relative = PurePosixPath(safe_name(member.name)).parts[1:]
            path = staging.joinpath(*relative)
            if member.isdir():
                path.mkdir(parents=True, exist_ok=True)
            else:
                path.parent.mkdir(parents=True, exist_ok=True)
                with stream.extractfile(member) as source, path.open("xb") as target:
                    shutil.copyfileobj(source, target)
                os.utime(path, ns=(member.mtime * 1_000_000_000, member.mtime * 1_000_000_000))
        manifest = read_json(staging / "manifest.json")
        for name, record in manifest["files"].items():
            require(safe_name(name).startswith("delta/"), f"invalid table path: {name!r}")
            mtime = record["mtime_ns"]
            require(type(mtime) is int and mtime >= 0, f"invalid required mtime: {name}")
            path = staging / name
            require(path.is_file(), f"missing table file: {name}")
            os.utime(path, ns=(mtime, mtime))
        check_bundle(staging)
        staging.rename(destination)
    return fixture


def packed_bytes(bundle):
    manifest = check_bundle(bundle)
    data = io.BytesIO()
    paths = [bundle] + sorted(bundle.rglob("*"))
    with tarfile.open(
        fileobj=data, mode="w", format=tarfile.USTAR_FORMAT, encoding="utf-8",
    ) as archive:
        for path in paths:
            relative = path.relative_to(bundle).as_posix()
            name = bundle.name if path == bundle else f"{bundle.name}/{relative}"
            header = tarfile.TarInfo(name)
            header.uid = header.gid = 0
            header.uname = header.gname = ""
            header.mode = 0o755 if path.is_dir() else 0o644
            required_ns = manifest["files"].get(relative, {}).get("mtime_ns", MTIME_NS)
            header.mtime = required_ns // 1_000_000_000
            header.type = tarfile.DIRTYPE if path.is_dir() else tarfile.REGTYPE
            body = b"" if path.is_dir() else path.read_bytes()
            header.size = len(body)
            archive.addfile(header, io.BytesIO(body) if path.is_file() else None)
    result = subprocess.run(["zstd", "-q", "-19", "-T1", "-c"], input=data.getvalue(),
                            check=True, stdout=subprocess.PIPE)
    return result.stdout


def readable(data, name):
    if name.endswith(".json"):
        return json.dumps(json.loads(data), indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    return data.decode("utf-8", errors="backslashreplace")


def show_diff(old, new, name):
    if old == new:
        return
    print(f"\n{name}: {len(old)} -> {len(new)} bytes")
    before, after = readable(old, name) if old else "", readable(new, name) if new else ""
    for line in difflib.unified_diff(
        before.splitlines(keepends=True), after.splitlines(keepends=True),
        fromfile=f"original/{name}", tofile=f"proposed/{name}",
    ):
        sys.stdout.write(line if line.endswith("\n") else line + "\n\\ No newline at end of file\n")
    if before == after:
        print("JSON formatting differs; semantic content is identical.")


def repack(bundle, archive, accept):
    manifest = check_bundle(bundle)
    with tempfile.TemporaryDirectory(prefix="golden-original-") as temp:
        original_files = {}
        if archive.exists():
            stream, _, fixture = archive_entries(archive)
            stream.close()
            require(fixture == bundle.name, "fixture name differs from original archive")
            original = Path(temp) / fixture
            unpack(archive, original)
            old_manifest = check_bundle(original)
            require(old_manifest == manifest,
                    "table evidence or provenance differs from original archive")
            original_files = {path.relative_to(original).as_posix(): path.read_bytes()
                              for path in file_paths(original)}
        proposed = {path.relative_to(bundle).as_posix(): path.read_bytes()
                    for path in file_paths(bundle)}
        if original_files:
            require(all(original_files[name] == proposed[name] for name in manifest["files"]),
                    "table file bytes differ from original archive")
        for name in sorted(set(original_files) | set(proposed)):
            if not name.startswith("delta/"):
                if name not in original_files:
                    print(f"\nadded {name}")
                elif name not in proposed:
                    print(f"\nremoved {name}")
                show_diff(original_files.get(name, b""), proposed.get(name, b""), name)
        data = packed_bytes(bundle)
        print(f"\narchive sha256: {sha256(data)}")
        require(accept, "review the diffs, then repeat with --accept to write the archive")
        archive.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            prefix=f".{archive.name}.", dir=archive.parent, delete=False,
        ) as output:
            temporary = Path(output.name)
            try:
                output.write(data)
                output.close()
                temporary.replace(archive)
            finally:
                temporary.unlink(missing_ok=True)
        print(f"wrote {archive}")


def seed(args):
    require(not args.directory.exists(), f"destination already exists: {args.directory}")
    require(safe_name(args.fixture) == args.fixture, "fixture must have a single-component name")
    bundle = args.directory
    require(bundle.name == args.fixture, "destination basename must equal the fixture name")
    if args.kind == "raw-fidelity":
        log = bundle / "delta/_delta_log/00000000000000000000.json"
        log.parent.mkdir(parents=True)
        log.write_bytes(
            b'{"protocol":{"minReaderVersion":0,"minReaderVersion":1,"minWriterVersion":2},'
            b'"note":"escaped\\ttext . /"}\r\n'
            + json.dumps({"commitInfo": {"message": 'literal\\path "quoted"'}},
                         separators=(",", ":")).encode("utf-8")
            + b'\r\n{"broken":\r\n'
        )
        parent = sha256(b"")
        source_path = Path(__file__).resolve().relative_to(ROOT).as_posix()
        writer = "synthetic Python generator; not a Delta writer"
        runtime = f"Python {platform.python_version()}"
        build = f"{platform.python_implementation()} {' '.join(platform.python_build())}"
        depth = "synthetic log-only; no physical data files"
        recipe = (
            "Generate the ticket-07 raw-fidelity bytes in manage.py: duplicate protocol member "
            "minReaderVersion (0 then 1), escaped tab note, compact JSON commitInfo with literal "
            "backslash and quotes, malformed final JSONL record, and CRLF endings. "
            "No parent table exists; parent_tree_sha256 is the empty-tree digest. "
            "source_revision identifies the ticket base; the generator belongs to ticket 07."
        )
    else:
        require(args.source.is_dir() and not args.source.is_symlink(),
                f"missing or symlinked source: {args.source}")
        require(args.source.resolve() == SOURCE.resolve(),
                "writer seeds must use the documented basic_partitioned source")
        file_paths(args.source)
        bundle.mkdir(parents=True)
        shutil.copytree(args.source, bundle / "delta")
        for path in file_paths(bundle / "delta"):
            os.utime(path, ns=(MTIME_NS, MTIME_NS))
        parent = tree_digest(table_records(bundle))
        source_path = args.source.resolve().relative_to(ROOT).as_posix()
        writer, runtime = "Delta Lake 2.1.1", "Apache Spark 3.3.1"
        build = "not recorded in source commitInfo"
        depth = "complete writer table; physical contents unverified"
        recipe = "Copy the complete source table without changing any file bytes or names."
    commits = sorted((bundle / "delta/_delta_log").glob("*.json"))
    if args.kind == "writer-no-provenance":
        for path in commits:
            lines = path.read_bytes().splitlines(keepends=True)
            path.write_bytes(b"".join(line for line in lines
                                     if "commitInfo" not in json.loads(line)))
        recipe += " Remove only JSONL records whose top-level object contains commitInfo."
    elif args.kind == "writer-bad-protocol":
        path = bundle / "delta/_delta_log/00000000000000000000.json"
        original = path.read_bytes()
        require(original.count(b'"minReaderVersion":1') == 1,
                "source protocol does not match seed recipe")
        path.write_bytes(original.replace(b'"minReaderVersion":1', b'"minReaderVersion":0', 1))
        recipe += (' Replace the sole version-0 "minReaderVersion":1 token '
                   'with "minReaderVersion":0.')
    for path in file_paths(bundle / "delta"):
        os.utime(path, ns=(MTIME_NS, MTIME_NS))
    records = table_records(bundle)
    manifest = {
        "provenance": {
            "source_revision": args.source_revision, "source_path": source_path,
            "writer": writer, "runtime": runtime, "build": build,
            "generation_commands": [args.command],
            "mutation_recipe": recipe + f" Set filesystem mtimes to {MTIME_NS} ns as synthetic "
                               "filesystem controls, not writer timestamps.",
            "parent_tree_sha256": parent, "table_tree_sha256": tree_digest(records),
            "dbr_evidence": "unverified", "evidence_depth": depth,
        },
        "files": records,
    }
    write_json(bundle / "manifest.json", manifest)
    (bundle / "cases").mkdir()
    (bundle / "expected").mkdir()
    print(f"seeded {bundle}; add reviewed configurations and expectations "
          "before checking or repacking")


def self_test():
    def rejected(action):
        try:
            action()
        except ValueError:
            return
        raise AssertionError("invalid operation was accepted")

    # GIVEN: opaque malformed evidence and a required mtime that USTAR cannot represent directly.
    with tempfile.TemporaryDirectory(prefix="golden-self-test-") as temporary:
        directory = Path(temporary)
        bundle = directory / "original/fixture"
        table_file = bundle / "delta/_delta_log/00000000000000000000.json"
        table_file.parent.mkdir(parents=True)
        raw = b'{"duplicate":1,"duplicate":2,"escaped":"\\t"}\r\n{"broken":\r\n'
        table_file.write_bytes(raw)
        required_ns = MTIME_NS + 123
        os.utime(table_file, ns=(required_ns, required_ns))
        records = table_records(bundle)
        provenance = {field: "synthetic self-test" for field in PROVENANCE_FIELDS}
        provenance.update(generation_commands=["manage.py self-test"],
                          table_tree_sha256=tree_digest(records),
                          parent_tree_sha256=tree_digest(records),
                          dbr_evidence="unverified")
        write_json(bundle / "manifest.json", {"provenance": provenance, "files": records})
        (bundle / "cases").mkdir()
        (bundle / "expected").mkdir()
        write_json(bundle / "cases/check.json", {
            "version": 0, "config": {"metadata": True, "content": False,
                                      "warnings_as_errors": True},
            "format": "text", "expected_exit": 1,
            "input": "path", "cli": False,
        })
        write_json(bundle / "expected/check.report.json", {
            "report": {}, "complete": False, "coverage_counts": {},
        })
        (bundle / "expected/check.stdout").write_bytes(b"diagnostic\n")
        (bundle / "expected/check.stderr").write_bytes(b"")

        # WHEN: the bundle is packed twice and extracted with its recorded nanosecond times.
        archive = directory / "fixture.tar.zst"
        with redirect_stdout(io.StringIO()):
            rejected(lambda: repack(bundle, archive, False))
            assert not archive.exists()
            repack(bundle, archive, True)
        original_bytes = archive.read_bytes()
        os.utime(bundle / "expected/check.stdout", ns=(0, 0))
        assert original_bytes == packed_bytes(bundle)
        destination = directory / "unpacked/fixture"
        destination.parent.mkdir()
        unpack(archive, destination)

        # THEN: bytes and ns survive; updates require acceptance and cannot change evidence.
        restored = destination / "delta/_delta_log/00000000000000000000.json"
        assert restored.read_bytes() == raw and restored.stat().st_mtime_ns == required_ns
        (destination / "expected/check.stdout").write_bytes(b"changed diagnostic")
        output = io.StringIO()
        with redirect_stdout(output):
            rejected(lambda: repack(destination, archive, False))
        assert "changed diagnostic" in output.getvalue() and archive.read_bytes() == original_bytes
        restored.write_bytes(raw + b" ")
        rejected(lambda: repack(destination, archive, True))
        restored.write_bytes(raw)
        os.utime(restored, ns=(required_ns + 1, required_ns + 1))
        rejected(lambda: repack(destination, archive, True))

        # GIVEN: tar entries that could overwrite an earlier file or escape their fixture directory.
        for names in (("fixture/manifest.json", "fixture/manifest.json"),
                      ("/fixture/manifest.json",), ("fixture/../escape",),
                      ("fixture\\escape",), ("fixture//escape",)):
            data = io.BytesIO()
            with tarfile.open(fileobj=data, mode="w", format=tarfile.USTAR_FORMAT) as tar:
                for name in names:
                    header = tarfile.TarInfo(name)
                    header.size = 2
                    tar.addfile(header, io.BytesIO(b"{}"))
            encoded = subprocess.run(["zstd", "-q", "-c"], input=data.getvalue(),
                                     check=True, stdout=subprocess.PIPE).stdout
            malicious = directory / "malicious.tar.zst"
            malicious.write_bytes(encoded)

            # WHEN/THEN: archive inspection rejects the entries before extraction starts.
            rejected(lambda: archive_entries(malicious))
    print("self-test passed: deterministic archives, raw bytes, ns mtimes, "
          "explicit acceptance, path rejection")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command_name", required=True)
    commands.add_parser("self-test", help="check the workflow using disposable synthetic bundles")
    for name in ("check", "provenance"):
        command = commands.add_parser(name)
        command.add_argument("target", type=Path)
    command = commands.add_parser("unpack")
    command.add_argument("archive", type=Path)
    command.add_argument("directory", type=Path)
    command = commands.add_parser("repack")
    command.add_argument("directory", type=Path)
    command.add_argument("archive", type=Path)
    command.add_argument("--accept", action="store_true")
    command = commands.add_parser("seed")
    command.add_argument("fixture")
    command.add_argument("directory", type=Path)
    command.add_argument("--source", type=Path, default=SOURCE)
    command.add_argument("--source-revision", required=True)
    command.add_argument("--kind", choices=(
        "writer-basic", "writer-no-provenance", "writer-bad-protocol", "raw-fidelity",
    ), default="writer-basic")
    args = parser.parse_args()
    args.command = shlex.join([
        "python3", str(Path(__file__).resolve().relative_to(ROOT)), *sys.argv[1:],
    ])
    try:
        if args.command_name == "self-test":
            self_test()
        elif args.command_name == "seed":
            seed(args)
        elif args.command_name == "unpack":
            unpack(args.archive, args.directory)
            print(f"unpacked {args.archive} into {args.directory}")
        elif args.command_name == "repack":
            repack(args.directory, args.archive, args.accept)
        else:
            with tempfile.TemporaryDirectory(prefix="golden-check-") as temp:
                bundle = args.target
                if not bundle.is_dir():
                    stream, _, fixture = archive_entries(args.target)
                    stream.close()
                    bundle = Path(temp) / fixture
                    unpack(args.target, bundle)
                manifest = check_bundle(bundle)
                if args.command_name == "provenance":
                    print(json.dumps(manifest["provenance"], indent=2, ensure_ascii=False))
                else:
                    print(f"checked {args.target}: table bytes, mtimes, "
                          "bundle entries, and JSON expectations")
    except (
        ValueError, KeyError, TypeError, OSError, tarfile.TarError, subprocess.CalledProcessError,
    ) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
