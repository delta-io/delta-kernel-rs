"""Repeat the acceptance build script's downloader without building Kernel or extracting the corpus."""

import gzip
import hashlib
import os
from pathlib import Path
import subprocess
import sys

EXPECTED_SHA256 = "6d86cada9aa6070cc23a77e3704af095a2ed838c3c198f3a5c39c7d9868f6eeb"


def main():
    root = Path.cwd()
    executable = root / "target/dat-download-probe/debug/dat-download-diagnostic"
    if os.name == "nt":
        executable = executable.with_suffix(".exe")
    diagnostic_root = root / "dat-download-diagnostics"
    diagnostic_root.mkdir(exist_ok=True)
    for attempt in range(1, 21):
        directory = diagnostic_root / f"attempt-{attempt:02d}"
        directory.mkdir(exist_ok=True)
        environment = dict(os.environ, DELTA_ACCEPTANCE_DOWNLOAD_DIAGNOSTICS=str(directory))
        result = subprocess.run(
            [str(executable), "--download-only"],
            capture_output=True,
            text=True,
            env=environment,
            timeout=90,
        )
        (directory / "process.txt").write_text(result.stdout + result.stderr)
        response_files = list(directory.rglob("response.bin"))
        hashes = {}
        for path in response_files:
            with path.open("rb") as response:
                hashes[str(path.relative_to(directory))] = hashlib.file_digest(response, "sha256").hexdigest()
        (directory / "python-sha256.txt").write_text(repr(hashes) + "\n")
        print(f"attempt={attempt} exit_status={result.returncode} python_sha256={hashes}", flush=True)
        if result.returncode or not hashes or any(value != EXPECTED_SHA256 for value in hashes.values()):
            print(result.stdout)
            print(result.stderr)
            for path in response_files:
                try:
                    with gzip.open(path, "rb") as archive:
                        while archive.read(1024 * 1024):
                            pass
                    print(f"gzip validation succeeded: {path}")
                except Exception as error:
                    print(f"gzip validation failed: {path}: {error!r}")
            return result.returncode or 1
        for path in response_files:
            path.unlink()
    return 0


if __name__ == "__main__":
    sys.exit(main())
