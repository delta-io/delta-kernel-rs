#!/usr/bin/env python3
"""Verify that the vendored protocol matches its recorded SHA-256 digest."""

import hashlib
import json
from pathlib import Path
import sys


def main() -> int:
    directory = Path(__file__).resolve().parent / "protocol"
    source = json.loads((directory / "source.json").read_text())
    actual = hashlib.sha256((directory / "PROTOCOL.md").read_bytes()).hexdigest()
    if actual != source["sha256"]:
        print("PROTOCOL.md does not match protocol/source.json", file=sys.stderr)
        return 1
    print(f"Protocol source verified: {source['commit']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
