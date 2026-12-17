#!/usr/bin/env bash
set -euo pipefail

VERUS_VERSION="0.2026.12.13.c2ee748"
verus_binary="${VERUS:-verus}"
reported_version="$("$verus_binary" --version)"
if [[ "$reported_version" != *"$VERUS_VERSION"* ]]; then
    printf 'Expected Verus %s, got %s\n' "$VERUS_VERSION" "$reported_version" >&2
    exit 1
fi

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
exec "$verus_binary" --no-cheating --crate-type lib \
    "$repo_root/verification/interval_arithmetic.rs"
