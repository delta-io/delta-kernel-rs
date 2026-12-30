#!/usr/bin/env bash
set -euo pipefail

module_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd "$module_dir/.." && pwd)"
rev_file="$module_dir/rust-kernel-revision"

if [[ ! -f "$rev_file" ]]; then
  echo "Missing $rev_file." >&2
  exit 1
fi

revision="$(<"$rev_file")"
if [[ ! "$revision" =~ ^[0-9a-f]{40}$ ]]; then
  echo "unified-kernel/rust-kernel-revision must contain a 40-char lowercase hex commit SHA," \
    "got '$revision'." >&2
  exit 1
fi

if ! git -C "$repo_dir" rev-parse --verify --quiet --end-of-options \
  "${revision}^{commit}" >/dev/null; then
  echo "unified-kernel/rust-kernel-revision ($revision) does not resolve to a commit" \
    "in this repository." >&2
  exit 1
fi

base_sha="${BASE_SHA:-}"
if [[ -n "$base_sha" ]]; then
  if [[ ! "$base_sha" =~ ^[0-9a-f]{40}$ ]]; then
    echo "BASE_SHA must be a 40-char lowercase hex commit SHA, got '$base_sha'." >&2
    exit 1
  fi
  if ! git -C "$repo_dir" rev-parse --verify --quiet --end-of-options \
    "${base_sha}^{commit}" >/dev/null; then
    echo "BASE_SHA ($base_sha) does not resolve to a commit in this repository." >&2
    exit 1
  fi
  if ! git -C "$repo_dir" merge-base --is-ancestor "$revision" "$base_sha"; then
    echo "unified-kernel/rust-kernel-revision ($revision) is not an ancestor of base" \
      "($base_sha)." >&2
    echo "Pin a commit already on the target branch; PR-branch commits become unreachable" \
      "after squash-merge." >&2
    exit 1
  fi
fi

echo "Verified unified-kernel/rust-kernel-revision: $revision"
