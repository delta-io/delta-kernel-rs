#!/usr/bin/env bash
# Benchmark comparison script for pull requests.
#
# Called by .github/workflows/benchmark.yml (run-benchmark job) after the repo
# has been checked out at the PR's merge commit (refs/pull/<N>/merge -- PR head
# merged into base). Writes the formatted markdown comparison
# to /tmp/bench-comment.md; the companion benchmark-post-comment.yml workflow
# downloads it as an artifact and posts the PR comment in base-branch context.
#
# BENCH_JAVA17_HOME and BENCH_JAVA25_HOME optionally override hosted JAVA_HOME_17_X64
# and JAVA_HOME_25_X64.
#
# Expects the following environment variables:
#
#   BASE_REF   - base branch ref (e.g. "main")
#   HEAD_SHA   - full SHA of the PR head commit
#   RUNNER_TEMP - directory for isolated Criterion output and temporary comparisons
#   COMMENT    - (optional) /bench PR comment body. Unset under the
#                pull_request auto-trigger path; set to the comment
#                body under the issue_comment path.
#   TRIGGER    - (optional) human-readable label for what kicked off the run
#                ("auto-push" or "/bench"). Used in the comment header.
#   BENCH_IGNORE_FAILURE - (optional) "true" when the PR carries the
#                ignore-benchmark-failure label. Passed through to
#                parse_critcmp.py so the comment's verdict line says the
#                regression gate is overridden.

set -euo pipefail
shopt -s extglob
source "$(dirname "${BASH_SOURCE[0]}")/run-unified-benchmarks.sh"

# ---------------------------------------------------------------------------
# 1. Parse the /bench comment
#    Syntax: /bench [--suite <all|rust|unified>] [--tags <csv>] [--filter <regex>] [--archive]
#      --suite   selects all, rust, or unified (automatic PR runs default to rust)
#      --tags    sets BENCH_TAGS (comma-separated tag list); defaults to "base"
#                when the comment is just /bench (or COMMENT is unset, i.e.
#                the auto-trigger path)
#      --filter  Criterion name regex passed as a positional arg to cargo bench
# ---------------------------------------------------------------------------

# Auto-trigger path leaves COMMENT unset; the tag default matches a bare /bench.
COMMENT="${COMMENT:-}"

ARGS="${COMMENT#/bench}"
ARGS="${ARGS##+( )}"

SUITE="all"
[[ "${TRIGGER:-}" == auto-push ]] && SUITE="rust"
TAGS=""
FILTER=""
ARCHIVE_RESULTS=false

if [[ -z "$ARGS" ]]; then
  # Bare /bench with no args: default to the "base" tag
  TAGS="base"
else
  # Normalize: strip /bench prefix, collapse all whitespace (including newlines)
  # to spaces, then strip to a safe allowlist before parsing
  ARGS=$(printf '%s' "$ARGS" | tr '\n\r\t' ' ' | tr -s ' ' | tr -cd 'a-zA-Z0-9,_./|*+?()[]^$ -')
  ARGS="${ARGS## }"   # strip leading space
  ARGS="${ARGS%% }"   # strip trailing space

  read -ra TOKENS <<< "$ARGS"
  i=0
  while [[ $i -lt ${#TOKENS[@]} ]]; do
    case "${TOKENS[$i]}" in
      --suite)  i=$((i + 1)); SUITE="${TOKENS[$i]:-}" ;;
      --tags)   i=$((i + 1)); TAGS="${TOKENS[$i]:-}"   ;;
      --filter) i=$((i + 1)); FILTER="${TOKENS[$i]:-}" ;;
      --archive) ARCHIVE_RESULTS=true ;;
      *)        echo "Unknown token: '${TOKENS[$i]}'" >&2; exit 1 ;;
    esac
    i=$((i + 1))
  done
fi

case "$SUITE" in
  all|rust|unified) ;;
  *) echo "Invalid suite: '$SUITE' (expected all, rust, or unified)" >&2; exit 1 ;;
esac
if [[ "$SUITE" != rust ]]; then
python3 - "$FILTER" <<'PYREGEX'
import re
import sys
re.compile(sys.argv[1])
PYREGEX
fi

echo "Parsed suite:  $SUITE"

# Default: if nothing was parsed, run with BENCH_TAGS=base
if [[ -z "$TAGS" && -z "$FILTER" ]]; then
  TAGS="base"
fi

echo "Parsed tags:   ${TAGS:-<none>}"
echo "Parsed filter: ${FILTER:-<none>}"

[[ -n "$TAGS" ]] && export BENCH_TAGS="$TAGS"

# ---------------------------------------------------------------------------
# 2. Log the runner environment
#    GitHub-hosted runners draw from a heterogeneous pool (varying CPU model,
#    cache size, neighbor load). Logging hardware and load per run gives us the
#    data to attribute run-to-run variance to the machine vs. the code.
# ---------------------------------------------------------------------------
echo "=== Runner environment ==="
lscpu | grep -E '^(Model name|CPU\(s\)|Thread|CPU( max| min)? MHz|L[123][a-z]* cache)' || true
echo "loadavg: $(cat /proc/loadavg)"
echo "mem: $(free -m | awk '/^Mem:/ {print $2 " MB total, " $7 " MB available"}')"
echo "==========================="

# ---------------------------------------------------------------------------
# 3. Benchmark the integration commit (PR head merged into base)
# ---------------------------------------------------------------------------
# HEAD is the merge commit checked out by the workflow; capture it so step 5 can
# restore this tree after the base checkout below.
BENCH_RESULTS_DIR=$(mktemp -d "$RUNNER_TEMP/bench-results.XXXXXX")
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  printf 'results_dir=%s\narchive_results=true\n' "$BENCH_RESULTS_DIR" >> "$GITHUB_OUTPUT"
fi
BENCH_COMPARISON_DIR=$(mktemp -d "$RUNNER_TEMP/bench-comparison.XXXXXX")
# Keep the PR runner's helper available after checking out the base revision.
UNIFIED_BENCH_HELPER="$BENCH_COMPARISON_DIR/unified_benchmarks.py"
cp "$(dirname "${BASH_SOURCE[0]}")/unified_benchmarks.py" "$UNIFIED_BENCH_HELPER"
MERGE_SHA=$(git rev-parse HEAD)
printf 'Benchmark phase: changes, commit: %s\n' "$MERGE_SHA"
if [[ "$SUITE" != unified ]]; then
  (cd benchmarks && CRITERION_HOME="$BENCH_RESULTS_DIR/changes/criterion" \
    cargo bench --locked --bench workload_bench -- --save-baseline changes -- "$FILTER")
else
  echo "Rust suite not selected at changes revision; skipping Criterion."
fi
if [[ "$SUITE" != rust ]]; then
  run_unified_benchmarks changes
else
  echo "Unified suite not selected at changes revision; skipping Java build and measurement."
fi

# ---------------------------------------------------------------------------
# 4. Switch to the base branch and benchmark it
#    Criterion output is outside the checkout, so both measurement trees survive.
# ---------------------------------------------------------------------------
git fetch origin -- "$BASE_REF"
git checkout FETCH_HEAD
printf 'Benchmark phase: base, commit: %s\n' "$(git rev-parse HEAD)"
if [[ "$SUITE" != unified ]]; then
  (cd benchmarks && CRITERION_HOME="$BENCH_RESULTS_DIR/base/criterion" \
    cargo bench --locked --bench workload_bench -- --save-baseline base -- "$FILTER")
else
  echo "Rust suite not selected at base revision; skipping Criterion."
fi
if [[ "$SUITE" != rust ]]; then
  run_unified_benchmarks base
else
  echo "Unified suite not selected at base revision; skipping Java build and measurement."
fi

# ---------------------------------------------------------------------------
# 5. Compare baselines with critcmp and format as a markdown comment
#    (per-tier summary line + collapsed per-benchmark table; see
#    benchmarks/ci/parse_critcmp.py for the format and tier thresholds).
#      - Parses actual duration values (not rank factors) to compute a ratio
# ---------------------------------------------------------------------------
# Step 4 left the working tree on the base branch, so parse_critcmp.py on disk
# is the base version. Restore the merge tree so the comment is formatted by the
# PR's own formatter (a formatter change is then exercised on the PR that
# introduces it). The raw PR-head SHA is not reachable in the shallow merge-ref
# checkout, so restore the merge commit captured in step 3. Only tracked sources
# move; the Criterion output stays in RUNNER_TEMP.
git checkout "$MERGE_SHA"
# Use `critcmp` to compare the Criterion output for `base` and `changes`, so its parser handles the
# output format rather than duplicating that parsing here.
#
# This flag combines regressions from both suites for the workflow gate.
export BENCH_REGRESSION_FILE=/tmp/bench-regression.txt
RUST_COMPARISON=false
if python3 - "$BENCH_RESULTS_DIR" <<'PY'
from pathlib import Path
import sys

root = Path(sys.argv[1])
sys.exit(0 if all(any((root / phase / "criterion").rglob("benchmark.json"))
                 for phase in ("base", "changes")) else 1)
PY
then
  RUST_COMPARISON=true
  critcmp --target-dir "$BENCH_RESULTS_DIR/base" --export base > "$BENCH_COMPARISON_DIR/base.json"
  critcmp --target-dir "$BENCH_RESULTS_DIR/changes" --export changes \
    > "$BENCH_COMPARISON_DIR/changes.json"
  COMPARISON=$(critcmp "$BENCH_COMPARISON_DIR/base.json" "$BENCH_COMPARISON_DIR/changes.json" \
    | python3 benchmarks/ci/parse_critcmp.py)
else
  printf 'false' > "$BENCH_REGRESSION_FILE"
  if [[ "$SUITE" == unified ]]; then
    COMPARISON=$'## Benchmark results\n\nRust suite not selected.'
  else
    COMPARISON=$'## Benchmark results: no Rust comparison\n\nNo matching Rust measurements on one or both revisions.'
  fi
fi

# ---------------------------------------------------------------------------
# 6. Write results to /tmp/bench-comment.md
#    benchmark.yml uploads this as an artifact; benchmark-post-comment.yml
#    downloads it and posts the PR comment in base-branch context.
# ---------------------------------------------------------------------------
SHORT_SHA="${HEAD_SHA:0:7}"
export BENCH_JMH_REGRESSION_FILE="$BENCH_COMPARISON_DIR/jmh-regression.txt"
export BENCH_JMH_COMPARISONS_FILE="$BENCH_COMPARISON_DIR/jmh-comparisons.txt"
python3 benchmarks/ci/parse_jmh.py "$BENCH_RESULTS_DIR/unified" > "$BENCH_COMPARISON_DIR/jmh.md"
if [[ "$(cat "$BENCH_JMH_REGRESSION_FILE")" == true ]]; then
  printf 'true' > "$BENCH_REGRESSION_FILE"
fi
REGRESSED=$(cat "$BENCH_REGRESSION_FILE")
if [[ "$RUST_COMPARISON" == false && "$(cat "$BENCH_JMH_COMPARISONS_FILE")" == 0 ]]; then
  VERDICT="No comparable benchmarks"
else
  VERDICT=$(BENCH_COMBINED_REGRESSED="$REGRESSED" PYTHONPATH=benchmarks/ci python3 -c 'import os; from parse_critcmp import render_verdict; print(render_verdict(os.environ["BENCH_COMBINED_REGRESSED"] == "true", os.environ.get("BENCH_IGNORE_FAILURE") == "true"))')
fi

# Metadata footer shows commit + what fired this run + the active tags/filter +
# when the comment was last refreshed, so a reviewer can tell at a glance which
# configuration produced the displayed numbers (the same comment is reused
# across auto-trigger and /bench runs).
SUMMARY="Suite: \`${SUITE}\` &middot; Commit: \`${SHORT_SHA}\` &middot; Trigger: ${TRIGGER:-auto-push}"
[[ -n "$TAGS" ]]   && SUMMARY+=" &middot; Tags: \`${TAGS}\`"
[[ -n "$FILTER" ]] && SUMMARY+=" &middot; Filter: \`${FILTER}\`"
SUMMARY+=" &middot; Updated: $(TZ=America/Los_Angeles date '+%Y-%m-%d %H:%M %Z')"

# Leading marker is an HTML comment, invisible to readers; the post-comment
# job uses it as a stable identifier for find-and-update so each push reuses
# the same comment instead of stacking new ones.
{
  echo "<!-- delta-kernel-bench-comment -->"
  echo "## Benchmark results: $VERDICT"
  echo
  echo "$COMPARISON" | sed '1s/^## Benchmark results.*/### Rust Kernel (Criterion)/'
  cat "$BENCH_COMPARISON_DIR/jmh.md"
  echo "<sub>${SUMMARY}</sub>"
} > /tmp/bench-comment.md

REGRESSED=$(cat "$BENCH_REGRESSION_FILE")
if [[ "$REGRESSED" == "true" ]]; then
  ARCHIVE_RESULTS=true
fi
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  printf 'archive_results=%s\n' "$ARCHIVE_RESULTS" >> "$GITHUB_OUTPUT"
fi
