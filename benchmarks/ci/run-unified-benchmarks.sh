#!/usr/bin/env bash
# Sourced before run-benchmarks.sh switches revisions, so the same runner also
# handles a base revision that predates the Unified Kernel benchmark module.

run_unified_benchmarks() {
  local phase="$1"
  if [[ ! -f unified-kernel/benchmarks/pom.xml ]]; then
    echo "Unified Kernel benchmarks unavailable at $phase revision; skipping."
    return
  fi

  local output="$BENCH_RESULTS_DIR/unified/$phase"
  mkdir -p "$output"
  git rev-parse HEAD > "$output/commit.txt"
  local revision
  revision=$(tr -d '[:space:]' < unified-kernel/rust-kernel-revision)
  [[ "$revision" =~ ^[a-f0-9]{40}$ ]] \
    || { echo "Invalid pinned Rust revision" >&2; return 1; }
  printf '%s\n' "$revision" > "$output/rust-kernel-revision.txt"
  if ! git cat-file -e "${revision}^{commit}" 2>/dev/null; then
    git fetch --no-tags origin "$revision"
  fi

  # Build once with the minimum supported JDK, then measure that same jar on
  # each runtime. No Maven cache is saved from this untrusted PR-code job.
  # issue_comment uses default-branch YAML; hosted images also expose these JDKs.
  : "${BENCH_JAVA17_HOME:=${JAVA_HOME_17_X64:-}}"
  : "${BENCH_JAVA25_HOME:=${JAVA_HOME_25_X64:-}}"
  : "${BENCH_JAVA17_HOME:?JDK 17 is required}"
  : "${BENCH_JAVA25_HOME:?JDK 25 is required}"
  (
    export JAVA_HOME="$BENCH_JAVA17_HOME"
    export PATH="$JAVA_HOME/bin:$PATH"
    if [[ "${SUITE:-all}" == unified && -z "${KERNEL_BENCH_WORKLOAD_DIR:-}" ]]; then
      # Reuse the canonical checksum-verified DAT provisioning without Criterion measurement.
      cargo build --locked -p delta_kernel_benchmarks || exit $?
    fi
    bash unified-kernel/build-native.sh &&
      mvn --batch-mode --no-transfer-progress -f unified-kernel/pom.xml -DskipTests install &&
      mvn --batch-mode --no-transfer-progress -f unified-kernel/benchmarks/pom.xml clean package
  ) > "$output/build.log" 2>&1 || { cat "$output/build.log"; return 1; }

  # Resolve each revision's coordinates so older bases can retain their artifact name.
  local jar
  jar=$(python3 - <<'PYJAR'
from pathlib import Path
import xml.etree.ElementTree as ET

module = Path("unified-kernel/benchmarks")
pom = ET.parse(module / "pom.xml").getroot()
namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
artifact = pom.findtext("m:artifactId", namespaces=namespace)
version = pom.findtext("m:version", namespaces=namespace)
if not artifact or not version:
    raise ValueError("Benchmark POM must declare artifactId and version")
print((module / "target" / f"{artifact}-{version}.jar").resolve())
PYJAR
  )
  # --list is supported by the original suite. Select exact JMH parameters
  # here rather than requiring a newer launcher option on the base revision.
  if ! "$BENCH_JAVA17_HOME/bin/java" -jar "$jar" --list > "$output/cases.txt" 2> "$output/list-error.log"; then
    # Older launchers throw on an empty tag selection. Preserve other discovery failures.
    if grep -q '^Exception in thread "main" java.lang.IllegalArgumentException: No workloads matched$' "$output/list-error.log"; then
      touch "$output/no-matches.txt"
      return
    fi
    cat "$output/list-error.log" >&2
    return 1
  fi
  local selected
  selected=$(python3 - "$FILTER" "$output/cases.txt" <<'PY'
from pathlib import Path
import re
import sys

pattern = re.compile(sys.argv[1])
names = [name for name in Path(sys.argv[2]).read_text().splitlines() if pattern.search(name)]
if any("," in name for name in names):
    raise ValueError("JMH case names containing commas cannot be selected by CI")
print(",".join(names))
PY
  )
  if [[ -z "$selected" ]]; then
    echo "No Unified Kernel workloads matched the selection at $phase revision."
    touch "$output/no-matches.txt"
    return
  fi

  local workloads="${KERNEL_BENCH_WORKLOAD_DIR:-$PWD/benchmarks/workloads/benchmarks}"
  local registry="${KERNEL_BENCH_REGISTRY:-$PWD/benchmarks/bench-registry.json}"
  local tags="${BENCH_TAGS:-}"
  [[ -n "${KERNEL_BENCH_WORKLOAD_DIR:-}" ]] && tags=""
  local fork_args="--add-opens=java.base/java.nio=ALL-UNNAMED"
  fork_args+=" --enable-native-access=ALL-UNNAMED"
  fork_args+=" -Dkernel.bench.workloads=\"$workloads\" -Dkernel.bench.registry=\"$registry\""
  fork_args+=" -Dkernel.bench.tags=\"$tags\""
  local jdk java_home
  for jdk in 17 25; do
    if [[ "$jdk" == 17 ]]; then
      java_home="$BENCH_JAVA17_HOME"
    else
      java_home="$BENCH_JAVA25_HOME"
    fi
    mkdir -p "$output/jdk$jdk"
    printf 'Unified Kernel phase: %s, JDK: %s, commit: %s\n' \
      "$phase" "$jdk" "$(git rev-parse HEAD)"
    JAVA_HOME="$java_home" "$java_home/bin/java" -cp "$jar" org.openjdk.jmh.Main \
      '^delta\.io\.unified\.benchmarks\.KernelBenchmark\.execute$' -p "caseName=$selected" \
      -t 1 -foe true -jvm "$java_home/bin/java" \
      -jvmArgsAppend "$fork_args" \
      -wi 3 -i 5 -w 1s -r 1s -f 2 \
      -rf json -rff "$output/jdk$jdk/jmh.json" \
      2>&1 | tee "$output/jdk$jdk/run.log"
  done
}
