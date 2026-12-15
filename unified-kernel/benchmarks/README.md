# Unified Kernel workload benchmarks

This JMH suite measures the same local snapshot construction and serial metadata scan
workloads as the Rust Criterion suite in [`../../benchmarks`](../../benchmarks/README.md).
Run these commands from the repository root with JDK 17 or 25, Maven, and the Rust/C build
prerequisites described in the [Unified Kernel build instructions](../README.md#build-and-test):

```bash
export JAVA_HOME=/path/to/jdk-17 # or /path/to/jdk-25
(cd unified-kernel && ./build-native.sh && mvn -DskipTests install)
(cd unified-kernel/benchmarks && mvn clean package)
cargo build -p delta_kernel_benchmarks
"$JAVA_HOME/bin/java" -jar unified-kernel/benchmarks/target/delta-unified-kernel-benchmarks-0.0.1-SNAPSHOT.jar --list
"$JAVA_HOME/bin/java" -jar unified-kernel/benchmarks/target/delta-unified-kernel-benchmarks-0.0.1-SNAPSHOT.jar \
  --filter readMetadata -rf json -rff unified-results-jdk17.json
```

Format this module's POM with `mvn -f unified-kernel/benchmarks/pom.xml sortpom:sort`.
Maven verifies the POM format during `validate`, so the regular build also checks formatting.

For a JDK 25 run, set `JAVA_HOME` to the JDK 25 installation and use a separate output
file such as `unified-results-jdk25.json`. The launcher uses its own Java executable for JMH
forks and supplies the module opening and native-access flags they need. JMH records the fork's
JVM path and version in the JSON results. Both modules target Java 17 bytecode, so a jar built
with JDK 25 can also run with JDK 17.

The Cargo build downloads and verifies the same pinned DAT archive used by the Rust suite.
Set `KERNEL_BENCH_WORKLOAD_DIR` to an existing extracted `benchmarks` directory to use
other local workloads, and `KERNEL_BENCH_REGISTRY` to override the registry path. Set
`BENCH_TAGS` to a comma-separated list of table tags to select the union of matching tables.
As in the Rust suite, setting `KERNEL_BENCH_WORKLOAD_DIR` disables tag filtering.
`--list` prints case names, and `--filter` selects names containing its argument. Remaining
arguments are passed to JMH; use `-wi`, `-i`, `-w`, `-r`, and `-f` to control warmup,
measurement, and forks. Use `-rf json -rff FILE` to save results. Runs require at least one fork
and use one benchmark thread.
For a quick smoke run, use `-wi 0 -i 1 -r 1s -f 1`.

Each trial creates one default engine. Snapshot cases time fresh snapshot construction and
closure, including optional exact-version selection. Read cases prepare a snapshot and predicate
once per trial, then time scan construction, complete metadata iteration, and cleanup with
`StatsOptions.allStruct()`. Arrow wrapping, Java/FFI calls, and deterministic cleanup are part
of Java timings. JMH and Criterion have different measurement machinery and output formats. The Java library
uses the Rust revision pinned by Unified Kernel, which can differ from the Rust benchmark's
checkout; record both revisions when comparing runs.
Metrics are active during measurement; after each trial the suite clears counters, runs one
untimed operation, and prints its IO profile. Read profiles exclude snapshot setup.

The shipped workload predicates use integer column comparisons with `<` and `=`. These are
converted using the snapshot schema. Unsupported SQL, timestamp travel, projections, registry
configurations other than serial, and non-local tables fail explicitly. Cloud and Unity Catalog
workloads are outside this suite's local scope.

## PR benchmarks

The existing `/bench [--suite all|rust|unified] [--tags ...] [--filter ...] [--archive]` command also runs this
suite on JDK 17 and 25 when `--suite all` (the manual-command default) or `--suite unified` is selected. The same integration/base commits and tag selection are used
for Rust and Java; CI applies `--filter` as a regex to full workload names before
passing exact case parameters to JMH. Automatic non-draft PR runs select Rust only.

CI builds the native library at each revision's pin, builds one Java 17-compatible
jar, and runs it on both JDKs with two forks, three one-second warmup iterations,
and five one-second measurement iterations. The PR comment contains separate JDK
tables. Each JDK comparison participates in the same 1.15x regression gate as Rust.
The `ignore-benchmark-failure` label overrides either suite's regression. A base that predates the Java suite is shown as
unavailable, and an empty Java selection skips measurement explicitly.

The `unified-bench-results` artifact is uploaded for every run that produces Java
output, including partial failures, and retained for seven days. Its `base/` and
`changes/` trees contain per-JDK JMH JSON and logs (including untimed I/O profiles),
build logs, and the measured source/native revisions. A regression in either suite forces
the `bench-results` archive, which includes `unified/` when present. GitHub serves
comment-triggered workflow YAML from the default branch.
