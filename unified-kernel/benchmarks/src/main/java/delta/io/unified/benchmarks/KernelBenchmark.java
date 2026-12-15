package delta.io.unified.benchmarks;

import delta.io.unified.CloseableIterator;
import delta.io.unified.Scan;
import delta.io.unified.ScanBuilder;
import delta.io.unified.ScanMetadataBatch;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotBuilder;
import delta.io.unified.StatsOptions;
import delta.io.unified.engine.Engine;
import delta.io.unified.expressions.Predicate;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.infra.Blackhole;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Measures one DAT snapshot-construction or metadata-scan workload in a JMH fork.
 *
 * <p>Snapshot cases create and close a snapshot on each invocation. Scan cases reuse the trial's
 * snapshot and predicate, timing scan construction, complete metadata iteration, and cleanup.
 */
@State(Scope.Benchmark)
@Threads(1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class KernelBenchmark {
    /** Full Rust-compatible workload name, supplied by the launcher. */
    @Param({""})
    public String caseName;

    private static Metrics metrics;
    Engine engine;
    Snapshot snapshot;
    private Predicate predicate;
    private Workloads.Case workload;

    /** Creates the engine and prepares read workloads outside the measured operation. */
    @Setup(Level.Trial)
    public void setup() throws Exception {
        if (metrics == null) metrics = Metrics.install();
        workload =
                Workloads.load(
                                Path.of(System.getProperty("kernel.bench.workloads")),
                                Path.of(System.getProperty("kernel.bench.registry")),
                                System.getProperty("kernel.bench.tags", ""))
                        .stream()
                        .filter(c -> c.name().equals(caseName))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Unknown workload: " + caseName));
        engine = Engine.defaultEngine(Map.of());
        try {
            if (workload.read()) {
                snapshot = buildSnapshot();
                if (workload.predicate() != null)
                    predicate = Predicates.parse(workload.predicate(), snapshot.schema());
            }
        } catch (Throwable e) {
            try {
                if (snapshot != null) snapshot.close();
            } catch (Throwable cleanup) {
                e.addSuppressed(cleanup);
            }
            try {
                engine.close();
            } catch (Throwable cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
    }

    /** Times one snapshot or metadata-scan operation, including deterministic resource cleanup. */
    @Benchmark
    public void execute(Blackhole blackhole) {
        executeOnce(blackhole);
    }

    private Snapshot buildSnapshot() {
        try (SnapshotBuilder builder = SnapshotBuilder.forTable(engine, workload.tableUrl())) {
            if (workload.version() != null) builder.atVersion(workload.version());
            return builder.build();
        }
    }

    private void executeOnce(Blackhole blackhole) {
        if (!workload.read()) {
            try (Snapshot current = buildSnapshot()) {
                if (blackhole != null) blackhole.consume(current);
            }
            return;
        }
        try (ScanBuilder builder = snapshot.scanBuilder()) {
            builder.withStats(StatsOptions.allStruct());
            if (predicate != null) builder.withPredicate(predicate);
            try (Scan scan = builder.build();
                    CloseableIterator<ScanMetadataBatch> batches = scan.scanMetadata()) {
                while (batches.hasNext()) {
                    ScanMetadataBatch batch = batches.next();
                    if (blackhole != null) blackhole.consume(batch);
                }
            }
        }
    }

    /** Runs one untimed operation for metrics and releases trial resources. */
    @TearDown(Level.Trial)
    public void tearDown() {
        try {
            if (engine != null && workload != null) {
                metrics.reset();
                executeOnce(null);
                System.out.println("IO profile " + caseName + ": " + metrics.snapshot());
            }
        } finally {
            try {
                if (snapshot != null) snapshot.close();
            } finally {
                if (engine != null) engine.close();
            }
        }
    }
}
