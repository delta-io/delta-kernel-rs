package delta.io.unified.benchmarks;

import delta.io.unified.metrics.KernelMetrics;
import delta.io.unified.metrics.MetricEvent;

import java.util.LinkedHashMap;
import java.util.Map;

/** Collects fork-wide Kernel events for the benchmark's untimed per-operation IO profile. */
final class Metrics {
    private static final Metrics INSTANCE = new Metrics();
    private final Map<String, Long> counts = new LinkedHashMap<>();

    static Metrics install() {
        KernelMetrics.bind(INSTANCE::record);
        return INSTANCE;
    }

    synchronized void reset() {
        counts.clear();
    }

    synchronized Map<String, Long> snapshot() {
        return Map.copyOf(counts);
    }

    private void add(String name, long count) {
        counts.merge(name, count, Long::sum);
    }

    private synchronized void record(MetricEvent event) {
        if (event instanceof MetricEvent.StorageListCompleted e) {
            add("storage.list.calls", 1);
            add("storage.list.files", e.numFiles());
        } else if (event instanceof MetricEvent.StorageReadCompleted e) {
            add("storage.read.calls", 1);
            add("storage.read.files", e.numFiles());
            add("storage.read.bytes", e.bytesRead());
        } else if (event instanceof MetricEvent.JsonReadCompleted e) {
            add("json.calls", 1);
            add("json.files", e.numFiles());
            add("json.bytes", e.bytesRead());
        } else if (event instanceof MetricEvent.ParquetReadCompleted e) {
            add("parquet.calls", 1);
            add("parquet.files", e.numFiles());
            add("parquet.bytes", e.bytesRead());
        } else if (event instanceof MetricEvent.CrcReadSuccess e) {
            add("crc.success", 1);
            add("crc.bytes", e.bytesRead());
        } else if (event instanceof MetricEvent.CrcReadFailure) {
            add("crc.failure", 1);
        } else if (event instanceof MetricEvent.LastCheckpointReadCompleted e) {
            add("lastCheckpoint." + e.outcome(), 1);
        } else if (event instanceof MetricEvent.LogSegmentLoadSuccess e) {
            add("logSegment.loads", 1);
            add("logSegment.commits", e.numCommitFiles());
            add("logSegment.checkpoints", e.numCheckpointFiles());
            add("logSegment.compactions", e.numCompactionFiles());
            if (e.hasCrc()) add("logSegment.crcFiles", 1);
        } else if (event instanceof MetricEvent.ScanMetadataCompleted e) {
            add("scan.adds", e.numAddFilesSeen());
            add("scan.selected", e.numSelectedAddFiles());
            add("scan.filtered", e.numPredicateFiltered());
        }
    }
}
