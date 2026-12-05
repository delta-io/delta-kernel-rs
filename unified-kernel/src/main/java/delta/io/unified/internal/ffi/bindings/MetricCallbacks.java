package delta.io.unified.internal.ffi.bindings;

import jnr.ffi.Pointer;
import jnr.ffi.annotations.Delegate;

/** Flattened metric callbacks; pointer arguments are borrowed until return. */
public final class MetricCallbacks {
    private MetricCallbacks() {}

    /** Scalar callback for the corresponding kernel metric event. */
    @FunctionalInterface
    public interface CheckpointWriteSuccess {
        @Delegate
        void call(int outcome, int mode, long bytesWritten, long numAddFiles, long numRemoveFiles,
            long numActions, long numSidecars, long durationNs);
    }

    /** Scalar callback for the corresponding kernel metric event. */
    @FunctionalInterface
    public interface CheckpointWriteFailure {
        @Delegate
        void call(int mode, long durationNs);
    }

    /** Scalar callback for the corresponding kernel metric event. */
    @FunctionalInterface
    public interface ChecksumWriteSuccess {
        @Delegate
        void call(int outcome, int resolutionMode, long bytesWritten, long durationNs);
    }

    /** Scalar callback for the corresponding kernel metric event. */
    @FunctionalInterface
    public interface ChecksumWriteFailure {
        @Delegate
        void call(int resolutionMode, long durationNs);
    }

    /** Scalar callback for the corresponding kernel metric event. */
    @FunctionalInterface
    public interface LastCheckpointReadCompleted {
        @Delegate
        void call(int outcome, long durationNs, Pointer operationId, Pointer correlationId,
            long correlationIdLen);
    }

    @FunctionalInterface
    public interface LogSegmentLoadSuccess {
        @Delegate
        void call(
                int tableType,
                int loadType,
                long durationNs,
                long numCommitFiles,
                long numCheckpointFiles,
                long numCompactionFiles,
                int hasCrc,
                long crcVersionsBehind,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface LogSegmentLoadFailure {
        @Delegate
        void call(
                int tableType,
                int loadType,
                long durationNs,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface ProtocolMetadataLoadSuccess {
        @Delegate
        void call(
                int tableType,
                int loadType,
                int source,
                long durationNs,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface ProtocolMetadataLoadFailure {
        @Delegate
        void call(
                int tableType,
                int loadType,
                long durationNs,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface SnapshotBuildSuccess {
        @Delegate
        void call(
                int tableType,
                int loadType,
                long durationNs,
                long version,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface SnapshotBuildFailure {
        @Delegate
        void call(
                int tableType,
                int loadType,
                long durationNs,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface TransactionCommitSuccess {
        @Delegate
        void call(
                int tableType,
                long numAddFiles,
                long numRemoveFiles,
                long numDvUpdates,
                long addFilesBytes,
                long removeFilesBytes,
                long prepareDurationNs,
                long committerDurationNs,
                long totalDurationNs);
    }

    @FunctionalInterface
    public interface TransactionCommitFailure {
        @Delegate
        void call(int tableType, int reason);
    }

    @FunctionalInterface
    public interface DomainMetadataLoadSuccess {
        @Delegate
        void call(int fromCache, long numDomainsReturned, long durationNs, Pointer operationId,
            Pointer correlationId, long correlationIdLen);
    }

    @FunctionalInterface
    public interface DomainMetadataLoadFailure {
        @Delegate
        void call(Pointer operationId, Pointer correlationId, long correlationIdLen);
    }

    @FunctionalInterface
    public interface SetTransactionLoadSuccess {
        @Delegate
        void call(int fromCache, int found, long durationNs);
    }

    @FunctionalInterface
    public interface SetTransactionLoadFailure {
        @Delegate
        void call();
    }

    @FunctionalInterface
    public interface CrcReadSuccess {
        @Delegate
        void call(long bytesRead, long durationNs, Pointer operationId, Pointer correlationId,
            long correlationIdLen);
    }

    @FunctionalInterface
    public interface CrcReadFailure {
        @Delegate
        void call(Pointer operationId, Pointer correlationId, long correlationIdLen);
    }

    @FunctionalInterface
    public interface JsonReadCompleted {
        @Delegate
        void call(long numFiles, long bytesRead);
    }

    @FunctionalInterface
    public interface ParquetReadCompleted {
        @Delegate
        void call(long numFiles, long bytesRead);
    }

    @FunctionalInterface
    public interface ScanMetadataCompleted {
        @Delegate
        void call(
                int tableType,
                int scanType,
                long durationNs,
                long numAddFilesSeen,
                long numAddFilesSeenFromDeltaFiles,
                long numSelectedAddFiles,
                long selectedAddFilesBytes,
                long numRemoveFilesSeenFromDeltaFiles,
                long numNonFileActions,
                long numPredicateFiltered,
                long peakHashSetSize,
                long dedupVisitorTimeNs,
                long actionTransformTimeNs,
                long predicateEvalTimeNs,
                Pointer operationId,
                Pointer correlationId,
                long correlationIdLen);
    }

    @FunctionalInterface
    public interface StorageListCompleted {
        @Delegate
        void call(long durationNs, long numFiles);
    }

    @FunctionalInterface
    public interface StorageReadCompleted {
        @Delegate
        void call(long durationNs, long numFiles, long bytesRead);
    }

    @FunctionalInterface
    public interface StorageCopyCompleted {
        @Delegate
        void call(long durationNs);
    }

    /** Borrowed identity and scalar measurements from a declarative scan-plan report. */
    @FunctionalInterface
    public interface ScanPlanGenerationCompleted {
        @Delegate
        void call(int outcome, long durationNs, long numPlanNodes, long totalJsonBytes,
            long totalParquetBytes, Pointer operationId, Pointer correlationId,
            long correlationIdLen);
    }
}
