package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.bindings.MetricCallbacks;
import delta.io.unified.metrics.CheckpointWriteMode;
import delta.io.unified.metrics.ChecksumWriteResolutionMode;
import delta.io.unified.metrics.LastCheckpointReadOutcome;
import delta.io.unified.metrics.MetricEvent;
import delta.io.unified.metrics.ScanPlanOutcome;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Supplier;
import jnr.ffi.Pointer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Process-wide Delta Kernel metrics binding for native callbacks and Java-originated events. */
public final class KernelMetricsImpl {
    private static final Logger LOGGER = LoggerFactory.getLogger(KernelMetricsImpl.class);
    // Must match ASSERT_LAYOUT(MetricId, 16, 1) in kernel_abi_checks.c; UUID bytes are big-endian.
    private static final int METRIC_ID_BYTES = 16;

    // Retaining every callback is required because FFI callbacks are backed by native closures.
    private static volatile Callbacks callbacks;

    private KernelMetricsImpl() {}

    public static synchronized void bind(Consumer<MetricEvent> consumer) {
        Objects.requireNonNull(consumer, "consumer");
        if (callbacks != null) {
            throw new IllegalStateException("Delta Kernel metric event consumer is already bound");
        }

        Callbacks candidate = createCallbacks(consumer);
        if (!candidate.register()) {
            throw new IllegalStateException("Delta Kernel rejected the metrics callbacks");
        }
        callbacks = candidate;
    }

    /** Reports a Java event without allowing metric failures to affect the completed operation. */
    static void emit(Supplier<MetricEvent> eventSupplier) {
        Callbacks bound = callbacks;
        if (bound != null) consumeSafely(bound.consumer, eventSupplier);
    }

    static Callbacks createCallbacks(Consumer<MetricEvent> consumer) {
        Objects.requireNonNull(consumer, "consumer");
        return new Callbacks(
                consumer,
                (tableType,
                        loadType,
                        durationNs,
                        numCommitFiles,
                        numCheckpointFiles,
                        numCompactionFiles,
                        hasCrc,
                        crcVersionsBehind,
                        operationId,
                        correlationId,
                        correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.LogSegmentLoadSuccess(
                                                tableType(tableType),
                                                logSegmentLoadType(loadType),
                                                durationNs,
                                                numCommitFiles,
                                                numCheckpointFiles,
                                                numCompactionFiles,
                                                hasCrc != 0,
                                                crcVersionsBehind,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (tableType, loadType, durationNs, operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.LogSegmentLoadFailure(
                                                tableType(tableType),
                                                logSegmentLoadType(loadType),
                                                durationNs,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (tableType,
                        loadType,
                        source,
                        durationNs,
                        operationId,
                        correlationId,
                        correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.ProtocolMetadataLoadSuccess(
                                                tableType(tableType),
                                                logSegmentLoadType(loadType),
                                                protocolMetadataSource(source),
                                                durationNs,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (tableType, loadType, durationNs, operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.ProtocolMetadataLoadFailure(
                                                tableType(tableType),
                                                logSegmentLoadType(loadType),
                                                durationNs,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (tableType,
                        loadType,
                        durationNs,
                        version,
                        operationId,
                        correlationId,
                        correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.SnapshotBuildSuccess(
                                                tableType(tableType),
                                                snapshotLoadType(loadType),
                                                durationNs,
                                                version,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (tableType, loadType, durationNs, operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.SnapshotBuildFailure(
                                                tableType(tableType),
                                                snapshotLoadType(loadType),
                                                durationNs,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (tableType, numAddFiles, numRemoveFiles, numDvUpdates, addFilesBytes,
                                removeFilesBytes, prepareDurationNs, committerDurationNs,
                                totalDurationNs) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.TransactionCommitSuccess(
                                        tableType(tableType),
                                        numAddFiles,
                                        numRemoveFiles,
                                        numDvUpdates,
                                        addFilesBytes,
                                        removeFilesBytes,
                                        prepareDurationNs,
                                        committerDurationNs,
                                        totalDurationNs)),
                (tableType, reason) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.TransactionCommitFailure(
                                        tableType(tableType), commitFailureReason(reason))),
                (fromCache, numDomainsReturned, durationNs, operationId,
                        correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.DomainMetadataLoadSuccess(
                                        fromCache != 0, numDomainsReturned, durationNs,
                                        copyOperationId(operationId),
                                        copyCorrelationId(correlationId, correlationIdLen))),
                (operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.DomainMetadataLoadFailure(
                                        copyOperationId(operationId),
                                        copyCorrelationId(correlationId, correlationIdLen))),
                (fromCache, found, durationNs) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.SetTransactionLoadSuccess(
                                        fromCache != 0, found != 0, durationNs)),
                () ->
                        consumeSafely(
                                consumer,
                                MetricEvent.SetTransactionLoadFailure::new),
                (bytesRead, durationNs, operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.CrcReadSuccess(
                                        bytesRead, durationNs, copyOperationId(operationId),
                                        copyCorrelationId(correlationId, correlationIdLen))),
                (operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.CrcReadFailure(
                                        copyOperationId(operationId),
                                        copyCorrelationId(correlationId, correlationIdLen))),
                (numFiles, bytesRead) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.JsonReadCompleted(numFiles, bytesRead)),
                (numFiles, bytesRead) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.ParquetReadCompleted(
                                                numFiles, bytesRead)),
                (tableType,
                        scanType,
                        durationNs,
                        numAddFilesSeen,
                        numAddFilesSeenFromDeltaFiles,
                        numSelectedAddFiles,
                        selectedAddFilesBytes,
                        numRemoveFilesSeenFromDeltaFiles,
                        numNonFileActions,
                        numPredicateFiltered,
                        peakHashSetSize,
                        dedupVisitorTimeNs,
                        actionTransformTimeNs,
                        predicateEvalTimeNs,
                        operationId,
                        correlationId,
                        correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.ScanMetadataCompleted(
                                                tableType(tableType),
                                                scanType(scanType),
                                                durationNs,
                                                numAddFilesSeen,
                                                numAddFilesSeenFromDeltaFiles,
                                                numSelectedAddFiles,
                                                selectedAddFilesBytes,
                                                numRemoveFilesSeenFromDeltaFiles,
                                                numNonFileActions,
                                                numPredicateFiltered,
                                                peakHashSetSize,
                                                dedupVisitorTimeNs,
                                                actionTransformTimeNs,
                                                predicateEvalTimeNs,
                                                copyOperationId(operationId),
                                                copyCorrelationId(
                                                        correlationId, correlationIdLen))),
                (durationNs, numFiles) ->
                        consumeSafely(
                                consumer,
                                () ->
                                        new MetricEvent.StorageListCompleted(
                                                durationNs, numFiles)),
                (durationNs, numFiles, bytesRead) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.StorageReadCompleted(
                                        durationNs, numFiles, bytesRead)),
                durationNs ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.StorageCopyCompleted(durationNs)),
                (outcome, mode, bytesWritten, numAddFiles, numRemoveFiles, numActions,
                        numSidecars, durationNs) ->
                        consumeSafely(consumer, () -> new MetricEvent.CheckpointWriteSuccess(
                                checkpointOutcome(outcome,
                                    new MetricEvent.CheckpointWriteStats(bytesWritten, numAddFiles,
                                        numRemoveFiles, numActions, numSidecars)),
                                    CheckpointWriteMode.fromDiscriminant(mode), durationNs)),
                (mode, durationNs) ->
                        consumeSafely(consumer, () -> new MetricEvent.CheckpointWriteFailure(
                                    CheckpointWriteMode.fromDiscriminant(mode), durationNs)),
                (outcome, resolutionMode, bytesWritten, durationNs) ->
                        consumeSafely(consumer, () -> new MetricEvent.ChecksumWriteSuccess(
                                    checksumOutcome(outcome, bytesWritten),
                                    ChecksumWriteResolutionMode.fromDiscriminant(resolutionMode),
                                    durationNs)),
                (resolutionMode, durationNs) ->
                        consumeSafely(consumer, () -> new MetricEvent.ChecksumWriteFailure(
                                    ChecksumWriteResolutionMode.fromDiscriminant(resolutionMode),
                                    durationNs)),
                (outcome, durationNs, operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.LastCheckpointReadCompleted(
                                        LastCheckpointReadOutcome.fromDiscriminant(outcome),
                                        durationNs, copyOperationId(operationId),
                                        copyCorrelationId(correlationId, correlationIdLen))),
                (outcome, durationNs, numPlanNodes, totalJsonBytes, totalParquetBytes,
                        operationId, correlationId, correlationIdLen) ->
                        consumeSafely(
                                consumer,
                                () -> new MetricEvent.ScanPlanGenerationCompleted(
                                        ScanPlanOutcome.fromDiscriminant(outcome),
                                        durationNs, numPlanNodes,
                                        totalJsonBytes, totalParquetBytes,
                                        copyOperationId(operationId),
                                        copyCorrelationId(correlationId, correlationIdLen))));
    }

    private static UUID copyOperationId(Pointer pointer) {
        Objects.requireNonNull(pointer, "operationId");
        byte[] bytes = new byte[METRIC_ID_BYTES];
        pointer.get(0, bytes, 0, bytes.length);
        ByteBuffer value = ByteBuffer.wrap(bytes);
        return new UUID(value.getLong(), value.getLong());
    }

    private static Optional<String> copyCorrelationId(Pointer pointer, long length) {
        // Native None is (dangling, 0); Some("") also has length 0 and is treated as absent.
        if (length == 0) return Optional.empty();
        Objects.requireNonNull(pointer, "correlationId");
        return Optional.of(FfiStrings.readUtf8(pointer, length));
    }

    private static void consumeSafely(
            Consumer<MetricEvent> consumer,
            Supplier<MetricEvent> eventSupplier) {
        try {
            MetricEvent event = eventSupplier.get();
            consumer.accept(event);
        } catch (Throwable error) {
            // Metrics must neither unwind through native frames nor fail completed Java operations.
            try {
                LOGGER.warn("Failed to consume Delta Kernel metric event", error);
            } catch (Throwable ignored) {
                // A failing logger must preserve the same best-effort reporting contract.
            }
        }
    }

    static MetricEvent.TableType tableType(int value) {
        switch (value) {
            case 0:
                return MetricEvent.TableType.PATH_BASED;
            case 1:
                return MetricEvent.TableType.CATALOG_MANAGED;
            default:
                throw unknownEnum("TableType", value);
        }
    }

    static MetricEvent.LogSegmentLoadType logSegmentLoadType(int value) {
        switch (value) {
            case 0:
                return MetricEvent.LogSegmentLoadType.FULL;
            case 1:
                return MetricEvent.LogSegmentLoadType.INCREMENTAL;
            case 2:
                return MetricEvent.LogSegmentLoadType.UNKNOWN;
            default:
                throw unknownEnum("LogSegmentLoadType", value);
        }
    }

    static MetricEvent.SnapshotLoadType snapshotLoadType(int value) {
        switch (value) {
            case 0:
                return MetricEvent.SnapshotLoadType.FULL;
            case 1:
                return MetricEvent.SnapshotLoadType.INCREMENTAL;
            case 2:
                return MetricEvent.SnapshotLoadType.SNAPSHOT_HINT;
            case 3:
                return MetricEvent.SnapshotLoadType.UNKNOWN;
            default:
                throw unknownEnum("SnapshotLoadType", value);
        }
    }

    static MetricEvent.ProtocolMetadataSource protocolMetadataSource(int value) {
        switch (value) {
            case 0:
                return MetricEvent.ProtocolMetadataSource.CRC_AT_TARGET;
            case 1:
                return MetricEvent.ProtocolMetadataSource.CRC_ADVANCED_BY_REPLAY;
            case 2:
                return MetricEvent.ProtocolMetadataSource.CRC_SEEDED_PM_ONLY_REPLAY;
            case 3:
                return MetricEvent.ProtocolMetadataSource.FULL_REPLAY;
            case 4:
                return MetricEvent.ProtocolMetadataSource.UNKNOWN;
            default:
                throw unknownEnum("ProtocolMetadataSource", value);
        }
    }

    static MetricEvent.CommitFailureReason commitFailureReason(int value) {
        switch (value) {
            case 0:
                return MetricEvent.CommitFailureReason.CONFLICT;
            case 1:
                return MetricEvent.CommitFailureReason.RETRYABLE_IO;
            case 2:
                return MetricEvent.CommitFailureReason.ERROR;
            default:
                throw unknownEnum("CommitFailureReason", value);
        }
    }

    static MetricEvent.ScanType scanType(int value) {
        switch (value) {
            case 0:
                return MetricEvent.ScanType.SEQUENTIAL;
            case 1:
                return MetricEvent.ScanType.PARALLEL;
            case 2:
                return MetricEvent.ScanType.FULL;
            default:
                throw unknownEnum("ScanType", value);
        }
    }

    private static MetricEvent.CheckpointWriteOutcome checkpointOutcome(
            int outcome, MetricEvent.CheckpointWriteStats stats) {
        return switch (outcome) {
            case 0 -> new MetricEvent.CheckpointWriteOutcome.Written(stats);
            case 1 -> new MetricEvent.CheckpointWriteOutcome.AlreadyExists();
            default -> throw unknownEnum("CheckpointWriteOutcome", outcome);
        };
    }

    private static MetricEvent.ChecksumWriteOutcome checksumOutcome(int outcome, long bytes) {
        return switch (outcome) {
            case 0 -> new MetricEvent.ChecksumWriteOutcome.Written(bytes);
            case 1 -> new MetricEvent.ChecksumWriteOutcome.AlreadyExists();
            default -> throw unknownEnum("ChecksumWriteOutcome", outcome);
        };
    }

    private static IllegalArgumentException unknownEnum(String type, int value) {
        return new IllegalArgumentException("Unknown Delta Kernel " + type + " value: " + value);
    }

    static final class Callbacks {
        final Consumer<MetricEvent> consumer;
        final MetricCallbacks.LogSegmentLoadSuccess logSegmentLoadSuccess;
        final MetricCallbacks.LogSegmentLoadFailure logSegmentLoadFailure;
        final MetricCallbacks.ProtocolMetadataLoadSuccess protocolMetadataLoadSuccess;
        final MetricCallbacks.ProtocolMetadataLoadFailure protocolMetadataLoadFailure;
        final MetricCallbacks.SnapshotBuildSuccess snapshotBuildSuccess;
        final MetricCallbacks.SnapshotBuildFailure snapshotBuildFailure;
        final MetricCallbacks.TransactionCommitSuccess transactionCommitSuccess;
        final MetricCallbacks.TransactionCommitFailure transactionCommitFailure;
        final MetricCallbacks.DomainMetadataLoadSuccess domainMetadataLoadSuccess;
        final MetricCallbacks.DomainMetadataLoadFailure domainMetadataLoadFailure;
        final MetricCallbacks.SetTransactionLoadSuccess setTransactionLoadSuccess;
        final MetricCallbacks.SetTransactionLoadFailure setTransactionLoadFailure;
        final MetricCallbacks.CrcReadSuccess crcReadSuccess;
        final MetricCallbacks.CrcReadFailure crcReadFailure;
        final MetricCallbacks.JsonReadCompleted jsonReadCompleted;
        final MetricCallbacks.ParquetReadCompleted parquetReadCompleted;
        final MetricCallbacks.ScanMetadataCompleted scanMetadataCompleted;
        final MetricCallbacks.StorageListCompleted storageListCompleted;
        final MetricCallbacks.StorageReadCompleted storageReadCompleted;
        final MetricCallbacks.StorageCopyCompleted storageCopyCompleted;
        final MetricCallbacks.CheckpointWriteSuccess checkpointWriteSuccess;
        final MetricCallbacks.CheckpointWriteFailure checkpointWriteFailure;
        final MetricCallbacks.ChecksumWriteSuccess checksumWriteSuccess;
        final MetricCallbacks.ChecksumWriteFailure checksumWriteFailure;
        final MetricCallbacks.LastCheckpointReadCompleted lastCheckpointReadCompleted;
        final MetricCallbacks.ScanPlanGenerationCompleted scanPlanGenerationCompleted;


        Callbacks(
                Consumer<MetricEvent> consumer,
                MetricCallbacks.LogSegmentLoadSuccess logSegmentLoadSuccess,
                MetricCallbacks.LogSegmentLoadFailure logSegmentLoadFailure,
                MetricCallbacks.ProtocolMetadataLoadSuccess protocolMetadataLoadSuccess,
                MetricCallbacks.ProtocolMetadataLoadFailure protocolMetadataLoadFailure,
                MetricCallbacks.SnapshotBuildSuccess snapshotBuildSuccess,
                MetricCallbacks.SnapshotBuildFailure snapshotBuildFailure,
                MetricCallbacks.TransactionCommitSuccess transactionCommitSuccess,
                MetricCallbacks.TransactionCommitFailure transactionCommitFailure,
                MetricCallbacks.DomainMetadataLoadSuccess domainMetadataLoadSuccess,
                MetricCallbacks.DomainMetadataLoadFailure domainMetadataLoadFailure,
                MetricCallbacks.SetTransactionLoadSuccess setTransactionLoadSuccess,
                MetricCallbacks.SetTransactionLoadFailure setTransactionLoadFailure,
                MetricCallbacks.CrcReadSuccess crcReadSuccess,
                MetricCallbacks.CrcReadFailure crcReadFailure,
                MetricCallbacks.JsonReadCompleted jsonReadCompleted,
                MetricCallbacks.ParquetReadCompleted parquetReadCompleted,
                MetricCallbacks.ScanMetadataCompleted scanMetadataCompleted,
                MetricCallbacks.StorageListCompleted storageListCompleted,
                MetricCallbacks.StorageReadCompleted storageReadCompleted,
                MetricCallbacks.StorageCopyCompleted storageCopyCompleted,
                MetricCallbacks.CheckpointWriteSuccess checkpointWriteSuccess,
                MetricCallbacks.CheckpointWriteFailure checkpointWriteFailure,
                MetricCallbacks.ChecksumWriteSuccess checksumWriteSuccess,
                MetricCallbacks.ChecksumWriteFailure checksumWriteFailure,
                MetricCallbacks.LastCheckpointReadCompleted lastCheckpointReadCompleted,
                MetricCallbacks.ScanPlanGenerationCompleted scanPlanGenerationCompleted) {
            this.consumer = consumer;
            this.logSegmentLoadSuccess = logSegmentLoadSuccess;
            this.logSegmentLoadFailure = logSegmentLoadFailure;
            this.protocolMetadataLoadSuccess = protocolMetadataLoadSuccess;
            this.protocolMetadataLoadFailure = protocolMetadataLoadFailure;
            this.snapshotBuildSuccess = snapshotBuildSuccess;
            this.snapshotBuildFailure = snapshotBuildFailure;
            this.transactionCommitSuccess = transactionCommitSuccess;
            this.transactionCommitFailure = transactionCommitFailure;
            this.domainMetadataLoadSuccess = domainMetadataLoadSuccess;
            this.domainMetadataLoadFailure = domainMetadataLoadFailure;
            this.setTransactionLoadSuccess = setTransactionLoadSuccess;
            this.setTransactionLoadFailure = setTransactionLoadFailure;
            this.crcReadSuccess = crcReadSuccess;
            this.crcReadFailure = crcReadFailure;
            this.jsonReadCompleted = jsonReadCompleted;
            this.parquetReadCompleted = parquetReadCompleted;
            this.scanMetadataCompleted = scanMetadataCompleted;
            this.storageListCompleted = storageListCompleted;
            this.storageReadCompleted = storageReadCompleted;
            this.storageCopyCompleted = storageCopyCompleted;
            this.checkpointWriteSuccess = checkpointWriteSuccess;
            this.checkpointWriteFailure = checkpointWriteFailure;
            this.checksumWriteSuccess = checksumWriteSuccess;
            this.checksumWriteFailure = checksumWriteFailure;
            this.lastCheckpointReadCompleted = lastCheckpointReadCompleted;
            this.scanPlanGenerationCompleted = scanPlanGenerationCompleted;

        }

        boolean register() {
            return FfiRuntime.lib().kernel_enable_metrics_reporting(
                    logSegmentLoadSuccess,
                    logSegmentLoadFailure,
                    protocolMetadataLoadSuccess,
                    protocolMetadataLoadFailure,
                    snapshotBuildSuccess,
                    snapshotBuildFailure,
                    transactionCommitSuccess,
                    transactionCommitFailure,
                    domainMetadataLoadSuccess,
                    domainMetadataLoadFailure,
                    setTransactionLoadSuccess,
                    setTransactionLoadFailure,
                    crcReadSuccess,
                    crcReadFailure,
                    jsonReadCompleted,
                    parquetReadCompleted,
                    scanMetadataCompleted,
                    storageListCompleted,
                    storageReadCompleted,
                    storageCopyCompleted,
                    checkpointWriteSuccess,
                    checkpointWriteFailure,
                    checksumWriteSuccess,
                    checksumWriteFailure,
                    lastCheckpointReadCompleted,
                    scanPlanGenerationCompleted);
        }
    }
}
