package delta.io.unified.internal.ffi;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import delta.io.unified.metrics.MetricEvent;
import delta.io.unified.metrics.ScanPlanOutcome;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("native-only")
class KernelMetricsImplTest {
    private static final Pointer OPERATION_ID =
            Memory.allocateDirect(Runtime.getSystemRuntime(), 16);

    @Test
    void nativeCallbacksCreateEveryNativeMetricEventVariant() {
        List<MetricEvent> events = new ArrayList<>();
        KernelMetricsImpl.Callbacks callbacks = KernelMetricsImpl.createCallbacks(events::add);

        callbacks.logSegmentLoadSuccess.call(0, 0, 1, 2, 3, 4, 1, 5, OPERATION_ID, null, 0);
        callbacks.logSegmentLoadFailure.call(0, 0, 1, OPERATION_ID, null, 0);
        callbacks.protocolMetadataLoadSuccess.call(0, 0, 0, 1, OPERATION_ID, null, 0);
        callbacks.protocolMetadataLoadFailure.call(0, 0, 1, OPERATION_ID, null, 0);
        callbacks.snapshotBuildSuccess.call(0, 0, 1, 42, OPERATION_ID, null, 0);
        callbacks.snapshotBuildFailure.call(0, 0, 1, OPERATION_ID, null, 0);
        callbacks.transactionCommitSuccess.call(0, 1, 2, 3, 4, 5, 6, 7, 8);
        callbacks.transactionCommitFailure.call(0, 0);
        callbacks.domainMetadataLoadSuccess.call(1, 2, 3, OPERATION_ID, null, 0);
        callbacks.domainMetadataLoadFailure.call(OPERATION_ID, null, 0);
        callbacks.setTransactionLoadSuccess.call(1, 1, 2);
        callbacks.setTransactionLoadFailure.call();
        callbacks.crcReadSuccess.call(1, 2, OPERATION_ID, null, 0);
        callbacks.crcReadFailure.call(OPERATION_ID, null, 0);
        callbacks.jsonReadCompleted.call(1, 2);
        callbacks.parquetReadCompleted.call(1, 2);
        callbacks.scanMetadataCompleted.call(
                0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 13, 11, OPERATION_ID, null, 0);
        callbacks.storageListCompleted.call(1, 2);
        callbacks.storageReadCompleted.call(1, 2, 3);
        callbacks.storageCopyCompleted.call(1);
        callbacks.checkpointWriteSuccess.call(0, 1, 1, 2, 3, 4, 5, 6);
        callbacks.checkpointWriteFailure.call(0, 1);
        callbacks.checksumWriteSuccess.call(0, 1, 2, 3);
        callbacks.checksumWriteFailure.call(0, 1);
        callbacks.lastCheckpointReadCompleted.call(0, 1, OPERATION_ID, null, 0);
        callbacks.scanPlanGenerationCompleted.call(0, 1, 2, 3, 4, OPERATION_ID, null, 0);

        List<Class<? extends MetricEvent>> expected =
                List.of(
                        MetricEvent.LogSegmentLoadSuccess.class,
                        MetricEvent.LogSegmentLoadFailure.class,
                        MetricEvent.ProtocolMetadataLoadSuccess.class,
                        MetricEvent.ProtocolMetadataLoadFailure.class,
                        MetricEvent.SnapshotBuildSuccess.class,
                        MetricEvent.SnapshotBuildFailure.class,
                        MetricEvent.TransactionCommitSuccess.class,
                        MetricEvent.TransactionCommitFailure.class,
                        MetricEvent.DomainMetadataLoadSuccess.class,
                        MetricEvent.DomainMetadataLoadFailure.class,
                        MetricEvent.SetTransactionLoadSuccess.class,
                        MetricEvent.SetTransactionLoadFailure.class,
                        MetricEvent.CrcReadSuccess.class,
                        MetricEvent.CrcReadFailure.class,
                        MetricEvent.JsonReadCompleted.class,
                        MetricEvent.ParquetReadCompleted.class,
                        MetricEvent.ScanMetadataCompleted.class,
                        MetricEvent.StorageListCompleted.class,
                        MetricEvent.StorageReadCompleted.class,
                        MetricEvent.StorageCopyCompleted.class,
                        MetricEvent.CheckpointWriteSuccess.class,
                        MetricEvent.CheckpointWriteFailure.class,
                        MetricEvent.ChecksumWriteSuccess.class,
                        MetricEvent.ChecksumWriteFailure.class,
                        MetricEvent.LastCheckpointReadCompleted.class,
                        MetricEvent.ScanPlanGenerationCompleted.class);
        assertEquals(expected.size(), events.size());
        assertEquals(
                Set.copyOf(expected),
                Arrays.stream(MetricEvent.class.getPermittedSubclasses())
                        .filter(type -> type != MetricEvent.WrapperEvent.class)
                        .collect(Collectors.toSet()));
        for (int index = 0; index < expected.size(); index++) {
            assertInstanceOf(expected.get(index), events.get(index));
        }
    }

    @Test
    void snapshotFailuresPreserveUnsignedDurations() {
        for (long duration : new long[] {0, 53, -1L}) {
            List<MetricEvent> events = new ArrayList<>();
            var callbacks = KernelMetricsImpl.createCallbacks(events::add);
            callbacks.logSegmentLoadFailure.call(1, 1, duration, OPERATION_ID, null, 0);
            callbacks.protocolMetadataLoadFailure.call(1, 1, duration, OPERATION_ID, null, 0);
            callbacks.snapshotBuildFailure.call(1, 1, duration, OPERATION_ID, null, 0);
            assertEquals(new MetricEvent.LogSegmentLoadFailure(
                MetricEvent.TableType.CATALOG_MANAGED,
                MetricEvent.LogSegmentLoadType.INCREMENTAL, duration,
                new UUID(0, 0), Optional.empty()), events.get(0));
            assertEquals(new MetricEvent.ProtocolMetadataLoadFailure(
                MetricEvent.TableType.CATALOG_MANAGED,
                MetricEvent.LogSegmentLoadType.INCREMENTAL, duration,
                new UUID(0, 0), Optional.empty()), events.get(1));
            assertEquals(new MetricEvent.SnapshotBuildFailure(
                MetricEvent.TableType.CATALOG_MANAGED,
                MetricEvent.SnapshotLoadType.INCREMENTAL, duration,
                new UUID(0, 0), Optional.empty()), events.get(2));
        }
    }

    @Test
    void checkpointReadsPreserveEveryOutcomeIncludingUnsignedDuration() {
        List<MetricEvent> events = new ArrayList<>();
        var callbacks = KernelMetricsImpl.createCallbacks(events::add);
        for (int outcome = 0; outcome <= 4; outcome++) {
            callbacks.lastCheckpointReadCompleted.call(
                outcome, -1L, OPERATION_ID, null, 0);
            var event = assertInstanceOf(
                MetricEvent.LastCheckpointReadCompleted.class, events.get(outcome));
            assertEquals(outcome, event.outcome().discriminant());
            assertEquals(-1L, event.durationNs());
        }
    }

    @Test
    void writeOutcomesPreserveMeasurementsAndAlreadyExists() {
        List<MetricEvent> events = new ArrayList<>();
        var callbacks = KernelMetricsImpl.createCallbacks(events::add);
        callbacks.checkpointWriteSuccess.call(0, 3, -1L, 2, 3, 4, 5, 6);
        callbacks.checkpointWriteSuccess.call(1, 0, 0, 0, 0, 0, 0, 7);
        callbacks.checksumWriteSuccess.call(0, 2, -1L, 8);
        callbacks.checksumWriteSuccess.call(1, 3, 0, 9);
        var written = assertInstanceOf(MetricEvent.CheckpointWriteSuccess.class, events.get(0));
        assertEquals(new MetricEvent.CheckpointWriteOutcome.Written(
            new MetricEvent.CheckpointWriteStats(-1L, 2, 3, 4, 5)), written.outcome());
        assertEquals(3, written.mode().discriminant());
        assertEquals(6, written.durationNs());
        assertInstanceOf(MetricEvent.CheckpointWriteOutcome.AlreadyExists.class,
            ((MetricEvent.CheckpointWriteSuccess) events.get(1)).outcome());
        assertEquals(new MetricEvent.ChecksumWriteOutcome.Written(-1L),
            ((MetricEvent.ChecksumWriteSuccess) events.get(2)).outcome());
        assertInstanceOf(MetricEvent.ChecksumWriteOutcome.AlreadyExists.class,
            ((MetricEvent.ChecksumWriteSuccess) events.get(3)).outcome());
    }

    @Test
    void unboundJavaEventsDoNotEvaluateSupplier() {
        AtomicBoolean evaluated = new AtomicBoolean();
        KernelMetricsImpl.emit(() -> {
            evaluated.set(true);
            return new MetricEvent.SnapshotExternalized();
        });
        assertEquals(false, evaluated.get());
    }

    @Test
    void callbacksPreserveNamedFields() {
        List<MetricEvent> events = new ArrayList<>();
        KernelMetricsImpl.Callbacks callbacks = KernelMetricsImpl.createCallbacks(events::add);

        callbacks.logSegmentLoadSuccess.call(1, 1, 10, 20, 30, 40, 1, 50, OPERATION_ID, null, 0);
        callbacks.scanMetadataCompleted.call(
                0, 2, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 13, 11, OPERATION_ID, null, 0);

        MetricEvent.LogSegmentLoadSuccess logSegment =
                assertInstanceOf(MetricEvent.LogSegmentLoadSuccess.class, events.get(0));
        assertEquals(MetricEvent.TableType.CATALOG_MANAGED, logSegment.tableType());
        assertEquals(MetricEvent.LogSegmentLoadType.INCREMENTAL, logSegment.loadType());
        assertEquals(10, logSegment.durationNs());
        assertEquals(20, logSegment.numCommitFiles());
        assertEquals(30, logSegment.numCheckpointFiles());
        assertEquals(40, logSegment.numCompactionFiles());
        assertEquals(true, logSegment.hasCrc());
        assertEquals(50, logSegment.crcVersionsBehind());

        MetricEvent.ScanMetadataCompleted scan =
                assertInstanceOf(MetricEvent.ScanMetadataCompleted.class, events.get(1));
        assertEquals(MetricEvent.ScanType.FULL, scan.scanType());
        assertEquals(4, scan.numSelectedAddFiles());
        assertEquals(5, scan.selectedAddFilesBytes());
        assertEquals(10, scan.dedupVisitorTimeNs());
        assertEquals(13, scan.actionTransformTimeNs());
        assertEquals(11, scan.predicateEvalTimeNs());
        assertEquals(Optional.empty(), scan.correlationId());
    }

    @Test
    void rejectsUnknownEnumValuesWithoutCrossingCallbackBoundary() {
        assertThrows(IllegalArgumentException.class, () -> KernelMetricsImpl.tableType(2));
        assertThrows(IllegalArgumentException.class, () -> KernelMetricsImpl.logSegmentLoadType(3));
        assertEquals(
                MetricEvent.SnapshotLoadType.SNAPSHOT_HINT,
                KernelMetricsImpl.snapshotLoadType(2));
        assertEquals(MetricEvent.SnapshotLoadType.UNKNOWN, KernelMetricsImpl.snapshotLoadType(3));
        assertThrows(IllegalArgumentException.class, () -> KernelMetricsImpl.snapshotLoadType(4));
        assertThrows(
                IllegalArgumentException.class,
                () -> KernelMetricsImpl.protocolMetadataSource(5));
        assertThrows(
                IllegalArgumentException.class, () -> KernelMetricsImpl.commitFailureReason(3));
        assertThrows(IllegalArgumentException.class, () -> KernelMetricsImpl.scanType(3));

        KernelMetricsImpl.Callbacks callbacks = KernelMetricsImpl.createCallbacks(event -> {});
        assertDoesNotThrow(
                () -> callbacks.logSegmentLoadFailure.call(2, 0, 1, OPERATION_ID, null, 0));
    }

    @Test
    void consumerExceptionsDoNotCrossCallbackBoundary() {
        KernelMetricsImpl.Callbacks callbacks =
                KernelMetricsImpl.createCallbacks(
                        event -> {
                            throw new RuntimeException("test consumer failure");
                        });
        assertDoesNotThrow(
            () -> callbacks.crcReadFailure.call(OPERATION_ID, null, 0));
        assertDoesNotThrow(()
                               -> callbacks.lastCheckpointReadCompleted.call(
                                   0, 1, OPERATION_ID, null, 0));
        assertDoesNotThrow(() -> callbacks.checksumWriteSuccess.call(0, 0, 1, 2));
    }

    @Test
    void borrowedIdsAreCopiedForEveryContextualReport() {
        List<MetricEvent> events = new ArrayList<>();
        var callbacks = KernelMetricsImpl.createCallbacks(events::add);
        Pointer id = Memory.allocateDirect(Runtime.getSystemRuntime(), 16);
        byte[] bytes = ByteBuffer.allocate(16).putLong(1).putLong(2).array();
        id.put(0, bytes, 0, bytes.length);
        // Embedded NUL and multibyte UTF-8 must use the slice length, not C-string rules.
        byte[] request = "request\0\u00e9".getBytes(StandardCharsets.UTF_8);
        Pointer correlation = Memory.allocateDirect(Runtime.getSystemRuntime(), request.length);
        correlation.put(0, request, 0, request.length);
        callbacks.logSegmentLoadSuccess.call(0, 0, 1, 2, 3, 4, 1, 5,
                id, correlation, request.length);
        callbacks.logSegmentLoadFailure.call(0, 0, 1, id, correlation, request.length);
        callbacks.protocolMetadataLoadSuccess.call(0, 0, 0, 1,
                id, correlation, request.length);
        callbacks.protocolMetadataLoadFailure.call(0, 0, 1, id, correlation, request.length);
        callbacks.snapshotBuildSuccess.call(0, 0, 123, 42, id, correlation, request.length);
        callbacks.snapshotBuildFailure.call(0, 0, 1, id, correlation, request.length);
        callbacks.scanMetadataCompleted.call(0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 13, 11, id,
            correlation, request.length);
        callbacks.domainMetadataLoadSuccess.call(1, 0, 1, id, correlation, request.length);
        callbacks.domainMetadataLoadFailure.call(
            id, correlation, request.length);
        callbacks.crcReadSuccess.call(2, 1, id, correlation, request.length);
        callbacks.crcReadFailure.call(
            id, correlation, request.length);
        callbacks.lastCheckpointReadCompleted.call(0, 1, id, correlation, request.length);
        for (int outcome = 0; outcome < 4; outcome++) {
            callbacks.scanPlanGenerationCompleted.call(
                outcome, 11, 13, 17, 19, id, correlation, request.length);
        }
        id.putByte(0, (byte) 7);
        correlation.putByte(0, (byte) 'x');
        assertEquals(16, events.size());
        var logSegmentSuccess =
                assertInstanceOf(MetricEvent.LogSegmentLoadSuccess.class, events.get(0));
        assertCopiedIds(logSegmentSuccess.operationId(), logSegmentSuccess.correlationId());
        var logSegmentFailure =
                assertInstanceOf(MetricEvent.LogSegmentLoadFailure.class, events.get(1));
        assertCopiedIds(logSegmentFailure.operationId(), logSegmentFailure.correlationId());
        var metadataSuccess =
                assertInstanceOf(MetricEvent.ProtocolMetadataLoadSuccess.class, events.get(2));
        assertCopiedIds(metadataSuccess.operationId(), metadataSuccess.correlationId());
        var metadataFailure =
                assertInstanceOf(MetricEvent.ProtocolMetadataLoadFailure.class, events.get(3));
        assertCopiedIds(metadataFailure.operationId(), metadataFailure.correlationId());
        var snapshot = assertInstanceOf(MetricEvent.SnapshotBuildSuccess.class, events.get(4));
        assertCopiedIds(snapshot.operationId(), snapshot.correlationId());
        assertEquals(42, snapshot.version());
        var snapshotFailure =
                assertInstanceOf(MetricEvent.SnapshotBuildFailure.class, events.get(5));
        assertCopiedIds(snapshotFailure.operationId(), snapshotFailure.correlationId());
        var scan = assertInstanceOf(MetricEvent.ScanMetadataCompleted.class, events.get(6));
        assertCopiedIds(scan.operationId(), scan.correlationId());
        var event7 = assertInstanceOf(MetricEvent.DomainMetadataLoadSuccess.class, events.get(7));
        assertCopiedIds(
            event7.operationId(), event7.correlationId());
        var event8 = assertInstanceOf(MetricEvent.DomainMetadataLoadFailure.class, events.get(8));
        assertCopiedIds(
            event8.operationId(), event8.correlationId());
        var event9 = assertInstanceOf(MetricEvent.CrcReadSuccess.class, events.get(9));
        assertCopiedIds(
            event9.operationId(), event9.correlationId());
        var event10 = assertInstanceOf(MetricEvent.CrcReadFailure.class, events.get(10));
        assertCopiedIds(
            event10.operationId(), event10.correlationId());
        var event11 =
            assertInstanceOf(MetricEvent.LastCheckpointReadCompleted.class, events.get(11));
        assertCopiedIds(
            event11.operationId(), event11.correlationId());
        for (int outcome = 0; outcome < 4; outcome++) {
            var plan = assertInstanceOf(
                MetricEvent.ScanPlanGenerationCompleted.class, events.get(12 + outcome));
            assertCopiedIds(plan.operationId(), plan.correlationId());
            assertEquals(ScanPlanOutcome.fromDiscriminant(outcome), plan.outcome());
            assertEquals(11, plan.durationNs());
            assertEquals(13, plan.numPlanNodes());
            assertEquals(17, plan.totalJsonBytes());
            assertEquals(19, plan.totalParquetBytes());
        }

    }

    private static void assertCopiedIds(UUID operationId, Optional<String> correlationId) {
        assertEquals(new UUID(1, 2), operationId);
        assertEquals(Optional.of("request\0\u00e9"), correlationId);
    }

    @Test
    void invalidBorrowedIdsDoNotEscapeOrDeliverMalformedEvents() {
        List<MetricEvent> events = new ArrayList<>();
        var callbacks = KernelMetricsImpl.createCallbacks(events::add);
        assertDoesNotThrow(() -> callbacks.snapshotBuildFailure.call(0, 0, 1, null, null, 0));
        assertDoesNotThrow(() -> callbacks.snapshotBuildFailure.call(
                0, 0, 1, OPERATION_ID, null, 1));
        assertEquals(List.of(), events);
    }
}
