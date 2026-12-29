package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.HandleAccess;
import delta.io.unified.internal.ffi.FfiStrings;
import delta.io.unified.internal.ffi.KernelColumnPath;
import delta.io.unified.internal.ffi.OwnedHandle;
import delta.io.unified.internal.ffi.UpcallGuard;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.byref.IntByReference;
import jnr.ffi.byref.LongLongByReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.internal.ffi.bindings.AllocateStringFn;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.DomainMetadataVisitor;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.ExternResultFfiLogSegmentStats;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedSnapshot;
import delta.io.unified.internal.ffi.bindings.ExternResultNullableCvoid;
import delta.io.unified.internal.ffi.bindings.ExternResulti64;
import delta.io.unified.internal.ffi.bindings.ClusteringColumnFn;
import delta.io.unified.internal.ffi.bindings.FileSizeHistogramVisitor;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.FfiSnapshotHint;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiFileStats;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiSelectedCheckpointType;
import delta.io.unified.internal.ffi.bindings.VisitFeatureFn;
import delta.io.unified.internal.ffi.bindings.VisitVersionsFn;
import delta.io.unified.Snapshot;
import delta.io.unified.SnapshotBuilder;
import delta.io.unified.SnapshotReader;
import delta.io.unified.CommitAt;
import delta.io.unified.HistoryCommitType;
import delta.io.unified.commit.Committer;
import delta.io.unified.LogSegment;
import delta.io.unified.SnapshotHint;
import delta.io.unified.SelectedCheckpointType;
import delta.io.unified.engine.Engine;
import delta.io.unified.metrics.MetricEvent;
import delta.io.unified.schema.StructType;
import delta.io.unified.snapshot.Metadata;
import delta.io.unified.snapshot.CheckpointInfo;

/**
 * Owns a native snapshot or its retained Java fields. Native access reconstructs as needed.
 */
public final class SnapshotImpl implements Snapshot, HandleAccess {
    private final String tablePath;
    private final EngineImpl engine;
    // Serializes native use and residency changes, including internalize(operation)'s callback.
    // Use ReentrantLock because externalize() must return false immediately when busy:
    // tryLock() supports this contract; entering synchronized would wait for the active call.
    // Reentrancy allows nested snapshot methods, but externalize() rejects same-thread reentry
    // so it cannot release native state underneath an active operation.
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    // Mutable residency state is guarded by lifecycleLock. A null handle can mean
    // externalized rather than closed; the wrapper stays open across residency changes.
    private OwnedHandle<Pointer> snapshotHandle;
    // Retained on the Java heap only while the native snapshot is released.
    private SnapshotState externalizedState;
    // Nested accessors must defer metric consumers until the outermost lock is released.
    private List<Supplier<MetricEvent>> pendingLifecycleEvents;
    private final long version;
    private final AtomicBoolean closed = new AtomicBoolean(false);
    // SnapshotHint does not contain the canonical table root needed for reconstruction.
    private String canonicalTableRoot;

    private SnapshotImpl(String tableUrl, EngineImpl engine,
            OwnedHandle<Pointer> handle, long version) {
        this.tablePath = tableUrl;
        this.engine = engine;
        this.snapshotHandle = handle;
        this.version = version;
    }

    public static SnapshotImpl fromOwnedPointer(
            String tableUrl, EngineImpl engine, Pointer pointer) {
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
            pointer, FfiRuntime.lib()::free_snapshot, "kernel snapshot handle");
        return ResourceCleanup.wrapOwned(owner, () -> new SnapshotImpl(
            tableUrl, engine, owner, owner.borrow(FfiRuntime.lib()::version)));
    }

    public static SnapshotImpl load(Engine engine, String tableUrl) {
        try (var builder = SnapshotBuilder.forTable(engine, tableUrl)) {
            return (SnapshotImpl) builder.build();
        }
    }

    @Override
    public CommitAt latestVersionAsOf(
            long timestampMillis, HistoryCommitType commitType) {
        return withSnapshotAndEngine("", (s, e) ->
            HistoryFFI.atTimestamp(s, e, engine, timestampMillis, commitType, false));
    }

    @Override
    public CommitAt firstVersionAfter(
            long timestampMillis, HistoryCommitType commitType) {
        return withSnapshotAndEngine("", (s, e) ->
            HistoryFFI.atTimestamp(s, e, engine, timestampMillis, commitType, true));
    }

    @Override public long version() { ensureOpen(); return version; }

    @Override public String tableRoot() {
        lifecycleLock.lock();
        try {
            ensureOpen();
            if (canonicalTableRoot == null) canonicalTableRoot = readTableRoot();
            return canonicalTableRoot;
        } finally {
            unlockLifecycle();
        }
    }

    @Override
    public UpdateTableTransactionBuilderImpl transactionBuilder(
            Engine engine, String engineInfo, String operation, boolean dataChange) {
        ensureOpen();
        return withHandle((EngineImpl) engine, handle -> UpdateTableTransactionBuilderImpl.create(
                (EngineImpl) engine, handle, engineInfo, operation, dataChange));
    }

    @Override public StructType schema() {
        return retainedOrNative(state -> state.schema,
            this::walkLogicalSchema);
    }

    @Override public Snapshot publish(Committer committer) {
        var owner = CommitterImpl.handle(committer);
        return withSnapshotAndEngine("", (snapshot, engineHandle) -> {
            var result = new ExternResultHandleSharedSnapshot(FfiRuntime.runtime());
            owner.consumeVoid(c -> FfiRuntime.lib().kernel_snapshot_publish_with_committer(
                snapshot, c, engineHandle, result));
            return fromOwnedPointer(tablePath, engine, KernelErrors.unwrapEngineHandleResult(
                "snapshot_publish_with_committer", engine, result));
        });
    }

    @Override public Metadata metadata() {
        return retainedOrNative(state -> Optional.of(state.metadata),
            () -> withHandle(MetadataConverter::fromSnapshot));
    }

    @Override public Protocol protocol() {
        return retainedOrNative(state -> Optional.of(state.protocol),
            () -> withHandle(this::readProtocol));
    }

    @Override public Optional<FileStats> fileStats() {
        return retainedOrNative(state -> Optional.of(state.fileStats),
            () -> withHandle(snapshot -> {
                var result = new OptionalValueFfiFileStats(FfiRuntime.runtime());
                FfiRuntime.lib().kernel_snapshot_file_stats(snapshot, result);
                return result.tag.intValue() == OptionalValueFfiFileStats.TAG_SOME
                    ? Optional.of(new FileStats(result.numFiles.get(), result.tableSizeBytes.get()))
                    : Optional.empty();
            }));
    }

    @Override public Optional<FileSizeHistogram> fileSizeHistogram() {
        return retainedOrNative(state -> Optional.of(state.fileSizeHistogram),
            () -> withHandle(this::readFileSizeHistogram));
    }

    @Override public LogSegment logSegment() {
        return retainedOrNative(state -> Optional.of(state.logSegment),
            () -> withHandle(LogSegmentFFI::read));
    }

    @Override public Optional<String> domainMetadata(String domain) {
        Objects.requireNonNull(domain, "domain");
        return retainedOrNative(state -> state.domainConfiguration(domain),
            () -> withSnapshotAndEngine("", (s, e) -> domainMetadata(s, domain, e)));
    }

    @Override public Optional<Long> transactionVersion(String applicationId) {
        Objects.requireNonNull(applicationId, "applicationId");
        return retainedOrNative(state -> state.transactionVersion(applicationId),
            () -> withSnapshotAndEngine("",
                (s, e) -> latestTransactionVersion(s, applicationId, e)));
    }

    @Override public SnapshotReader reader() {
        ensureOpen();
        return new Reader("");
    }

    private final class Reader implements SnapshotReader {
        private final String correlationId;

        private Reader(String correlationId) {
            this.correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }

        @Override public SnapshotReader withCorrelationId(String correlationId) {
            return new Reader(correlationId);
        }

        @Override public Optional<SelectedCheckpointType> checkpointType() {
            return retainedOrNative(SnapshotState::knownCheckpointType,
                () -> withSnapshotAndEngine(correlationId, SnapshotImpl.this::readCheckpointType));
        }

        @Override public long timestamp() {
            return retainedOrNative(state -> state.timestamp,
                () -> withSnapshotAndEngine(correlationId, SnapshotImpl.this::timestamp));
        }

        @Override
        public ScanBuilderImpl scanBuilder() {
            lifecycleLock.lock();
            try {
                ensureOpen();
                if (engine.isClosed()) throw new IllegalStateException("Snapshot engine is closed");
                Pointer pointer = withHandle(engine, correlationId, ScanBuilderFFI::createBuilder);
                OwnedHandle<Pointer> owner = OwnedHandle.acquire(pointer,
                    FfiRuntime.lib()::free_scan_builder, "kernel scan builder handle");
                return ResourceCleanup.wrapOwned(owner, () -> {
                    ScanBuilderImpl builder = new ScanBuilderImpl(owner, engine);
                    if (!correlationId.isEmpty()) builder.withCorrelationId(correlationId);
                    return builder;
                });
            } finally {
                unlockLifecycle();
            }
        }

        @Override public Optional<CheckpointInfo> checkpointInfo() {
            return withSnapshotAndEngine(correlationId, (snapshot, engineHandle) ->
                CheckpointInfoFFI.read(snapshot, engineHandle, engine));
        }

        @Override public LogSegmentStats logSegmentStats() {
            return retainedOrNative(state -> state.logSegmentStats,
                () -> withSnapshotAndEngine(correlationId, SnapshotImpl.this::readLogSegmentStats));
        }

        @Override
        public OptionalLong rowTrackingHighWaterMark() {
            return retainedOrNative(state -> state.rowTrackingHighWaterMark,
                () -> withSnapshotAndEngine(correlationId, (snapshot, engineHandle) ->
                    SnapshotImpl.this.rowTrackingHighWaterMark(
                        snapshot, engineHandle, correlationId)));
        }

        @Override
        public Map<String, DomainMetadata> domainMetadata() {
            return retainedOrNative(state -> state.publicDomains,
                () -> withSnapshotAndEngine(correlationId, (snapshot, engine) ->
                    activeDomainMetadataMap(snapshot, engine, correlationId)));
        }

        @Override
        public Optional<List<ClusteringColumn>> clusteringColumns() {
            return retainedOrNative(state -> state.clusteringColumns,
                () -> withSnapshotAndEngine(correlationId, (snapshot, engine) ->
                    SnapshotImpl.this.clusteringColumnInfos(snapshot, engine, correlationId)));
        }
    }

    private <R> R retainedOrNative(
            Function<SnapshotState, Optional<R>> retained, Supplier<R> nativeRead) {
        lifecycleLock.lock();
        try {
            ensureOpen();
            if (externalizedState != null) {
                Optional<R> answer = retained.apply(externalizedState);
                if (answer.isPresent()) return answer.get();
            }
            return nativeRead.get();
        } finally {
            unlockLifecycle();
        }
    }

    @Override public boolean isClosed() { return closed.get(); }

    @Override public void close() {
        lifecycleLock.lock();
        try {
            if (closed.getAndSet(true)) return;
            try {
                if (snapshotHandle != null) snapshotHandle.close();
            } finally {
                snapshotHandle = null;
                externalizedState = null;
                canonicalTableRoot = null;
            }
        } finally {
            unlockLifecycle();
        }
    }

    @Override public <R> R withHandle(Function<Pointer, R> operation) {
        return withHandle(engine, operation);
    }

    /**
     * Borrows native state, reconstructing without caller correlation when necessary.
     * Use a SnapshotReader for correlated reads.
     */
    public <R> R withHandle(EngineImpl reconstructionEngine, Function<Pointer, R> operation) {
        return withHandle(reconstructionEngine, "", operation);
    }

    private <R> R withHandle(EngineImpl reconstructionEngine, String correlationId,
            Function<Pointer, R> operation) {
        lifecycleLock.lock();
        try {
            ensureOpen();
            SnapshotState retained = externalizedState;
            if (retained == null) return snapshotHandle.borrow(operation);
            snapshotHandle = SnapshotExternalizationFFI.reconstructSnapshot(
                canonicalTableRoot, SnapshotHintConverter.fromSnapshot(retained),
                reconstructionEngine, correlationId);
            externalizedState = null;
            recordLifecycleEvent(MetricEvent.SnapshotInternalized::new);
            OwnedHandle<Pointer> temporary = snapshotHandle;
            Throwable primary = null;
            try {
                return temporary.borrow(operation);
            } catch (RuntimeException | Error failure) {
                primary = failure;
                throw failure;
            } finally {
                try {
                    if (primary == null) {
                        releaseTemporarySnapshot(temporary);
                    } else {
                        ResourceCleanup.closeSuppressing(
                            () -> releaseTemporarySnapshot(temporary), primary);
                    }
                } finally {
                    // Keep the captured fields unless the wrapper was closed during the borrow.
                    if (!closed.get()) {
                        snapshotHandle = null;
                        externalizedState = retained;
                    }
                }
            }
        } finally {
            unlockLifecycle();
        }
    }

    private SnapshotState captureState(
            Pointer snapshot, Pointer engineHandle, String correlationId) {
        // Attribute watermark and clustering domain reads to the externalizing caller.
        SnapshotHint exported = SnapshotHintFFI.withHint(
            snapshot, engineHandle, engine, SnapshotHintConverter::fromFfi);
        LogSegment segment = LogSegmentFFI.read(snapshot);
        var crc = exported.getCrc().filter(value -> value.getVersion() == version);
        // Native timestamp access reads a commit only when ICT is enabled without a current CRC.
        boolean timestampAvailable = crc.isPresent()
            || !exported.getProtocol().writerFeatures().contains("inCommitTimestamp")
            || !"true".equals(exported.getMetadata().configuration()
                .get("delta.enableInCommitTimestamps"));
        var timestamp = timestampAvailable
            ? captureOptional(() -> timestamp(snapshot, engineHandle)) : Optional.<Long>empty();
        var watermark = SnapshotState.canResolveDomain(exported, "delta.rowTracking")
            ? captureOptional(() -> rowTrackingHighWaterMark(snapshot, engineHandle, correlationId))
            : Optional.<OptionalLong>empty();
        boolean clusteringAvailable =
            !exported.getProtocol().writerFeatures().contains("clustering")
            || SnapshotState.canResolveDomain(exported, "delta.clustering");
        var clustering = clusteringAvailable
            ? captureOptional(() -> clusteringColumnInfos(snapshot, engineHandle, correlationId))
            : Optional.<Optional<List<ClusteringColumn>>>empty();
        return new SnapshotState(exported, captureOptional(() -> walkLogicalSchema(snapshot)),
            segment, captureOptional(() -> readLogSegmentStats(snapshot, engineHandle)),
            timestamp, watermark, clustering);
    }

    private static <T> Optional<T> captureOptional(Supplier<T> read) {
        try {
            return Optional.of(read.get());
        } catch (RustException | UnsupportedOperationException | APIException error) {
            // Keep getter validation and errors lazy; a later getter uses the native path.
            return Optional.empty();
        }
    }

    @Override public boolean externalize(String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        // Reject closed wrappers before attempting the nonblocking lifecycle lock.
        ensureOpen();
        if (lifecycleLock.isHeldByCurrentThread() || !lifecycleLock.tryLock()) return false;
        try {
            // close() may have completed between the first check and lock acquisition.
            ensureOpen();
            if (externalizedState != null) return true;
            String root = tableRoot();
            SnapshotState state = engine.withHandle(e -> snapshotHandle.borrow(s ->
                captureState(s, e, correlationId)));
            OwnedHandle<Pointer> released = snapshotHandle;
            externalizedState = state;
            canonicalTableRoot = root;
            snapshotHandle = null;
            released.close();
            recordLifecycleEvent(MetricEvent.SnapshotExternalized::new);
        } finally {
            unlockLifecycle();
        }
        return true;
    }

    @Override public void internalize() {
        lifecycleLock.lock();
        try {
            internalizeLocked();
        } finally {
            unlockLifecycle();
        }
    }

    @Override public <R> R internalize(Function<Snapshot, R> operation) {
        Objects.requireNonNull(operation, "operation");
        lifecycleLock.lock();
        try {
            internalizeLocked();
            return operation.apply(this);
        } finally {
            unlockLifecycle();
        }
    }

    private void internalizeLocked() {
        ensureOpen();
        if (externalizedState == null) return;
        snapshotHandle = SnapshotExternalizationFFI.reconstructSnapshot(
            canonicalTableRoot, SnapshotHintConverter.fromSnapshot(externalizedState), engine, "");
        externalizedState = null;
        recordLifecycleEvent(MetricEvent.SnapshotInternalized::new);
    }

    private void recordLifecycleEvent(Supplier<MetricEvent> event) {
        if (pendingLifecycleEvents == null) pendingLifecycleEvents = new ArrayList<>(2);
        pendingLifecycleEvents.add(event);
    }

    private void releaseTemporarySnapshot(OwnedHandle<Pointer> temporary) {
        temporary.close();
        if (!closed.get()) recordLifecycleEvent(MetricEvent.SnapshotExternalized::new);
    }

    private void unlockLifecycle() {
        List<Supplier<MetricEvent>> events = null;
        if (lifecycleLock.getHoldCount() == 1) {
            events = pendingLifecycleEvents;
            pendingLifecycleEvents = null;
        }
        lifecycleLock.unlock();
        if (events != null) events.forEach(KernelMetricsImpl::emit);
    }

    @Override
    public SnapshotHint toSnapshotHint() {
        lifecycleLock.lock();
        try {
            ensureOpen();
            if (externalizedState != null) {
                return SnapshotHintConverter.fromSnapshot(externalizedState);
            }
            return withSnapshotHint(SnapshotHintConverter::fromFfi);
        } finally {
            unlockLifecycle();
        }
    }

    /**
     * Supplies a borrowed exported hint for internal conversion. The callback must
     * copy anything it retains and must not call methods on this snapshot.
     */
    <R> R withSnapshotHint(
            Function<FfiSnapshotHint, R> operation) {
        lifecycleLock.lock();
        try {
            ensureOpen();
            if (externalizedState != null) {
                try (FfiScope scope = FfiScope.confined()) {
                    return operation.apply(SnapshotHintConverter.toFfi(
                        scope, FfiRuntime.runtime(),
                        SnapshotHintConverter.fromSnapshot(externalizedState)));
                }
            }
            return engine.withHandle(e -> snapshotHandle.borrow(s ->
                SnapshotHintFFI.withHint(s, e, engine, operation)));
        } finally {
            unlockLifecycle();
        }
    }

    private <R> R withSnapshotAndEngine(
            String correlationId, BiFunction<Pointer, Pointer, R> operation) {
        return withHandle(engine, correlationId, snapshot -> engine.withHandle(engineHandle ->
            operation.apply(snapshot, engineHandle)));
    }

    private void ensureOpen() {
        if (closed.get()) throw new IllegalStateException("Snapshot has been closed");
    }

    private OptionalLong rowTrackingHighWaterMark(
        Pointer snapshot, Pointer engineHandle, String correlationId) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResulti64 result = new ExternResulti64(runtime);
        IntByReference hasValue = new IntByReference(0);
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer id = scope.allocUtf8OrEmpty(correlationId);
            lib.kernel_snapshot_row_tracking_high_water_mark_with_correlation_id(
                snapshot, engineHandle, id.pointer(), id.size(), result, hasValue);
        }
        if (result.tag.intValue() != ExternResulti64.TAG_OK) {
            throw KernelErrors.tagError(
                "snapshot_row_tracking_high_water_mark",
                KernelErrors.readEtype(runtime, result.body.get()),
                result.tag.intValue());
        }
        return hasValue.getValue() != 0
            ? OptionalLong.of(result.body.get())
            : OptionalLong.empty();
    }

    private Protocol readProtocol(Pointer snapshot) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Pointer protocolHandle = lib.snapshot_get_protocol(snapshot);
        try {
            int[] versions = {-1, -1};
            Set<String> reader = new LinkedHashSet<>();
            Set<String> writer = new LinkedHashSet<>();
            UpcallGuard guard = new UpcallGuard();
            VisitVersionsFn visitVersions = (ctx, minR, minW) -> guard.run(() -> {
                versions[0] = minR;
                versions[1] = minW;
            });
            VisitFeatureFn visitFeature = (ctx, isReader, featPtr, featLen) -> guard.run(() -> {
                String name = FfiStrings.readUtf8(featPtr, featLen);
                if (isReader != 0) {
                    reader.add(name);
                } else {
                    writer.add(name);
                }
            });
            guard.invoke("visit_protocol",
                () -> lib.visit_protocol(
                    protocolHandle, null, visitVersions, visitFeature),
                visitVersions, visitFeature);
            return new Protocol(versions[0], versions[1], reader, writer);
        } finally {
            lib.free_protocol(protocolHandle);
        }
    }

    /**
     * Fetch the snapshot's commit timestamp (ms since epoch). Throws
     * {@link RustException} on kernel-side failure.
     */
    private long timestamp(Pointer snapshot, Pointer engine) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResulti64 result = new ExternResulti64(runtime);
        lib.kernel_snapshot_timestamp(snapshot, engine, result);
        return KernelErrors.unwrap("snapshot_timestamp", result);
    }

    private Optional<SelectedCheckpointType> readCheckpointType(
            Pointer snapshot, Pointer engineHandle) {
        var value = new OptionalValueFfiSelectedCheckpointType(FfiRuntime.runtime());
        var result = new ExternResultBool(FfiRuntime.runtime());
        FfiRuntime.lib().kernel_snapshot_checkpoint_type(snapshot, engineHandle, value, result);
        KernelErrors.unwrapEngineResult("snapshot_checkpoint_type", engine, result);
        return SnapshotHintConverter.readCheckpointType(value);
    }

    private LogSegmentStats readLogSegmentStats(Pointer snapshot, Pointer engineHandle) {
        var result = new ExternResultFfiLogSegmentStats(FfiRuntime.runtime());
        FfiRuntime.lib().kernel_snapshot_log_segment_stats(snapshot, engineHandle, result);
        var stats = KernelErrors.unwrapEngineResult(
                "snapshot_log_segment_stats", engine, result);
        return new LogSegmentStats(stats.numCommitFiles(), stats.totalCommitFileBytes());
    }

    /** Read and copy the optional CRC file-size histogram through the native callback. */
    private Optional<FileSizeHistogram> readFileSizeHistogram(Pointer snapshot) {
        final long[][] bins = new long[3][];
        UpcallGuard guard = new UpcallGuard();
        FileSizeHistogramVisitor visitor = (
            context,
            sortedBinBoundaries, sortedBinBoundariesLength,
            fileCounts, fileCountsLength,
            totalBytes, totalBytesLength
        ) -> guard.run(() -> {
            int boundariesLength =
                checkedArrayLength(sortedBinBoundariesLength, "sorted bin boundaries");
            int fileCountsLen = checkedArrayLength(fileCountsLength, "file counts");
            int totalBytesLen = checkedArrayLength(totalBytesLength, "total bytes");
            if (fileCountsLen != boundariesLength || totalBytesLen != boundariesLength) {
                throw new IllegalStateException(String.format(
                    "file-size histogram arrays have different lengths: "
                        + "boundaries=%d, fileCounts=%d, totalBytes=%d",
                    boundariesLength, fileCountsLen, totalBytesLen));
            }
            bins[0] = copyI64(sortedBinBoundaries, boundariesLength);
            bins[1] = copyI64(fileCounts, boundariesLength);
            bins[2] = copyI64(totalBytes, boundariesLength);
        });
        IntByReference hasValue = new IntByReference(0);
        LongLongByReference numBins = new LongLongByReference(0);
        guard.invoke("visit_file_size_histogram",
            () -> FfiRuntime.lib().kernel_visit_file_size_histogram(
                snapshot, null, visitor, hasValue, numBins),
            visitor);
        if (hasValue.getValue() == 0) {
            return Optional.empty();
        }
        int expectedLength = checkedArrayLength(numBins.getValue(), "reported bin count");
        if (bins[0] == null || bins[0].length != expectedLength
                || bins[1].length != expectedLength || bins[2].length != expectedLength) {
            throw new IllegalStateException(
                "visit_file_size_histogram callback did not return the reported bin count");
        }
        return Optional.of(FileSizeHistogram.fromArrays(bins[0], bins[1], bins[2]));
    }

    private static long[] copyI64(Pointer source, int length) {
        long[] values = new long[length];
        for (int index = 0; index < length; index++) {
            values[index] = source.getLongLong((long) index * Long.BYTES);
        }
        return values;
    }

    private static int checkedArrayLength(long length, String description) {
        if (length < 0 || length > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                String.format("%s length cannot fit in a Java array: %d", description, length));
        }
        return (int) length;
    }

    /**
     * Read the value of {@code domain} on this snapshot, or
     * {@link Optional#empty()} if the domain has no metadata. The kernel either
     * invokes the {@code AllocateStringFn} callback with the metadata string and
     * we capture it Java-side, or it skips the callback entirely (domain absent).
     */
    private Optional<String> domainMetadata(
            Pointer snapshot, String domain, Pointer engine) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            // Domain may be empty; allocUtf8OrEmpty hands the kernel a (ptr, 0) slice.
            ScopedPointer domainSlot = (ScopedPointer) scope.allocUtf8OrEmpty(domain);
            String[] captured = new String[1];
            UpcallGuard guard = new UpcallGuard();
            AllocateStringFn cb = (ptr, len) -> guard.runWith(() -> {
                captured[0] = FfiStrings.readUtf8(ptr, len);
                return (Pointer) null;  // discard kernel's surrounding return
            }, null);
            ExternResultNullableCvoid result = new ExternResultNullableCvoid(runtime);
            guard.invoke("get_domain_metadata",
                () -> lib.kernel_get_domain_metadata(
                    snapshot,
                    domainSlot.pointer(),
                    domainSlot.size(),
                    engine,
                    cb,
                    result),
                cb);
            KernelErrors.unwrap("get_domain_metadata", result);
            return Optional.ofNullable(captured[0]);
        }
    }

    private Map<String, DomainMetadata> activeDomainMetadataMap(
        Pointer snapshot, Pointer engine, String correlationId) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        Map<String, DomainMetadata> domainMetadata = new LinkedHashMap<>();
        UpcallGuard guard = new UpcallGuard();
        DomainMetadataVisitor visitor = (ctx, dp, dl, cp, cl) -> guard.run(() -> {
            String domain = FfiStrings.readUtf8(dp, dl);
            String configuration = FfiStrings.readUtf8(cp, cl);
            domainMetadata.put(domain, new DomainMetadata(domain, configuration, false));
        });
        ExternResultBool result = new ExternResultBool(runtime);
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer id = scope.allocUtf8OrEmpty(correlationId);
            guard.invoke("visit_domain_metadata",
                ()
                    -> lib.kernel_visit_domain_metadata(
                        snapshot, engine, null, visitor, id.pointer(), id.size(), result),
                visitor);
        }
        KernelErrors.unwrap("visit_domain_metadata", result);
        return Collections.unmodifiableMap(domainMetadata);
    }

    /**
     * Walk this snapshot's clustering columns, in {@code delta.clustering} domain order. The
     * kernel resolves each domain-listed physical column against the schema and reports the
     * logical name, the physical name, and the data type.
     *
     * @return the resolved columns, or {@link Optional#empty()} when the table is not clustered.
     */
    private Optional<List<ClusteringColumn>> clusteringColumnInfos(
        Pointer snapshot, Pointer engine, String correlationId) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        List<ClusteringColumn> columns = new ArrayList<>();
        UpcallGuard guard = new UpcallGuard();
        ClusteringColumnFn cb = (
            ctx,
            logicalPtr, logicalLen,
            physicalPtr, physicalLen,
            typeTag, precision, scale
        ) -> guard.run(() -> {
            // The tags are u8 on the wire; widen unsigned so 255 (non-primitive) survives.
            columns.add(new ClusteringColumn(
                KernelColumnPath.parse(FfiStrings.readUtf8(physicalPtr, physicalLen)),
                KernelColumnPath.parse(FfiStrings.readUtf8(logicalPtr, logicalLen)),
                KernelNullTypeTag.toDataType(
                    typeTag & 0xFF, precision & 0xFF, scale & 0xFF)));
        });
        ExternResulti64 result = new ExternResulti64(runtime);
        IntByReference hasValue = new IntByReference(0);
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer id = scope.allocUtf8OrEmpty(correlationId);
            guard.invoke("visit_clustering_columns",
                ()
                    -> lib.kernel_visit_clustering_columns(
                        snapshot, engine, null, cb, id.pointer(), id.size(), result, hasValue),
                cb);
        }
        long visited = KernelErrors.unwrap("visit_clustering_columns", result);
        if (hasValue.getValue() == 0) {
            return Optional.empty();
        }
        // The kernel's own count disagreeing with what the visitor collected would silently
        // truncate the clustering key. A visitor that threw surfaces earlier, via the guard.
        if (visited != columns.size()) {
            throw new IllegalStateException(String.format(
                "visit_clustering_columns reported %d columns but the visitor collected %d",
                visited, columns.size()));
        }
        return Optional.of(Collections.unmodifiableList(columns));
    }

    /**
     * Look up the latest committed {@code SetTransaction} version for
     * {@code applicationId} on this snapshot, or {@link Optional#empty()} if the
     * app id has never committed. The kernel returns
     * {@code ExternResult<OptionalValue<i64>>}; the shim flattens it into an
     * {@link ExternResulti64} plus a {@code has_value} flag.
     */
    private Optional<Long> latestTransactionVersion(
            Pointer snapshot, String applicationId, Pointer engine) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer appIdSlot = scope.allocUtf8OrEmpty(applicationId);
            ExternResulti64 result = new ExternResulti64(runtime);
            IntByReference hasValue = new IntByReference(0);
            lib.kernel_get_app_id_version(
                snapshot,
                appIdSlot.pointer(),
                appIdSlot.size(),
                engine,
                result,
                hasValue);
            long version = KernelErrors.unwrap("get_app_id_version", result);
            return hasValue.getValue() != 0
                ? Optional.of(version)
                : Optional.empty();
        }
    }

    /**
     * Resolve the snapshot's canonical table-root URL via {@code snapshot_table_root}.
     * The kernel calls back through {@link AllocateStringFn} with the URI slice; we
     * capture the bytes and discard the kernel's surrounding return value.
     */
    private String readTableRoot() {
        return withHandle(this::tableRoot);
    }

    private String tableRoot(Pointer snapshot) {
        DeltaKernelLib lib = FfiRuntime.lib();
        String[] captured = new String[1];
        UpcallGuard guard = new UpcallGuard();
        AllocateStringFn cb = (ptr, len) -> guard.runWith(() -> {
            captured[0] = FfiStrings.readUtf8(ptr, len);
            return (Pointer) null;  // discard kernel's surrounding return value
        }, null);
        guard.invoke("snapshot_table_root",
            () -> lib.snapshot_table_root(snapshot, cb), cb);
        if (captured[0] == null) {
            throw new IllegalStateException(
                "snapshot_table_root did not invoke AllocateStringFn callback for "
                    + tablePath);
        }
        return captured[0];
    }

    /**
     * Walk the snapshot's logical schema and materialize it through the C
     * trampoline. Frees the schema handle on the way out.
     */
    private StructType walkLogicalSchema() {
        return withHandle(this::walkLogicalSchema);
    }

    private StructType walkLogicalSchema(Pointer snapshot) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Pointer schemaHandle = lib.logical_schema(snapshot);
        try {
            return SchemaWalk.walkSchema(schemaHandle, lib);
        } finally {
            lib.free_schema(schemaHandle);
        }
    }

}
