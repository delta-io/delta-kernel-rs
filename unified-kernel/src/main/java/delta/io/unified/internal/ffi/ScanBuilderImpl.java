package delta.io.unified.internal.ffi;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Supplier;

import jnr.ffi.Pointer;

import delta.io.unified.PartitionValuesOptions;
import delta.io.unified.ScanBuilder;
import delta.io.unified.StatsOptions;
import delta.io.unified.StructStats;
import delta.io.unified.exceptions.MemoryCleanupException;
import delta.io.unified.internal.expressions.ExpressionVisitor;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveScanBuilder;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedScan;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.FfiStatsOptions_Tag;
import delta.io.unified.internal.schema.SchemaVisitor;
import delta.io.unified.internal.schema.StructTypeVisitor;
import delta.io.unified.schema.StructType;

/** Owns a consuming kernel scan builder, including callback and cleanup coordination. */
public final class ScanBuilderImpl implements ScanBuilder {

    private final OwnedHandle<Pointer> builderHandle;
    private final EngineImpl engine;
    private final ConsumedFlag consumed = new ConsumedFlag(getClass().getSimpleName());

    public ScanBuilderImpl(OwnedHandle<Pointer> builderHandle, EngineImpl engine) {
        this.builderHandle = Objects.requireNonNull(builderHandle, "builderHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    // === delta.io.unified.ScanBuilder =====================================

    @Override
    public ScanBuilder withCorrelationId(String correlationId) {
        consumed.requireNotConsumed("withCorrelationId");
        Objects.requireNonNull(correlationId, "correlationId");
        try (FfiScope scope = FfiScope.confined()) {
            var id = scope.allocUtf8OrEmpty(correlationId);
            ExternResultHandleExclusiveScanBuilder result = newMutatorResult();
            engine.withHandle(engineHandle -> {
                builderHandle.replace(builder -> {
                    FfiRuntime.lib().kernel_scan_builder_with_correlation_id(
                        builder, engineHandle, id.pointer(), id.size(), result);
                    return result;
                }, ignored -> consumeOnFailure(() -> KernelErrors.unwrapEngineHandleResult(
                    "scan_builder_with_correlation_id", engine, result)));
                return null;
            });
        }
        return this;
    }

    public <SS> ScanBuilder withSchema(SS schema, SchemaVisitor<SS> visitor) {
        consumed.requireNotConsumed("withSchema");
        if (schema == null) {
            return this;
        }
        try (UpcallGuard guard = new UpcallGuard()) {
            SchemaVisitorReceiver<SS> receiver =
                new SchemaVisitorReceiver<>(schema, visitor, guard);
            ExternResultHandleExclusiveScanBuilder result = newMutatorResult();
            engine.withHandle(engineHandle -> {
                builderHandle.replace(builder -> {
                    guard.downcall(
                        () -> FfiRuntime.lib().kernel_scan_builder_with_schema(
                            builder, engineHandle, receiver, null, result),
                        receiver);
                    return result;
                }, ignored -> decodeReplacement("withSchema", guard, result));
                return null;
            });
        }
        return this;
    }

    private <PT> ScanBuilder withPredicate(PT predicate, ExpressionVisitor<PT> visitor) {
        consumed.requireNotConsumed("withPredicate");
        if (predicate == null) return this;
        try (UpcallGuard guard = new UpcallGuard()) {
            ExpressionVisitorReceiver<PT> receiver =
                new ExpressionVisitorReceiver<>(predicate, visitor, guard);
            ExternResultHandleExclusiveScanBuilder result = newMutatorResult();
            engine.withHandle(engineHandle -> {
                builderHandle.replace(builder -> {
                    guard.downcall(
                        () -> FfiRuntime.lib().kernel_scan_builder_with_predicate(
                            builder, engineHandle, receiver, null, result),
                        receiver);
                    return result;
                }, ignored -> decodeReplacement("withPredicate", guard, result));
                return null;
            });
        }
        return this;
    }

    @Override
    public ScanBuilder withPredicate(delta.io.unified.expressions.Predicate predicate) {
        return withPredicate(predicate,
            delta.io.unified.internal.expressions.PredicateVisitor.INSTANCE);
    }

    @Override
    public ScanBuilder withStats(StatsOptions options) {
        consumed.requireNotConsumed("withStats");
        if (options == null) {
            return this;
        }
        final int tag;
        final List<List<String>> columns;
        StructStats selection = options.structStats();
        if (selection instanceof StructStats.None) {
            tag = options.synthesizeJson() ? FfiStatsOptions_Tag.FfiStatsOptionsJsonOnly
                : FfiStatsOptions_Tag.FfiStatsOptionsNone;
            columns = List.of();
        } else if (selection instanceof StructStats.AllIndexed indexed) {
            columns = indexed.extraIndexed();
            tag = options.synthesizeJson() ? FfiStatsOptions_Tag.FfiStatsOptionsAll
                : columns.isEmpty() ? FfiStatsOptions_Tag.FfiStatsOptionsAllStruct
                : FfiStatsOptions_Tag.FfiStatsOptionsAllStructWithExtraIndexed;
        } else if (selection instanceof StructStats.Columns selected) {
            tag = FfiStatsOptions_Tag.FfiStatsOptionsStructColumns;
            columns = selected.requested();
        } else {
            throw new IllegalArgumentException("Unsupported StructStats: " + selection);
        }
        try (FfiScope scope = FfiScope.confined()) {
            Pointer paths = scope.allocColumnPaths(columns);
            ExternResultHandleExclusiveScanBuilder result = newMutatorResult();
            engine.withHandle(engineHandle -> {
                builderHandle.replace(builder -> {
                    FfiRuntime.lib().kernel_scan_builder_with_stats(
                        builder, engineHandle, tag, paths, columns.size(), result);
                    return result;
                }, ignored -> consumeOnFailure(
                    () -> KernelErrors.unwrapEngineHandleResult("withStats", engine, result)));
                return null;
            });
        }
        return this;
    }

    @Override
    public ScanBuilder withPartitionValues(PartitionValuesOptions options) {
        consumed.requireNotConsumed("withPartitionValues");
        if (options == null) {
            return this;
        }
        replaceBuilder("withPartitionValues", builder ->
            FfiRuntime.lib().kernel_scan_builder_with_partition_values(builder, options.ffiCode()));
        return this;
    }

    @Override
    public ScanBuilder withSchema(StructType readSchema) {
        return withSchema(readSchema, StructTypeVisitor.INSTANCE);
    }

    /** Materialize a scan from this builder. Consumes the builder. */
    @Override
    public ScanImpl build() {
        if (!consumed.markConsumed()) {
            throw new IllegalStateException(
                getClass().getSimpleName() + " already consumed (build/close called once)");
        }
        ScanImpl scan = null;
        try (UpcallGuard trap = new UpcallGuard()) {
            ExternResultHandleSharedScan rawResult =
                new ExternResultHandleSharedScan(FfiRuntime.runtime());
            engine.withHandle(engineHandle -> {
                builderHandle.consumeVoid(
                    builder -> ScanBuilderFFI.buildRaw(builder, engineHandle, rawResult));
                return null;
            });
            trap.rethrowIfPresent("build");
            Pointer scanPointer =
                KernelErrors.unwrapEngineHandleResult("scan_builder_build", engine, rawResult);
            scan = wrapBuiltScan(scanPointer);
        } catch (RuntimeException | Error t) {
            ResourceCleanup.closeSuppressing(scan, t);
            ResourceCleanup.closeSuppressing(builderHandle, t);
            throw t;
        }
        return scan;
    }

    /** Release the builder if {@link #build} hasn't been called. Idempotent. */
    @Override
    public void close() {
        if (consumed.markConsumed()) {
            try {
                builderHandle.close();
            } catch (Throwable e) {
                throw new MemoryCleanupException(
                    "Error freeing scan builder: " + e.getMessage(), e);
            }
        }
    }

    // === Handle replacement =================================================

    private static ExternResultHandleExclusiveScanBuilder newMutatorResult() {
        return new ExternResultHandleExclusiveScanBuilder(FfiRuntime.runtime());
    }

    private Pointer decodeReplacement(
            String operation,
            UpcallGuard guard,
            ExternResultHandleExclusiveScanBuilder result) {
        return consumeOnFailure(() -> decodeReplacementResult(operation, guard, result));
    }

    private Pointer consumeOnFailure(Supplier<Pointer> decode) {
        try {
            return decode.get();
        } catch (RuntimeException | Error failure) {
            consumed.markConsumed();
            throw failure;
        }
    }

    private static Pointer decodeReplacementResult(
            String operation,
            UpcallGuard guard,
            ExternResultHandleExclusiveScanBuilder result) {
        Pointer replacement = null;
        Throwable ffiFailure = null;
        try {
            replacement = KernelErrors.unwrapHandle("scan_builder", result);
        } catch (RuntimeException | Error failure) {
            ffiFailure = failure;
        }

        try {
            guard.rethrowIfPresent(operation);
        } catch (RuntimeException | Error upcallFailure) {
            if (replacement != null && replacement.address() != 0) {
                try {
                    FfiRuntime.lib().free_scan_builder(replacement);
                } catch (Throwable cleanupFailure) {
                    upcallFailure.addSuppressed(cleanupFailure);
                }
            }
            if (ffiFailure != null) {
                upcallFailure.addSuppressed(ffiFailure);
            }
            throw upcallFailure;
        }
        if (ffiFailure instanceof RuntimeException runtimeFailure) {
            throw runtimeFailure;
        }
        if (ffiFailure instanceof Error error) {
            throw error;
        }
        return replacement;
    }

    /** Install the replacement returned by an infallible kernel builder transformation. */
    private void replaceBuilder(String operation, Function<Pointer, Pointer> transform) {
        builderHandle.replace(transform, replacement -> {
            if (replacement == null) {
                consumed.markConsumed();
                throw new IllegalStateException(
                    getClass().getSimpleName() + "." + operation
                        + " returned a NULL builder handle; the builder is no longer usable");
            }
            return replacement;
        });
    }

    // === FFI hooks ==========================================================

    private ScanImpl wrapBuiltScan(Pointer scanPtr) {
        OwnedHandle<Pointer> scanOwner = OwnedHandle.acquire(
            scanPtr, FfiRuntime.lib()::free_scan, "kernel scan handle");
        return ResourceCleanup.wrapOwned(scanOwner, () ->
            new ScanImpl(scanOwner, engine));
    }

}
