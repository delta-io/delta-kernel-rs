package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ExternResult;
import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.UpcallGuard;

import delta.io.unified.schema.StructType;
import delta.io.unified.expressions.Expression.Column;
import delta.io.unified.internal.schema.SchemaVisitor;

import java.util.List;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransactionBuilder;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.KernelStringSlice;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

/**
 * Static downcall wrappers for the kernel's {@code ExclusiveCreateTableTransactionBuilder}
 * / {@code ExclusiveCreateTableTransaction} surface used by the FFI backend.
 *
 * <p>Each wrapper encapsulates the FFI boilerplate (scope creation, UTF-8 pinning,
 * {@link ErrorCallback} allocation, ExternResult struct alloc, tag-check + exception
 * synthesis) the caller would otherwise hand-roll. The kernel's CREATE TABLE flow drives a
 * schema visitor through {@link SchemaVisitorReceiver}; the {@code EngineSchema}
 * struct is built locally inside the C shim ({@code kernel_new_create_table_txn_builder})
 * so FFI does not have to expose a function-pointer Struct field.
 *
 * <p>Each kernel call that consumes a handle takes the input handle by value and invalidates it
 * regardless of OK/Err. Callers retain ownership through fallible Java setup, transfer it when
 * the downcall returns, and decode the result afterward. Calls that return a replacement handle
 * adopt that replacement before exposing it.
 */
public final class CreateTableFFI {

    private CreateTableFFI() {}

    /**
     * Allocate a fresh kernel CREATE TABLE builder for {@code tablePath} with
     * the engine's typed {@link StructType} schema. The kernel calls back into
     * Java through the receiver to enumerate fields. Caller owns the returned
     * handle and must release it via {@link #freeBuilder} (or consume it via
     * a builder-build downcall).
     */
    public static <S> Pointer createBuilder(
            String tablePath,
            S schema,
            SchemaVisitor<S> schemaVisitor,
            String engineInfo,
            boolean dataChange,
            Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer pathPtr =
                (ScopedPointer) scope.allocUtf8(
                    tablePath);
            ScopedPointer infoPtr = (ScopedPointer) scope.allocUtf8(engineInfo);

            UpcallGuard receiverGuard = new UpcallGuard();
            SchemaVisitorReceiver<S> receiver =
                new SchemaVisitorReceiver<>(schema, schemaVisitor, receiverGuard);

            ExternResultHandleExclusiveCreateTableTransactionBuilder res =
                new ExternResultHandleExclusiveCreateTableTransactionBuilder(runtime);
            receiverGuard.downcall(
                () -> lib.kernel_new_create_table_txn_builder(
                    pathPtr.pointer(), pathPtr.size(),
                    receiver,
                    /* schema_data = */ null,
                    infoPtr.pointer(), infoPtr.size(),
                    dataChange, engineHandle,
                    res),
                receiver);

            receiverGuard.rethrowIfPresent("new_create_table_txn_builder");
            return KernelErrors.unwrapHandle("new_create_table_txn_builder", res);
        }
    }

    /**
     * Replace the owned builder with the configured builder, decoding engine errors immediately.
     * Java marshalling failures retain ownership; native errors consume the builder.
     */
    static void withTableProperty(OwnedHandle<Pointer> builder, EngineImpl engine,
            Pointer engineHandle, String key, String value) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer keyPtr = (ScopedPointer) scope.allocUtf8(key);
            // Table-property values may be empty; the key may not.
            ScopedPointer valuePtr = (ScopedPointer) scope.allocUtf8OrEmpty(value);
            ExternResultHandleExclusiveCreateTableTransactionBuilder res =
                new ExternResultHandleExclusiveCreateTableTransactionBuilder(runtime);
            builder.replace(pointer -> {
                lib.kernel_create_table_txn_builder_with_table_property(
                    pointer, keyPtr.pointer(), keyPtr.size(), valuePtr.pointer(), valuePtr.size(),
                    engineHandle, res);
                return res;
            }, result -> KernelErrors.unwrapEngineHandleResult(
                "create_table_txn_builder_with_table_property", engine, result));
        }
    }

    /**
     * Set partition columns and replace the owned builder, decoding engine errors immediately.
     * Java marshalling failures retain ownership; native errors consume the builder.
     */
    static void withPartitionColumns(OwnedHandle<Pointer> builder, EngineImpl engine,
            Pointer engineHandle, String[] columns) {
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer names = KernelStringSlice.allocArrayAllowEmptyStrings(scope, columns);
            var result = new ExternResultHandleExclusiveCreateTableTransactionBuilder(
                FfiRuntime.runtime());
            builder.replace(pointer -> {
                FfiRuntime.lib().kernel_create_table_txn_builder_with_partition_columns(
                    pointer, names.pointer(), columns.length, engineHandle, result);
                return result;
            }, res -> KernelErrors.unwrapEngineHandleResult(
                "create_table_txn_builder_with_partition_columns", engine, res));
        }
    }

    /**
     * Set clustering columns and replace the owned builder, decoding engine errors immediately.
     * Java marshalling failures retain ownership; native errors consume the builder.
     */
    static void withClusteringColumns(OwnedHandle<Pointer> builder, EngineImpl engine,
            Pointer engineHandle, List<Column> columns) {
        try (FfiScope scope = FfiScope.confined()) {
            Pointer paths = scope.allocColumnPaths(columns.stream().map(Column::path).toList());
            var result = new ExternResultHandleExclusiveCreateTableTransactionBuilder(
                FfiRuntime.runtime());
            builder.replace(pointer -> {
                FfiRuntime.lib().kernel_create_table_txn_builder_with_clustering_columns(
                    pointer, paths, columns.size(), engineHandle, result);
                return result;
            }, res -> KernelErrors.unwrapEngineHandleResult(
                "create_table_txn_builder_with_clustering_columns", engine, res));
        }
    }

    /**
     * Consume {@code builderHandle} to materialize a CREATE TABLE transaction.
     * The kernel takes ownership of the builder regardless of outcome. Callers must transfer
     * ownership after this downcall returns and before calling {@link #unwrapBuilderBuild}.
     */
    public static ExternResultHandleExclusiveCreateTableTransaction builderBuildRaw(
            Pointer builderHandle, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleExclusiveCreateTableTransaction res =
            new ExternResultHandleExclusiveCreateTableTransaction(runtime);
        lib.kernel_create_table_txn_builder_build(builderHandle, engineHandle, res);
        return res;
    }

    public static Pointer unwrapBuilderBuild(
            ExternResultHandleExclusiveCreateTableTransaction res) {
        return KernelErrors.unwrapHandle("create_table_txn_builder_build", res);
    }

    /** Decode a build result, consuming the engine's captured error on failure. */
    public static Pointer unwrapBuilderBuild(
            EngineErrorSource engine, ExternResultHandleExclusiveCreateTableTransaction res) {
        return KernelErrors.unwrapEngineHandleResult("create_table_txn_builder_build", engine, res);
    }

    /**
     * Consume {@code builderHandle} and {@code committerHandle} to materialize a CREATE TABLE
     * transaction with a catalog committer.
     *
     * <p>The kernel consumes both handles on either result. Callers must transfer both owners
     * after this downcall returns and before calling {@link #unwrapBuilderBuildWithCommitter}.
     */
    public static ExternResultHandleExclusiveCreateTableTransaction builderBuildWithCommitterRaw(
            Pointer builderHandle, Pointer committerHandle, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleExclusiveCreateTableTransaction res =
            new ExternResultHandleExclusiveCreateTableTransaction(runtime);
        lib.kernel_create_table_txn_builder_build_with_committer(
            builderHandle, engineHandle, committerHandle, res);
        return res;
    }

    public static Pointer unwrapBuilderBuildWithCommitter(
            ExternResultHandleExclusiveCreateTableTransaction res) {
        return KernelErrors.unwrapHandle("create_table_txn_builder_build_with_committer", res);
    }

    /** Decode a catalog build result, consuming the engine's captured error on failure. */
    public static Pointer unwrapBuilderBuildWithCommitter(
            EngineErrorSource engine, ExternResultHandleExclusiveCreateTableTransaction res) {
        return KernelErrors.unwrapEngineHandleResult(
                "create_table_txn_builder_build_with_committer", engine, res);
    }

    public static void freeBuilder(Pointer builderHandle) {
        FfiRuntime.lib().free_create_table_txn_builder(builderHandle);
    }

    public static void freeTransaction(Pointer txnHandle) {
        FfiRuntime.lib().free_create_table_txn(txnHandle);
    }
}
