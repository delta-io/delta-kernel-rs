package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveUpdateTableTransaction;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveUpdateTableTransactionBuilder;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.KernelUpdateTableOperation;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

import jnr.ffi.Pointer;

import java.util.function.Function;
import java.lang.ref.Reference;

final class UpdateTableFFI {
    private UpdateTableFFI() {}

    static OwnedHandle<Pointer> create(
            EngineImpl engine, Pointer engineHandle, Pointer snapshotHandle,
            String engineInfo, String operation, boolean dataChange) {
        DeltaKernelLib lib = FfiRuntime.lib();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer info = scope.allocUtf8OrEmpty(engineInfo);
            ExternResultHandleExclusiveUpdateTableTransactionBuilder result =
                    new ExternResultHandleExclusiveUpdateTableTransactionBuilder(
                            FfiRuntime.runtime());
            Integer known = knownOperation(operation);
            if (known != null) {
                lib.kernel_new_update_table_txn_builder(
                        snapshotHandle, known, info.pointer(), info.size(), dataChange,
                        engineHandle, result);
            } else {
                ScopedPointer name = scope.allocUtf8OrEmpty(operation);
                lib.kernel_new_update_table_txn_builder_with_custom_operation(
                        snapshotHandle, name.pointer(), name.size(), info.pointer(), info.size(),
                        dataChange, engineHandle, result);
            }
            Pointer pointer = KernelErrors.unwrapEngineHandleResult(
                    "new_update_table_txn_builder", engine, result);
            return OwnedHandle.acquire(pointer, lib::free_update_table_txn_builder,
                    "kernel update-table transaction builder");
        }
    }

    static void withTransactionId(
            OwnedHandle<Pointer> builder, EngineImpl engine, Pointer engineHandle,
            String applicationId, long transactionVersion) {
        DeltaKernelLib lib = FfiRuntime.lib();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer applicationBytes = scope.allocUtf8(applicationId);
            ExternResultHandleExclusiveUpdateTableTransactionBuilder identifierResult =
                    new ExternResultHandleExclusiveUpdateTableTransactionBuilder(
                            FfiRuntime.runtime());
            replaceWithEngineHandle(
                    builder, engine, "update_table_txn_builder_with_transaction_id",
                    pointer -> {
                        lib.kernel_update_table_txn_builder_with_transaction_id(
                                pointer,
                                applicationBytes.pointer(),
                                applicationBytes.size(),
                                transactionVersion,
                                engineHandle,
                                identifierResult);
                        return identifierResult;
                    });
        }
    }

    private static void replaceWithEngineHandle(
            OwnedHandle<Pointer> builder, EngineImpl engine, String operation,
            Function<Pointer, ExternResultHandleExclusiveUpdateTableTransactionBuilder> downcall) {
        builder.replace(downcall,
                result -> KernelErrors.unwrapEngineHandleResult(operation, engine, result));
    }

    static OwnedHandle<Pointer> build(
            EngineImpl engine,
            Pointer engineHandle,
            OwnedHandle<Pointer> builder,
            OwnedHandle<Pointer> committer) {
        DeltaKernelLib lib = FfiRuntime.lib();
        ExternResultHandleExclusiveUpdateTableTransaction result =
                new ExternResultHandleExclusiveUpdateTableTransaction(FfiRuntime.runtime());
        String operation;
        if (committer == null) {
            operation = "update_table_txn_builder_build";
            builder.consumeVoid(
                    pointer ->
                            lib.kernel_update_table_txn_builder_build(
                                    pointer, engineHandle, result));
        } else {
            operation = "update_table_txn_builder_build_with_committer";
            builder.consumeWith(
                    committer,
                    (builderPointer, committerPointer) -> {
                        lib.kernel_update_table_txn_builder_build_with_committer(
                                builderPointer, engineHandle, committerPointer, result);
                        return null;
                    });
        }
        Pointer transaction = KernelErrors.unwrapEngineHandleResult(operation, engine, result);
        return OwnedHandle.acquire(
                transaction, pointer -> {
                    try {
                        lib.free_update_table_txn(pointer);
                    } finally {
                        Reference.reachabilityFence(committer);
                    }
                }, "kernel update-table transaction");
    }

    private static Integer knownOperation(String operation) {
        return switch (operation) {
            case "WRITE" -> KernelUpdateTableOperation.KernelUpdateTableOperationWrite;
            case "STREAMING UPDATE" ->
                    KernelUpdateTableOperation.KernelUpdateTableOperationStreamingUpdate;
            case "ALTER TABLE" -> KernelUpdateTableOperation.KernelUpdateTableOperationAlterTable;
            case "DELETE" -> KernelUpdateTableOperation.KernelUpdateTableOperationDelete;
            case "UPDATE" -> KernelUpdateTableOperation.KernelUpdateTableOperationUpdate;
            case "MERGE" -> KernelUpdateTableOperation.KernelUpdateTableOperationMerge;
            case "OPTIMIZE" -> KernelUpdateTableOperation.KernelUpdateTableOperationOptimize;
            default -> null;
        };
    }
}
