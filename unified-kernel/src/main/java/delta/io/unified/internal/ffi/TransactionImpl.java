package delta.io.unified.internal.ffi;

import delta.io.unified.ColumnDefault;
import delta.io.unified.CommittedTransaction;
import delta.io.unified.DeletionVectorDescriptor;
import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.internal.ffi.bindings.*;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Function;

/** Owns the kernel update transaction, including consuming mutations and engine-data transfers. */
public final class TransactionImpl implements delta.io.unified.Transaction, HandleAccess {
    private final OwnedHandle<Pointer> txnHandle;
    private final EngineImpl engine;

    public TransactionImpl(OwnedHandle<Pointer> owner, EngineImpl engine) {
        this.txnHandle = Objects.requireNonNull(owner, "owner");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    public synchronized boolean ownsPointer() {
        return txnHandle.ownsPointer();
    }

    private synchronized OwnedHandle<Pointer> transactionHandle() {
        checkUsable();
        return txnHandle;
    }

    public void withExclusiveHandle(Consumer<Pointer> operation) {
        transactionHandle().borrowExclusiveVoid(operation);
    }

    private void checkUsable() {
        if (!ownsPointer()) {
            throw new APIException("Transaction has been closed or consumed");
        }
    }

    @Override public <R> R withHandle(Function<Pointer, R> operation) {
        return transactionHandle().borrow(operation);
    }

    @Override
    public synchronized void close() {
        txnHandle.close();
    }

    @Override public CommittedTransaction commitWithResult() {
        checkUsable();
        return engine.withHandle(this::rawCommit);
    }

    @Override public void addFiles(delta.io.unified.EngineData data) {
        checkUsable();
        ((EngineDataImpl) data).addFiles(this::addFilesData);
    }

    @Override public void removeFiles(delta.io.unified.EngineData data, boolean[] selection) {
        checkUsable();
        engine.withHandle(handle -> {
            ((EngineDataImpl) data).removeFiles(this::removeFilesData, handle, selection);
            return null;
        });
    }
    @Override
    public void withOperationMetrics(Map<String, String> metrics) {
        checkUsable();
        engine.withHandle(engineHandle -> {
            try (FfiScope scope = FfiScope.confined()) {
                var input =
                    FfiConverterUtils.writeNullableMap(scope, FfiRuntime.runtime(), metrics);
                var result =
                    new ExternResultHandleExclusiveUpdateTableTransaction(FfiRuntime.runtime());
                replaceTxn("update_table_txn_with_operation_metrics", transaction -> {
                    FfiRuntime.lib().kernel_update_table_txn_with_operation_metrics(
                        transaction, Struct.getMemory(input), engineHandle, result);
                    return result;
                });
            }
            return null;
        });
    }

    @Override
    public void withDomainMetadataAdded(String domain, String configuration) {
        checkUsable();
        Objects.requireNonNull(domain, "domain");
        Objects.requireNonNull(configuration, "configuration");
        try {
            replaceTxnViaDomainMetadata(domain, configuration, /* remove = */ false);
        } catch (RustException e) {
            throw e;
        }
    }

    @Override
    public void withDomainMetadataRemoved(String domain) {
        checkUsable();
        Objects.requireNonNull(domain, "domain");
        try {
            replaceTxnViaDomainMetadata(domain, /* configuration = */ null, /* remove = */ true);
        } catch (RustException e) {
            throw e;
        }
    }

    @Override
    public void withRootManifestFile(String path, long lastModified, long size) {
        checkUsable();
        Objects.requireNonNull(path, "path");
        if (size < 0) {
            throw new IllegalArgumentException("Root manifest size must be nonnegative");
        }
        engine.withHandle(engineHandle -> {
            try (FfiScope scope = FfiScope.confined()) {
                ScopedPointer pathBuffer = scope.allocUtf8(path);
                ExternResultHandleExclusiveUpdateTableTransaction result =
                    new ExternResultHandleExclusiveUpdateTableTransaction(FfiRuntime.runtime());
                replaceTxn("update_table_txn_with_root_manifest_file", transaction -> {
                    FfiRuntime.lib().kernel_update_table_txn_with_root_manifest_file(
                        transaction, pathBuffer.pointer(), pathBuffer.size(),
                        lastModified, size, engineHandle, result);
                    return result;
                });
            }
            return null;
        });
    }

    @Override
    public void withRowTrackingHighWaterMark(long highWaterMark) {
        checkUsable();
        try {
            replaceTxnViaRowTrackingHighWaterMark(highWaterMark);
        } catch (RustException e) {
            throw e;
        }
    }

    @Override
    public Map<String, ColumnDefault> topLevelColumnDefaults() {
        checkUsable();
        return this.engine.withHandle(this::loadTopLevelColumnDefaults);
    }

    @Override
    public void ackColumnDefaults() {
        checkUsable();
        rawAckColumnDefaults();
    }

    private Map<String, ColumnDefault> loadTopLevelColumnDefaults(Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        Map<String, ColumnDefault> defaults = new LinkedHashMap<>();
        UpcallGuard guard = new UpcallGuard();
        ColumnDefaultVisitor visitor = (ctx, namePtr, nameLen, rawSqlPtr, rawSqlLen) ->
            guard.run(() -> defaults.put(
                FfiStrings.readUtf8(namePtr, nameLen),
                new ColumnDefault(FfiStrings.readUtf8(rawSqlPtr, rawSqlLen))));

        ExternResultUsize result = new ExternResultUsize(runtime);
        transactionHandle()
                .borrowVoid(txn -> {
                    guard.invoke(
                            "update_table_txn_visit_top_level_column_defaults",
                            () -> lib.kernel_update_table_txn_visit_top_level_column_defaults(
                                    txn, engineHandle, null, visitor, result),
                            visitor);
                });
        long visited =
                KernelErrors.unwrapEngineResult(
                        "update_table_txn_visit_top_level_column_defaults", this.engine, result);
        // Sanity-check the native visitor contract: every reported default should invoke the
        // callback exactly once, and top-level logical column names are unique in a schema.
        if (visited != defaults.size()) {
            throw new IllegalStateException(
                    String.format(
                            "update_table_txn_visit_top_level_column_defaults reported %d defaults"
                                + " but the visitor collected %d",
                            visited, defaults.size()));
        }
        return Collections.unmodifiableMap(defaults);
    }

    /**
     * Call a consume-and-return domain-metadata FFI and swap the transaction handle for the
     * returned handle. On Err the kernel has consumed the input and no replacement exists.
     * {@link OwnedHandle#replace} disarms the owner, so later transaction operations derive the
     * transaction-specific invalidation error from the handle's ownership state.
     */
    private void replaceTxnViaDomainMetadata(
            String domain, String configuration, boolean remove) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        String operation = remove ? "with_domain_metadata_removed" : "with_domain_metadata";

        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer domainBuf = scope.allocUtf8(domain);
            ScopedPointer configBuf = remove ? null : scope.allocUtf8(configuration);
            ExternResultHandleExclusiveUpdateTableTransaction result =
                    new ExternResultHandleExclusiveUpdateTableTransaction(runtime);

            engine.withHandle(
                    engineHandle -> {
                        replaceTxn(
                                operation,
                                pointer -> {
                                    if (remove) {
                                        lib.kernel_update_table_txn_with_domain_metadata_removed(
                                                pointer,
                                                domainBuf.pointer(),
                                                domainBuf.size(),
                                                engineHandle,
                                                result);
                                    } else {
                                        lib.kernel_update_table_txn_with_domain_metadata(
                                                pointer,
                                                domainBuf.pointer(),
                                                domainBuf.size(),
                                                configBuf.pointer(),
                                                configBuf.size(),
                                                engineHandle,
                                                result);
                                    }
                                    return result;
                                });
                        return null;
                    });
        }
    }

    private void replaceTxnViaRowTrackingHighWaterMark(long highWaterMark) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleExclusiveUpdateTableTransaction result =
                new ExternResultHandleExclusiveUpdateTableTransaction(runtime);

        engine.withHandle(
                engineHandle -> {
                    replaceTxn(
                            "with_row_tracking_high_water_mark",
                            pointer -> {
                                lib.kernel_update_table_txn_with_row_tracking_high_water_mark(
                                        pointer, highWaterMark, engineHandle, result);
                                return result;
                            });
                    return null;
                });
    }

    private void replaceTxn(
            String operation,
            Function<Pointer, ExternResultHandleExclusiveUpdateTableTransaction> downcall) {
        transactionHandle()
                .replace(
                        downcall,
                        rawResult ->
                                KernelErrors.unwrapEngineHandleResult(
                                        operation, engine, rawResult));
    }

    public void replaceTxnForTest(
            String operation,
            Function<Pointer, ExternResultHandleExclusiveUpdateTableTransaction> downcall) {
        checkUsable();
        try {
            replaceTxn(operation, downcall);
        } catch (RustException e) {
            throw e;
        }
    }

    /** Infallible acknowledgment; the transaction handle stays live for later writes or commit. */
    private void rawAckColumnDefaults() {
        transactionHandle()
                .borrowExclusiveVoid(FfiRuntime.lib()::update_table_txn_ack_column_defaults);
    }

    /**
     * Commit body. Marks the transaction invalid immediately after {@code
     * kernel_update_table_txn_commit} returns. Rust consumes the handle on both OK and ERR.
     */
    private CommittedTransaction rawCommit(Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();

        ExternResultHandleExclusiveCommittedTransaction result =
            new ExternResultHandleExclusiveCommittedTransaction(runtime);
        transactionHandle()
                .consumeVoid(
                        pointer ->
                                lib.kernel_update_table_txn_commit(pointer, engineHandle, result));
        return CommittedTransactionImpl.fromOwnedPointer(
            KernelErrors.unwrapEngineHandleResult("commit", engine, result), engine, txnHandle);
    }

    // === Package-private FFI hooks for EngineDataImpl =========================

    /**
     * Hand a kernel-side {@code HandleExclusiveEngineData} to the transaction's add-files
     * accumulator. The kernel takes ownership of the data handle unconditionally (even on failure
     * inside {@code update_table_txn_add_files}). Called from {@link
     * EngineDataImpl#addFiles(TransactionImpl)} so the impl mediates the FFI call rather than
     * exposing the raw txn pointer.
     */
    public void addFilesData(OwnedHandle<Pointer> dataHandle) {
        transactionHandle()
                .borrowExclusiveVoid(
                        txn ->
                                dataHandle.consumeVoid(
                                        handle ->
                                                FfiRuntime.lib()
                                                        .update_table_txn_add_files(txn, handle)));
    }

    /**
     * Hand a kernel-side {@code HandleExclusiveEngineData} to the
     * transaction's remove-files accumulator. The kernel consumes the
     * data handle unconditionally; {@code selectionVector} may be
     * {@code null}/empty (treated as "select all rows"). Called from
     * {@link EngineDataImpl#removeFiles(TransactionImpl, Pointer, boolean[])}
     * so the impl mediates the FFI call rather than exposing the raw
     * txn pointer.
     */
    public void removeFilesData(
            OwnedHandle<Pointer> dataHandle, Pointer engineHandle,
            Pointer svPtr, long svLen) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();

        ExternResultBool res = new ExternResultBool(runtime);
        transactionHandle()
                .borrowExclusiveVoid(
                        txn ->
                                dataHandle.consumeVoid(
                                        handle ->
                                                lib.kernel_update_table_txn_remove_files(
                                                        txn,
                                                        handle,
                                                        svPtr,
                                                        svLen,
                                                        engineHandle,
                                                        res)));
        KernelErrors.unwrapEngineResult("update_table_txn_remove_files", engine, res);
        // The bool itself isn't meaningful for update_table_txn_remove_files; just "ok".
    }

    @Override
    public void updateDeletionVectors(Map<String, DeletionVectorDescriptor> updates,
            delta.io.unified.Scan scan) {
        checkUsable();
        engine.withHandle(handle -> {
            applyDvUpdates(updates, (ScanImpl) scan, handle);
            return null;
        });
    }

    private void applyDvUpdates(
            Map<String, DeletionVectorDescriptor> dvUpdates,
            ScanImpl kernelScan, Pointer engineHandle) {

        // Map + iter are consumed unconditionally by the FFI call. Sequence setup so a
        // pre-FFI throw frees what we have already allocated.
        try (DeletionVectorMapHandle descriptorMap = DeletionVectorMapHandle.create()) {
            for (Map.Entry<String, DeletionVectorDescriptor> entry : dvUpdates.entrySet()) {
                try (DeletionVectorHandle descriptor =
                        DeletionVectorHandle.create(entry.getValue(), engine, engineHandle)) {
                    descriptorMap.insert(entry.getKey(), descriptor, engine, engineHandle);
                }
            }

            // Init the iter only after every descriptor is inserted; an insert failure
            // must not leak it.
            try (OwnedHandle<Pointer> scanIterHandle = OwnedHandle.acquire(
                    kernelScan.withHandle(scanHandle ->
                        ScanFFI.scanMetadataIterInit(engine, engineHandle, scanHandle)),
                    FfiRuntime.lib()::free_scan_metadata_iter,
                    "kernel scan-metadata iterator handle")) {
                transactionHandle()
                        .borrowExclusiveVoid(
                                txn ->
                                        descriptorMap.transferToTransaction(
                                                txn, scanIterHandle, engine, engineHandle));
            }
        }
    }

}
