package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.OwnedHandle;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import delta.io.unified.exceptions.APIException;
import delta.io.unified.exceptions.RustException;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveCommittedTransaction;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.CreateTableTransaction;
import delta.io.unified.CommittedTransaction;

/**
 * FFI implementation of the CREATE TABLE transaction. Wraps a Rust
 * {@code ExclusiveCreateTableTransaction} handle obtained from
 * {@code create_table_txn_builder_build}; the handle is consumed by
 * {@link #commit(Engine)} or freed by {@link #close}.
 *
 * <p>CREATE TABLE is metadata-only on this backend, so the
 * {@link CloseableIterable}-flavored commit accepts only empty
 * data-action iterables. {@link #addFiles}, {@link #getTransactionState},
 * {@link #updateDeletionVectors}, and {@link #setDataChange}{@code (false)} all
 * throw. User-controlled domain metadata can be staged through
 * {@link #withDomainMetadataAdded(String, String)}.
 */
public final class CreateTableTransactionImpl
        implements CreateTableTransaction {

    private final OwnedHandle<Pointer> txnHandle;
    private final EngineImpl engine;

    /** Blocks a second commit; reset only when failure precedes native consumption. */
    private final AtomicBoolean committed = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public CreateTableTransactionImpl(OwnedHandle<Pointer> txnHandle, EngineImpl engine) {
        this.txnHandle = Objects.requireNonNull(txnHandle, "txnHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public void withOperationMetrics(Map<String, String> metrics) {
        checkUsable();
        engine.withHandle(engineHandle -> {
            try (FfiScope scope = FfiScope.confined()) {
                var input =
                    FfiConverterUtils.writeNullableMap(scope, FfiRuntime.runtime(), metrics);
                var result =
                    new ExternResultHandleExclusiveCreateTableTransaction(FfiRuntime.runtime());
                replaceTxn("create_table_txn_with_operation_metrics", transaction -> {
                    FfiRuntime.lib().kernel_create_table_txn_with_operation_metrics(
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

        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined()) {
            ScopedPointer domainBuf = scope.allocUtf8(domain);
            ScopedPointer configBuf = scope.allocUtf8(configuration);
            ExternResultHandleExclusiveCreateTableTransaction result =
                new ExternResultHandleExclusiveCreateTableTransaction(runtime);

            engine.withHandle(engineHandle -> {
                replaceTxn("create_table_txn_with_domain_metadata", handle -> {
                    lib.kernel_create_table_txn_with_domain_metadata(
                        handle,
                        domainBuf.pointer(), domainBuf.size(),
                        configBuf.pointer(), configBuf.size(),
                        engineHandle, result);
                    return result;
                });
                return null;
            });
        } catch (RustException e) {
            throw e;
        }
    }

    @Override
    public CommittedTransaction commitWithResult() {
        checkUsable();
        if (!committed.compareAndSet(false, true)) {
            throw new APIException("CreateTableTransaction has already been committed");
        }
        try {
            return rawCommit();
        } finally {
            if (txnHandle.ownsPointer()) {
                // Pre-FFI throw: kernel never saw the handle. Flip committed
                // back so close() frees the still-live handle.
                committed.set(false);
            }
        }
    }

    private CommittedTransaction rawCommit() {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleExclusiveCommittedTransaction res =
            new ExternResultHandleExclusiveCommittedTransaction(runtime);
        try {
            return engine.withHandle(engineHandle -> {
                txnHandle.consumeVoid(
                    handle -> lib.kernel_create_table_txn_commit(handle, engineHandle, res));
                return CommittedTransactionImpl.fromOwnedPointer(
                    KernelErrors.unwrapEngineHandleResult("create_table_txn_commit", engine, res),
                    engine, txnHandle);
            });
        } catch (RustException e) {
            throw e;
        } catch (Exception t) {
            throw new APIException(t.getMessage(), t);
        }
    }

    private void replaceTxn(
            String operation,
            Function<Pointer, ExternResultHandleExclusiveCreateTableTransaction> downcall) {
        try {
            txnHandle.replace(
                downcall, rawResult -> KernelErrors.unwrapEngineHandleResult(operation, engine, rawResult));
        } catch (RustException e) {
            throw e;
        }
    }

    public void replaceTxnForTest(
            String operation,
            Function<Pointer, ExternResultHandleExclusiveCreateTableTransaction> downcall) {
        checkUsable();
        replaceTxn(operation, downcall);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            try {
                txnHandle.close();
            } catch (Throwable ignored) {
                // best-effort close
            }
        }
    }

    private void checkUsable() {
        if (closed.get()) {
            throw new APIException("CreateTableTransaction has already been closed");
        }
        if (committed.get()) {
            throw new APIException("CreateTableTransaction has already been committed");
        }
        if (!txnHandle.ownsPointer()) {
            throw new APIException(
                "CreateTableTransaction is no longer usable after a failed kernel call "
                    + "consumed its handle");
        }
    }

}
