package delta.io.unified.internal.ffi;

import delta.io.unified.UpdateTableTransactionBuilder;
import delta.io.unified.commit.Committer;
import delta.io.unified.exceptions.APIException;

import jnr.ffi.Pointer;

import java.util.Objects;

/** Owns an update-table builder until it is explicitly built or closed. */
public final class UpdateTableTransactionBuilderImpl implements UpdateTableTransactionBuilder {
    private final OwnedHandle<Pointer> builderHandle;
    private final EngineImpl engine;
    private String applicationId;
    private long transactionVersion;

    UpdateTableTransactionBuilderImpl(OwnedHandle<Pointer> builderHandle, EngineImpl engine) {
        this.builderHandle = Objects.requireNonNull(builderHandle, "builderHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    /**
     * Creates an owned builder from a borrowed native snapshot. The engine remains caller-owned.
     *
     * @param engine engine retained for configuration and construction
     * @param snapshotHandle valid borrowed snapshot handle
     * @param engineInfo immutable connector information
     * @param operation immutable operation recorded in commit information
     * @param dataChange immutable logical data-change intent
     * @return an owned builder retaining the native snapshot
     */
    public static UpdateTableTransactionBuilderImpl create(
            EngineImpl engine, Pointer snapshotHandle, String engineInfo, String operation,
            boolean dataChange) {
        Objects.requireNonNull(engineInfo, "engineInfo");
        Objects.requireNonNull(operation, "operation");
        OwnedHandle<Pointer> owner =
                engine.withHandle(handle -> UpdateTableFFI.create(
                        engine, handle, snapshotHandle, engineInfo, operation, dataChange));
        return ResourceCleanup.wrapOwned(
                owner, () -> new UpdateTableTransactionBuilderImpl(owner, engine));
    }

    @Override
    public synchronized UpdateTableTransactionBuilderImpl withTransactionId(
            String applicationId, long transactionVersion) {
        ensureUsable();
        this.applicationId = Objects.requireNonNull(applicationId, "applicationId");
        this.transactionVersion = transactionVersion;
        return this;
    }

    @Override
    public synchronized TransactionImpl build() {
        return buildInternal(engine, null);
    }

    @Override
    public synchronized TransactionImpl buildWithCommitter(Committer committer) {
        return buildInternal(engine, CommitterImpl.handle(committer));
    }

    /** Builds with a caller-selected execution engine and consumes a typed committer. */
    public synchronized TransactionImpl buildWithCommitter(
            EngineImpl executionEngine, Committer committer) {
        return buildInternal(Objects.requireNonNull(executionEngine, "executionEngine"),
            CommitterImpl.handle(committer));
    }

    /**
     * Builds with an owned native committer. Native entry consumes both owners, even on failure.
     *
     * @param committer owned native committer, retained by the caller until native entry
     * @return an owned transaction
     * @throws delta.io.unified.exceptions.RustException if native validation fails
     */
    public synchronized TransactionImpl buildWithCommitter(OwnedHandle<Pointer> committer) {
        Objects.requireNonNull(committer, "committer");
        return buildInternal(engine, committer);
    }

    /**
     * Builds using the supplied execution engine, including after the construction engine closes.
     * The transaction identifier is staged in Java and applied using this execution engine.
     * Native entry consumes the builder on success and failure; both engines remain caller-owned.
     *
     * @param executionEngine engine used for validation and retained by the transaction
     * @return an owned transaction
     * @throws delta.io.unified.exceptions.RustException if native validation fails
     */
    public synchronized TransactionImpl buildWithEngine(EngineImpl executionEngine) {
        return buildInternal(Objects.requireNonNull(executionEngine, "executionEngine"), null);
    }

    /**
     * Builds with the supplied execution engine and an owned native committer. Native entry
     * consumes both owners on success and failure; the engines remain caller-owned.
     *
     * @param executionEngine engine used for validation and retained by the transaction
     * @param committer owned native committer, retained by the caller until native entry
     * @return an owned transaction
     * @throws delta.io.unified.exceptions.RustException if native validation fails
     */
    public synchronized TransactionImpl buildWithCommitter(
            EngineImpl executionEngine, OwnedHandle<Pointer> committer) {
        return buildInternal(Objects.requireNonNull(executionEngine, "executionEngine"),
                Objects.requireNonNull(committer, "committer"));
    }

    /** Returns whether this builder still owns its native handle. */
    public synchronized boolean ownsPointer() {
        return builderHandle.ownsPointer();
    }

    @Override
    public synchronized void close() {
        builderHandle.close();
    }

    private TransactionImpl buildInternal(
            EngineImpl executionEngine, OwnedHandle<Pointer> committer) {
        ensureUsable();
        return executionEngine.withHandle(handle -> {
            if (applicationId != null) {
                UpdateTableFFI.withTransactionId(
                        builderHandle, executionEngine, handle, applicationId, transactionVersion);
            }
            OwnedHandle<Pointer> transaction =
                    UpdateTableFFI.build(executionEngine, handle, builderHandle, committer);
            return ResourceCleanup.wrapOwned(transaction,
                    () -> new TransactionImpl(transaction, executionEngine));
        });
    }

    private void ensureUsable() {
        if (!builderHandle.ownsPointer()) {
            throw new APIException("Update-table transaction builder has been closed or consumed");
        }
    }
}
