package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.OwnedHandle;

import delta.io.unified.CommitActions;
import delta.io.unified.helpers.arrow.ArrowBatch;
import delta.io.unified.engine.Engine;
import delta.io.unified.CloseableIterator;

import jnr.ffi.Pointer;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import delta.io.unified.exceptions.MemoryCleanupException;

/**
 * FFI-backed {@link CommitActions} wrapping one {@code SharedCommitAction} handle, owned here and
 * freed in {@link #close()}. Version and timestamp are captured eagerly so the accessors survive
 * close. Each {@link #actions()} opens a fresh {@link ActionBatchIteratorImpl} (the kernel only
 * borrows the handle and re-reads per call), which owns and frees its own read-iter handle; this
 * class holds no batch state.
 */
public final class CommitActionsImpl implements CommitActions {

    /** Owned kernel {@code SharedCommitAction} handle. */
    private final OwnedHandle<Pointer> commitActionHandle;

    private final EngineImpl engine;

    /** Eagerly captured so the accessors keep working after {@link #close()} frees the handle. */
    private final long version;
    private final long timestamp;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * Construct a commit-actions wrapper. Ownership of {@code commitActionHandle} (a
     * {@code SharedCommitAction}) transfers here; it is freed via {@link #close()}. Version and
     * timestamp are read eagerly off the live handle. Ownership transfers only after this
     * constructor returns successfully.
     */
    public CommitActionsImpl(OwnedHandle<Pointer> commitActionHandle, EngineImpl engine) {
        this.commitActionHandle =
            Objects.requireNonNull(commitActionHandle, "commitActionHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.version = this.commitActionHandle.borrow(CommitRangeFFI::actionVersion);
        this.timestamp = this.commitActionHandle.borrow(CommitRangeFFI::actionTimestamp);
    }

    @Override
    public long version() {
        return version;
    }

    @Override
    public long timestamp() {
        return timestamp;
    }

    @Override
    public synchronized CloseableIterator<ArrowBatch> actions() {
        if (closed.get()) {
            throw new IllegalStateException(
                "CommitActionsImpl.actions() called on a closed instance");
        }
        if (engine.isClosed()) {
            throw new IllegalStateException(
                "CommitActionsImpl.actions() called after the engine was closed; the kernel "
                    + "pointer this commit calls into has been freed. Keep the engine open until "
                    + "after the commit's actions are read.");
        }
        // The kernel borrows the commit action and issues a fresh read each call, so open a new
        // file-read iterator per call. The returned ActionBatchIteratorImpl owns and frees that handle.
        Pointer readIter = commitActionHandle.borrow(action ->
            engine.withHandle(engineHandle ->
                CommitRangeFFI.actionGetActions(action, engine, engineHandle)));
        OwnedHandle<Pointer> readIterOwner = OwnedHandle.acquire(
            readIter, FfiRuntime.lib()::free_read_result_iter,
            "kernel action-batch iterator handle");
        return ResourceCleanup.wrapOwned(readIterOwner,
            () -> new ActionBatchIteratorImpl(readIterOwner, engine));
    }

    @Override
    public synchronized void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            commitActionHandle.close();
        } catch (Throwable t) {
            throw new MemoryCleanupException(
                "Error closing CommitActionsImpl: " + t.getMessage(), t);
        }
    }
}
