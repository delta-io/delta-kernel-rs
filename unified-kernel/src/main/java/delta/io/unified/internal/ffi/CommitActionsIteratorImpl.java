package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.OwnedHandle;


import delta.io.unified.CommitActions;
import delta.io.unified.CloseableIterator;

import jnr.ffi.Pointer;

import java.util.NoSuchElementException;
import java.util.Objects;


/**
 * FFI-backed iterator over a {@code CommitRange}'s commits. Drives the kernel's
 * {@code commit_range_commits_next} and yields one {@link CommitActionsImpl} per commit. Follows
 * {@link ScanMetadataIteratorImpl}'s prefetch / close / error-chaining discipline.
 *
 * <h2>Handle ownership</h2>
 *
 * <ul>
 *   <li>The {@code SharedCommitActionsIterator} handle is owned here and freed exactly once in
 *       {@link #close()} via {@code free_commit_actions_iter}.
 *   <li>Each {@code SharedCommitAction} that {@code commit_range_commits_next} produces is
 *       independently owned by the {@link CommitActionsImpl} that wraps it, which frees it on its
 *       own {@code close()}. Advancing this outer iterator therefore does NOT invalidate
 *       previously yielded commit actions, and this iterator does not close them.
 * </ul>
 */
public final class CommitActionsIteratorImpl implements CloseableIterator<CommitActions> {

    /** Owned {@code SharedCommitActionsIterator} handle. */
    private final OwnedHandle<Pointer> iterHandle;
    private final EngineImpl engine;
    private boolean closed;

    private OwnedHandle<Pointer> prefetched;
    private boolean done;

    public CommitActionsIteratorImpl(OwnedHandle<Pointer> iterHandle, EngineImpl engine) {
        this.iterHandle = Objects.requireNonNull(iterHandle, "iterHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) {
            throw new IllegalStateException("CommitActionsIteratorImpl is closed");
        }
        if (prefetched != null) {
            return true;
        }
        if (done) {
            return false;
        }
        if (engine.isClosed()) {
            throw new IllegalStateException(
                "Commit-actions iterator advanced after the engine was closed; the kernel "
                    + "pointer this iterator calls into has been freed. Keep the engine open "
                    + "until after the iterator drains.");
        }
        Pointer next = iterHandle.borrowExclusive(
            iter -> CommitRangeFFI.commitsNext(iter, engine));
        if (next == null || next.address() == 0) {
            done = true;
            return false;
        }
        prefetched = OwnedHandle.acquire(
            next, FfiRuntime.lib()::free_commit_action, "kernel commit-action handle");
        return true;
    }

    @Override
    public synchronized CommitActions next() {
        if (!hasNext()) {
            throw new NoSuchElementException("CommitActionsIteratorImpl has no more elements");
        }
        OwnedHandle<Pointer> handle = prefetched;
        prefetched = null;
        return ResourceCleanup.wrapOwned(handle,
            () -> new CommitActionsImpl(handle, engine));
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        Throwable firstError = null;
        // A prefetched-but-unconsumed commit action is owned by this iterator until handed to a
        // CommitActionsImpl via next(); free it here so it does not leak.
        if (prefetched != null) {
            try {
                prefetched.close();
            } catch (Throwable t) {
                firstError = t;
            }
            prefetched = null;
        }
        try {
            iterHandle.close();
        } catch (Throwable t) {
            if (firstError != null) {
                firstError.addSuppressed(t);
            } else {
                firstError = t;
            }
        }
        if (firstError != null) {
            if (firstError instanceof RuntimeException re) {
                throw re;
            }
            if (firstError instanceof Error err) {
                throw err;
            }
            throw new RuntimeException(
                "Errored during CommitActionsIteratorImpl close: " + firstError.getMessage(),
                firstError);
        }
    }
}
