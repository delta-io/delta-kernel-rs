package delta.io.unified.internal.ffi;

import delta.io.unified.CloseableIterator;
import delta.io.unified.CommitFileStatus;
import java.util.NoSuchElementException;
import java.util.Objects;
import jnr.ffi.Pointer;

/** Owns a kernel commit-file iterator; yielded values are copies that outlive it. */
public final class CommitFileStatusIteratorImpl implements CloseableIterator<CommitFileStatus> {
    private final OwnedHandle<Pointer> iterHandle;
    private final EngineImpl engine;
    private boolean closed;
    private boolean done;
    private CommitFileStatus prefetched;

    public CommitFileStatusIteratorImpl(OwnedHandle<Pointer> iterHandle, EngineImpl engine) {
        this.iterHandle = Objects.requireNonNull(iterHandle, "iterHandle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) {
            throw new IllegalStateException("CommitFileStatusIteratorImpl is closed");
        }
        if (prefetched != null) {
            return true;
        }
        if (done) {
            return false;
        }
        if (engine.isClosed()) {
            throw new IllegalStateException(
                "Commit-files iterator advanced after the engine was closed; keep the engine "
                    + "open until after the iterator drains.");
        }
        try {
            prefetched = iterHandle.borrowExclusive(
                iter -> CommitRangeFFI.commitFilesNext(iter, engine));
        } catch (RuntimeException | Error error) {
            done = true;
            throw error;
        }
        if (prefetched == null) {
            done = true;
            return false;
        }
        return true;
    }

    @Override
    public synchronized CommitFileStatus next() {
        if (!hasNext()) {
            throw new NoSuchElementException("CommitFileStatusIteratorImpl has no more elements");
        }
        CommitFileStatus next = prefetched;
        prefetched = null;
        return next;
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        prefetched = null;
        iterHandle.close();
    }
}
