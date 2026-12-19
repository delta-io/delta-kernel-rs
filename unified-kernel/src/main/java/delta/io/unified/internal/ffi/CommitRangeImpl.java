package delta.io.unified.internal.ffi;

import delta.io.unified.CommitActions;
import delta.io.unified.CommitFileStatus;
import delta.io.unified.CommitRange;
import delta.io.unified.CloseableIterator;
import delta.io.unified.Snapshot;
import jnr.ffi.Pointer;
import java.util.Objects;
import java.util.Set;

/** Owns a kernel commit range and borrows its engine for independently owned commit iterators. */
public final class CommitRangeImpl implements CommitRange {
    private final OwnedHandle<Pointer> handle;
    private final EngineImpl engine;

    public CommitRangeImpl(OwnedHandle<Pointer> handle, EngineImpl engine) {
        this.handle = Objects.requireNonNull(handle, "handle");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public CloseableIterator<CommitFileStatus> commitFiles() {
        Pointer pointer = handle.borrow(range -> engine.withHandle(engineHandle ->
                CommitRangeFFI.commitFiles(range, engine, engineHandle)));
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
                pointer, FfiRuntime.lib()::free_commit_files_iter,
                "kernel commit-files iterator");
        return ResourceCleanup.wrapOwned(
                owner, () -> new CommitFileStatusIteratorImpl(owner, engine));
    }

    public CloseableIterator<CommitActions> commits(int[] actionCodes) {
        Pointer pointer = handle.borrow(range -> engine.withHandle(engineHandle ->
                CommitRangeFFI.commits(range, engine, engineHandle, actionCodes)));
        return wrapCommits(pointer);
    }

    private CloseableIterator<CommitActions> wrapCommits(Pointer pointer) {
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(pointer,
                FfiRuntime.lib()::free_commit_actions_iter, "kernel commit-actions iterator");
        return ResourceCleanup.wrapOwned(owner, () -> new CommitActionsIteratorImpl(owner, engine));
    }

    @Override
    public CloseableIterator<CommitActions> commits(Set<CommitRange.DeltaAction> actions) {
        return commits(actionCodes(actions));
    }

    @Override
    public CloseableIterator<CommitActions> commits(
            Snapshot startingSnapshot, Set<CommitRange.DeltaAction> actions) {
        Objects.requireNonNull(startingSnapshot, "startingSnapshot");
        if (!(startingSnapshot instanceof SnapshotImpl seed)) {
            throw new IllegalArgumentException("commits requires a Unified Kernel snapshot; got: "
                    + startingSnapshot.getClass().getName());
        }
        int[] actionCodes = actionCodes(actions);
        if (actionCodes.length == 0) {
            throw new IllegalArgumentException(
                    "commit_range_commits_with_snapshot requires a non-empty action set");
        }
        // kernel-rs clones the seed's Arc, so the seed is borrowed only for this downcall.
        Pointer pointer = seed.withHandle(engine, snapshot -> handle.borrow(range ->
                engine.withHandle(engineHandle -> CommitRangeFFI.commitsWithSnapshot(
                        range, engine, engineHandle, snapshot, actionCodes))));
        return wrapCommits(pointer);
    }

    private static int[] actionCodes(Set<CommitRange.DeltaAction> actions) {
        return actions.stream().mapToInt(CommitRange.DeltaAction::code).toArray();
    }

    @Override
    public void close() {
        handle.close();
    }
}
