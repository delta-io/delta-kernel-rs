package delta.io.unified.internal.ffi;

import java.util.Optional;
import java.lang.ref.Reference;

import jnr.ffi.Pointer;

import delta.io.unified.CommittedTransaction;
import delta.io.unified.Snapshot;
import delta.io.unified.internal.ffi.bindings.OptionalValueHandleSharedSnapshot;

/** Owns a committed transaction and acquires separate owners for its snapshots. */
public final class CommittedTransactionImpl implements CommittedTransaction {
    private final OwnedHandle<Pointer> handle;
    private final EngineImpl engine;

    private CommittedTransactionImpl(OwnedHandle<Pointer> handle, EngineImpl engine) {
        this.handle = handle;
        this.engine = engine;
    }

    static CommittedTransactionImpl fromOwnedPointer(Pointer pointer, EngineImpl engine) {
        return fromOwnedPointer(pointer, engine, null);
    }

    static CommittedTransactionImpl fromOwnedPointer(
            Pointer pointer, EngineImpl engine, Object callbackOwner) {
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(pointer, handle -> {
            try {
                FfiRuntime.lib().free_committed_transaction(handle);
            } finally {
                Reference.reachabilityFence(callbackOwner);
            }
        }, "committed transaction");
        return ResourceCleanup.wrapOwned(owner, () -> new CommittedTransactionImpl(owner, engine));
    }

    @Override
    public long version() {
        return handle.borrow(FfiRuntime.lib()::kernel_committed_transaction_version);
    }

    @Override
    public Optional<Snapshot> getPostCommitSnapshot() {
        return handle.borrow(pointer -> {
            OptionalValueHandleSharedSnapshot result =
                new OptionalValueHandleSharedSnapshot(FfiRuntime.runtime());
            FfiRuntime.lib().kernel_committed_transaction_post_commit_snapshot(pointer, result);
            int tag = result.tag.intValue();
            if (tag == OptionalValueHandleSharedSnapshot.TAG_SOME) {
                return Optional.of(SnapshotImpl.fromOwnedPointer(
                    "<post-commit snapshot>", engine, result.some.get()));
            }
            if (tag == OptionalValueHandleSharedSnapshot.TAG_NONE) {
                // The pinned Rust commit path always returns Some; retain ABI support for None.
                return Optional.empty();
            }
            throw new IllegalStateException("Invalid optional snapshot tag: " + tag);
        });
    }

    @Override
    public void close() {
        handle.close();
    }
}
