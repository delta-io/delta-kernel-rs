package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import java.util.Objects;

import delta.io.unified.commit.CatalogCommitCallback;
import delta.io.unified.commit.Committer;

/** Owns a single consumed UC committer, including its callback's lifetime. */
public final class CommitterImpl implements Committer {
    private final OwnedHandle<Pointer> handle;

    private CommitterImpl(OwnedHandle<Pointer> handle) { this.handle = handle; }

    public static Committer create(String tableId, String catalog, String schema, String tableName,
            CatalogCommitCallback callback) {
        return new CatalogCommitterCallback(tableId, catalog, schema, tableName, callback)
            .newCommitter();
    }

    static CommitterImpl acquire(OwnedHandle<Pointer> owner) {
        return ResourceCleanup.wrapOwned(owner, () -> new CommitterImpl(owner));
    }

    static OwnedHandle<Pointer> handle(Committer committer) {
        var owner = ((CommitterImpl) Objects.requireNonNull(committer, "committer")).handle;
        if (!owner.ownsPointer()) throw new IllegalStateException("Committer is closed or consumed");
        return owner;
    }

    @Override public void close() { handle.close(); }
}
