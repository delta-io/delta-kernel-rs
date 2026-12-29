package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.ResourceCleanup;
import delta.io.unified.internal.ffi.ErrorCallback;
import delta.io.unified.internal.ffi.KernelStringHandle;
import delta.io.unified.internal.ffi.FfiStrings;
import delta.io.unified.internal.ffi.OwnedHandle;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.Objects;
import java.lang.ref.Reference;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleMutableCommitter;
import delta.io.unified.internal.ffi.bindings.CCommitFn;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;
import delta.io.unified.commit.CatalogCommitCallback;
import delta.io.unified.commit.CatalogCommitRequest;

/** UC committer construction and callback lifetime. */
public final class CatalogCommitterCallback {

    private final String tableId;
    private final String catalog;
    private final String schema;
    private final String tableName;
    private final CCommitFn commitFn;

    public CatalogCommitterCallback(
            String tableId,
            String catalog,
            String schema,
            String tableName,
            CatalogCommitCallback callback) {
        this.tableId = Objects.requireNonNull(tableId, "tableId");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.tableName = Objects.requireNonNull(tableName, "tableName");
        Objects.requireNonNull(callback, "callback");
        try {
            UUID.fromString(tableId);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "tableId must be a UUID (UC clients parse it as one); got: " + tableId, e);
        }
        this.commitFn = buildCommitFn(callback);
    }

    /**
     * Build a fresh owner for one native {@code MutableCommitter} handle. The caller must close
     * the owner unless it passes the handle to one consuming committer operation; the kernel
     * consumes that handle exactly once on either success or failure.
     */
    public OwnedHandle<Pointer> newCommitterHandle() {
        DeltaKernelLib lib = FfiRuntime.lib();
        Pointer clientPointer = lib.kernel_get_uc_commit_client(commitFn);
        if (clientPointer == null) {
            throw new delta.io.unified.exceptions.RustKernelException(
                "get_uc_commit_client returned a null commit-client handle");
        }
        OwnedHandle<Pointer> committerOwner = null;
        try (OwnedHandle<Pointer> clientOwner = OwnedHandle.acquire(
                clientPointer, lib::free_uc_commit_client,
                "kernel UC commit-client handle")) {
            Runtime runtime = FfiRuntime.runtime();
            try (FfiScope scope = FfiScope.confined()) {
                ErrorCallback errCb = new ErrorCallback(scope, runtime);
                ScopedPointer tableIdPtr = (ScopedPointer) scope.allocUtf8(tableId);
                ScopedPointer catalogPtr = (ScopedPointer) scope.allocUtf8(catalog);
                ScopedPointer schemaPtr = (ScopedPointer) scope.allocUtf8(schema);
                ScopedPointer tableNamePtr = (ScopedPointer) scope.allocUtf8(tableName);
                ExternResultHandleMutableCommitter out =
                    new ExternResultHandleMutableCommitter(runtime);
                Pointer committerPointer = clientOwner.borrow(client -> {
                    lib.kernel_get_uc_committer(client,
                        tableIdPtr.pointer(), tableIdPtr.size(),
                        catalogPtr.pointer(), catalogPtr.size(),
                        schemaPtr.pointer(), schemaPtr.size(),
                        tableNamePtr.pointer(), tableNamePtr.size(),
                        errCb.allocators(), out);
                    return KernelErrors.unwrapHandle("get_uc_committer", out, errCb);
                });
                committerOwner = OwnedHandle.acquire(
                    committerPointer, pointer -> {
                        try {
                            lib.free_uc_committer(pointer);
                        } finally {
                            Reference.reachabilityFence(this);
                        }
                    },
                    "kernel UC committer handle");
            }
            return committerOwner;
        } catch (Throwable failure) {
            ResourceCleanup.closeSuppressing(committerOwner, failure);
            throw failure;
        }
    }

    /** Creates a typed owner retaining this callback until its native committer is released. */
    public delta.io.unified.commit.Committer newCommitter() {
        return CommitterImpl.acquire(newCommitterHandle());
    }

    /**
     * Build the native commit function: a Rust -&gt; Java upcall the kernel invokes to ratify a
     * commit. It decodes the flattened {@code CommitRequest} fields into a
     * {@link CatalogCommitRequest}, runs {@code callback}, and returns {@code null} on success or
     * an error-string handle on failure. The kernel holds a raw pointer to it, so the returned
     * instance must stay reachable for the committer's lifetime.
     */
    private static CCommitFn buildCommitFn(CatalogCommitCallback callback) {
        return (tableIdPtr, tableIdLen,
                hasCommitInfo, version, timestamp,
                fileNamePtr, fileNameLen, fileSize, fileModTs,
                hasLatestBackfilled, latestBackfilledVersion,
                hasMetadata, hasProtocol) -> {
            try {
                // The kernel does not yet emit metadata/protocol changes on a catalog commit, and
                // the shim forwards only their presence (not the values). Reject rather than ratify
                // a change we cannot inspect; drop this guard once the values are plumbed through.
                if (hasMetadata != 0 || hasProtocol != 0) {
                    return KernelStringHandle.allocateErrorHandleOrHalt(
                        "catalog commit carried metadata/protocol changes, which are not "
                            + "supported");
                }
                String requestTableId = FfiStrings.readUtf8(tableIdPtr, tableIdLen);
                Optional<CatalogCommitRequest.StagedCommit> stagedCommit = Optional.empty();
                if (hasCommitInfo != 0) {
                    stagedCommit = Optional.of(new CatalogCommitRequest.StagedCommit(
                        version, timestamp,
                        FfiStrings.readUtf8(fileNamePtr, fileNameLen),
                        fileSize, fileModTs));
                }
                OptionalLong backfilledVersion = (hasLatestBackfilled != 0)
                    ? OptionalLong.of(latestBackfilledVersion)
                    : OptionalLong.empty();
                CatalogCommitRequest request = new CatalogCommitRequest(
                    requestTableId, stagedCommit,
                    backfilledVersion);

                String error = callback.commit(request);
                // null return == commit success (kernel decodes None as success).
                return error == null
                    ? null
                    : KernelStringHandle.allocateErrorHandleOrHalt(error);
            } catch (Throwable t) {
                return KernelStringHandle.allocateErrorHandleOrHalt(
                    "catalog commit callback threw: " + t);
            }
        };
    }
}
