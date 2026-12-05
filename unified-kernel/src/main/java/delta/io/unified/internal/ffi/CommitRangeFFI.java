package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.UpcallGuard;

import delta.io.unified.CommitFileStatus;
import delta.io.unified.FileMeta;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.List;

import delta.io.unified.internal.ffi.bindings.CommitActionVisitor;
import delta.io.unified.internal.ffi.bindings.CommitFileVisitor;
import delta.io.unified.internal.ffi.bindings.DeltaKernelLib;
import delta.io.unified.internal.ffi.bindings.EngineDataVisitor;
import delta.io.unified.internal.ffi.bindings.ExternResultArrowFFIData;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleExclusiveFileReadResultIterator;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleMutableFfiCommitRangeBuilder;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedCommitActionsIterator;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedCommitFilesIterator;
import delta.io.unified.internal.ffi.bindings.ExternResultHandleSharedCommitRange;
import delta.io.unified.internal.ffi.bindings.FfiCommitFile;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.ScopedPointer;

/**
 * Static downcall wrappers for the kernel's {@code CommitRange} API surface used
 * by the FFI backend: building a range, iterating its commits, and draining each
 * commit's action batches as Arrow.
 */
public final class CommitRangeFFI {

    private CommitRangeFFI() {}

    // === Builder ============================================================

    /**
     * Allocate a commit-range builder for {@code tablePath} starting at
     * {@code startVersion}, against an existing engine. Caller owns the returned
     * handle and must release it via {@code free_commit_range_builder} (or
     * consume it via {@link #buildRaw}).
     */
    public static Pointer builderFor(
            String tablePath, long startVersion, EngineImpl engine, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer pathPtr =
                (ScopedPointer) scope.allocUtf8(
                    tablePath);
            ExternResultHandleMutableFfiCommitRangeBuilder res =
                new ExternResultHandleMutableFfiCommitRangeBuilder(runtime);
            lib.kernel_commit_range_builder_for(
                pathPtr.pointer(), pathPtr.size(), startVersion, engineHandle, res);
            return KernelErrors.unwrapEngineHandleResult("commit_range_builder_for", engine, res);
        }
    }

    /**
     * Consume {@code builderHandle} and return its replacement with {@code endVersion} applied.
     */
    public static Pointer withEndVersion(Pointer builderHandle, long endVersion) {
        return FfiRuntime.lib().commit_range_builder_with_end_version(builderHandle, endVersion);
    }

    /** Consume the builder and return its replacement with the catalog version applied. */
    public static Pointer withMaxCatalogVersion(
            Pointer builderHandle, long maxCatalogVersion) {
        return FfiRuntime.lib().commit_range_builder_with_max_catalog_version(
            builderHandle, maxCatalogVersion);
    }

    /** Consume the builder and return its replacement with validation configured. */
    public static Pointer withCommitRangeValidation(Pointer builderHandle, boolean enabled) {
        return FfiRuntime.lib().commit_range_builder_with_commit_range_validation(
            builderHandle, enabled);
    }

    /** Consume the builder and return its replacement with data-loss handling configured. */
    public static Pointer withFailOnDataLoss(Pointer builderHandle, boolean enabled) {
        return FfiRuntime.lib().commit_range_builder_with_fail_on_data_loss(builderHandle, enabled);
    }

    /** Consume the builder and return the raw replacement-handle result with its log tail set. */
    public static ExternResultHandleMutableFfiCommitRangeBuilder withLogTailRaw(
            Pointer builderHandle,
            List<FileMeta> entries,
            long maxCatalogVersion) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        int count = entries.size();
        try (FfiScope scope = FfiScope.confined(runtime)) {
            Pointer pathsPtr = LogPathConverter.pack(scope, runtime, entries);
            ExternResultHandleMutableFfiCommitRangeBuilder res =
                new ExternResultHandleMutableFfiCommitRangeBuilder(runtime);
            lib.kernel_commit_range_builder_set_log_tail(
                builderHandle, pathsPtr, count, maxCatalogVersion, res);
            return res;
        }
    }

    /**
     * Consumes {@code builderHandle} on both success and error and returns the raw result.
     */
    public static ExternResultHandleSharedCommitRange buildRaw(Pointer builderHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleSharedCommitRange res =
            new ExternResultHandleSharedCommitRange(runtime);
        lib.kernel_commit_range_builder_build(builderHandle, res);
        return res;
    }

    /** Decode the result of {@link #buildRaw}. */
    public static Pointer unwrapBuild(
            EngineImpl engine, ExternResultHandleSharedCommitRange res) {
        return KernelErrors.unwrapEngineHandleResult("commit_range_builder_build", engine, res);
    }

    // === Commit-file iterator ==============================================

    /** Open an owned iterator over the commit files in {@code commitRangeHandle}. */
    public static Pointer commitFiles(
            Pointer commitRangeHandle, EngineImpl engine, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleSharedCommitFilesIterator res =
            new ExternResultHandleSharedCommitFilesIterator(runtime);
        lib.kernel_commit_range_commit_files(commitRangeHandle, engineHandle, res);
        return KernelErrors.unwrapEngineHandleResult("commit_range_commit_files", engine, res);
    }

    /**
     * Advance the commit-file iterator and copy its borrowed record before the callback returns.
     */
    public static CommitFileStatus commitFilesNext(Pointer iterHandle, EngineImpl engine) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        CommitFileStatus[] stash = new CommitFileStatus[1];
        UpcallGuard guard = new UpcallGuard();
        CommitFileVisitor visitor = (ctx, commitFilePointer) -> guard.run(() -> {
            if (commitFilePointer == null) {
                throw new IllegalStateException(
                    "commit_range_commit_files_next returned a null FfiCommitFile pointer");
            }
            if (stash[0] != null) {
                throw new IllegalStateException(
                    "commit_range_commit_files_next invoked its visitor more than once");
            }
            FfiCommitFile commitFile = new FfiCommitFile(runtime);
            commitFile.useMemory(commitFilePointer);
            stash[0] = readCommitFile(commitFile);
        });
        ExternResultBool res = new ExternResultBool(runtime);
        guard.invoke("commit_range_commit_files_next",
            () -> lib.kernel_commit_range_commit_files_next(
                iterHandle, null, visitor, res),
            visitor);
        boolean produced = KernelErrors.unwrapEngineResult(
            "commit_range_commit_files_next", engine, res);
        if (produced != (stash[0] != null)) {
            throw new IllegalStateException(
                "commit_range_commit_files_next callback did not match its result");
        }
        return stash[0];
    }

    static CommitFileStatus readCommitFile(FfiCommitFile commitFile) {
        long version = commitFile.version.longValue();
        if (version < 0) {
            throw new IllegalStateException(
                "commit file version exceeds Long.MAX_VALUE: " + Long.toUnsignedString(version));
        }
        return new CommitFileStatus(version, LogPathConverter.read(commitFile.file));
    }

    // === Commit iterator ====================================================

    /**
     * Open an iterator over the commits in {@code commitRangeHandle}, projecting
     * the given {@code actionCodes} ({@code KernelDeltaAction} ordinals) into each
     * commit's read schema. Caller owns the returned handle and must release it
     * via {@code free_commit_actions_iter}.
     */
    public static Pointer commits(
            Pointer commitRangeHandle, EngineImpl engine, Pointer engineHandle, int[] actionCodes) {
        if (actionCodes == null || actionCodes.length == 0) {
            throw new IllegalArgumentException(
                "commit_range_commits requires a non-empty action set");
        }
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer actionsBuf = scope.alloc((long) actionCodes.length * Integer.BYTES);
            for (int i = 0; i < actionCodes.length; i++) {
                actionsBuf.pointer().putInt((long) i * Integer.BYTES, actionCodes[i]);
            }
            ExternResultHandleSharedCommitActionsIterator res =
                new ExternResultHandleSharedCommitActionsIterator(runtime);
            lib.kernel_commit_range_commits(
                commitRangeHandle, engineHandle, actionsBuf.pointer(), actionCodes.length, res);
            return KernelErrors.unwrapEngineHandleResult("commit_range_commits", engine, res);
        }
    }

    /**
     * Like {@link #commits}, but seeds protocol/metadata validation from
     * {@code startSnapshotHandle} (borrowed for the call window).
     */
    public static Pointer commitsWithSnapshot(
            Pointer commitRangeHandle,
            EngineImpl engine,
            Pointer engineHandle,
            Pointer startSnapshotHandle,
            int[] actionCodes) {
        if (actionCodes == null || actionCodes.length == 0) {
            throw new IllegalArgumentException(
                "commit_range_commits_with_snapshot requires a non-empty action set");
        }
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ScopedPointer actionsBuf = scope.alloc((long) actionCodes.length * Integer.BYTES);
            for (int i = 0; i < actionCodes.length; i++) {
                actionsBuf.pointer().putInt((long) i * Integer.BYTES, actionCodes[i]);
            }
            ExternResultHandleSharedCommitActionsIterator res =
                new ExternResultHandleSharedCommitActionsIterator(runtime);
            lib.kernel_commit_range_commits_with_snapshot(
                commitRangeHandle, engineHandle, startSnapshotHandle,
                actionsBuf.pointer(), actionCodes.length, res);
            return KernelErrors.unwrapEngineHandleResult(
                "commit_range_commits_with_snapshot", engine, res);
        }
    }

    /**
     * Advance the commit-actions iterator. Returns the next owned
     * {@code SharedCommitAction} handle (free via {@code free_commit_action}), or
     * {@code null} when the iterator is exhausted. The kernel invokes the visitor
     * synchronously during the call; we stash the yielded handle and return it
     * after the downcall returns (so no work runs inside the upcall).
     */
    public static Pointer commitsNext(Pointer iterHandle, EngineImpl engine) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        Pointer[] stash = new Pointer[1];
        UpcallGuard guard = new UpcallGuard();
        CommitActionVisitor visitor = (ctx, handle) -> guard.run(() -> stash[0] = handle);
        ExternResultBool res = new ExternResultBool(runtime);
        guard.invoke("commit_range_commits_next",
            () -> lib.kernel_commit_range_commits_next(iterHandle, null, visitor, res),
            visitor);
        boolean produced = KernelErrors.unwrapEngineResult(
            "commit_range_commits_next", engine, res);
        return produced ? stash[0] : null;
    }

    // === Per-commit accessors ===============================================

    /** The commit version of {@code commitActionHandle}. */
    public static long actionVersion(Pointer commitActionHandle) {
        return FfiRuntime.lib().commit_action_version(commitActionHandle);
    }

    /** The commit timestamp (millis since epoch) of {@code commitActionHandle}. */
    public static long actionTimestamp(Pointer commitActionHandle) {
        return FfiRuntime.lib().commit_action_timestamp(commitActionHandle);
    }

    /**
     * Open an iterator over {@code commitActionHandle}'s projected action batches.
     * Caller owns the returned {@code FileReadResultIterator} handle and must
     * drain it with {@link #readResultNext} and release it with
     * {@code free_read_result_iter}.
     */
    public static Pointer actionGetActions(
            Pointer commitActionHandle, EngineImpl engine, Pointer engineHandle) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        ExternResultHandleExclusiveFileReadResultIterator res =
            new ExternResultHandleExclusiveFileReadResultIterator(runtime);
        lib.kernel_commit_action_get_actions(commitActionHandle, engineHandle, res);
        return KernelErrors.unwrapEngineHandleResult("commit_action_get_actions", engine, res);
    }

    // === FileReadResultIterator drain (generic) =============================

    /**
     * Advance the file-read-result iterator. Returns the next owned
     * {@code ExclusiveEngineData} handle (consume via {@link #getRawArrowData}, or
     * free via {@code free_engine_data}), or {@code null} when exhausted.
     */
    public static Pointer readResultNext(Pointer iterHandle, EngineImpl engine) {
        DeltaKernelLib lib = FfiRuntime.lib();
        Runtime runtime = FfiRuntime.runtime();
        Pointer[] stash = new Pointer[1];
        UpcallGuard guard = new UpcallGuard();
        EngineDataVisitor visitor = (ctx, handle) -> guard.run(() -> stash[0] = handle);
        ExternResultBool res = new ExternResultBool(runtime);
        guard.invoke("read_result_next",
            () -> lib.kernel_read_result_next(iterHandle, null, visitor, res),
            visitor);
        boolean produced = KernelErrors.unwrapEngineResult("read_result_next", engine, res);
        return produced ? stash[0] : null;
    }

    static void getRawArrowData(
            Pointer engineDataHandle,
            Pointer engineHandle,
            ExternResultArrowFFIData result) {
        FfiRuntime.lib().kernel_get_raw_arrow_data(engineDataHandle, engineHandle, result);
    }

    static Pointer unwrapRawArrowData(ExternResultArrowFFIData result, EngineImpl engine) {
        return KernelErrors.unwrapEngineHandleResult("get_raw_arrow_data", engine, result);
    }
}
