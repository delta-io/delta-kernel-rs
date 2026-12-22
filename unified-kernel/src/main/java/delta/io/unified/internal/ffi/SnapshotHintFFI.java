package delta.io.unified.internal.ffi;

import jnr.ffi.Pointer;
import java.util.ArrayList;
import java.util.function.Function;

import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.FfiSnapshotHint;
import delta.io.unified.internal.ffi.bindings.SnapshotHintVisitor;

/** Copies snapshot hints during the native export callback. */
public final class SnapshotHintFFI {
    private SnapshotHintFFI() {}

    /** Converts a borrowed hint before its native export callback returns. */
    static <R> R withHint(Pointer snapshot, Pointer engineHandle, EngineErrorSource engine,
            Function<FfiSnapshotHint, R> convert) {
        ArrayList<R> result = new ArrayList<>(1);
        try (UpcallGuard guard = new UpcallGuard()) {
            SnapshotHintVisitor visitor = (context, pointer) -> guard.run(() -> {
                FfiSnapshotHint hint = new FfiSnapshotHint(FfiRuntime.runtime());
                hint.useMemory(pointer);
                result.add(convert.apply(hint));
            });
            ExternResultBool exported = new ExternResultBool(FfiRuntime.runtime());
            guard.downcall(() -> FfiRuntime.lib().kernel_snapshot_to_snapshot_hint(
                snapshot, engineHandle, null, visitor, exported), visitor);
            if (!unwrapDelivery("snapshot_to_snapshot_hint", engine, exported, guard)
                    || result.size() != 1) {
                throw new IllegalStateException("snapshot-hint export did not deliver one hint");
            }
            return result.get(0);
        }
    }

    private static boolean unwrapDelivery(
            String operation, EngineErrorSource engine, ExternResultBool result,
            UpcallGuard guard) {
        boolean delivered;
        try {
            delivered = KernelErrors.unwrapEngineResult(operation, engine, result);
        } catch (Throwable kernelFailure) {
            try {
                guard.rethrowIfPresent(operation);
            } catch (Throwable callbackFailure) {
                callbackFailure.addSuppressed(kernelFailure);
                throw callbackFailure;
            }
            throw kernelFailure;
        }
        guard.rethrowIfPresent(operation);
        return delivered;
    }
}
