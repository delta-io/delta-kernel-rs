package delta.io.unified.internal.ffi;

import delta.io.unified.internal.ffi.bindings.CheckpointInfoVisitor;
import delta.io.unified.internal.ffi.bindings.ExternResultBool;
import delta.io.unified.internal.ffi.bindings.FfiCheckpointInfo;
import delta.io.unified.snapshot.CheckpointKind;
import delta.io.unified.snapshot.CheckpointInfo;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import jnr.ffi.Pointer;

/** Copies checkpoint state while all nested callback values are borrowed. */
final class CheckpointInfoFFI {
    private CheckpointInfoFFI() {}

    static Optional<CheckpointInfo> read(Pointer snapshot, Pointer engine, EngineImpl errors) {
        return read(snapshot, engine, errors, CheckpointInfoFFI::copy);
    }

    // Allows failure coverage inside the guarded callback without replacing the native operation.
    static <T> Optional<T> read(Pointer snapshot, Pointer engine, EngineImpl errors,
            Function<FfiCheckpointInfo, T> convert) {
        List<Optional<T>> result = new ArrayList<>(1);
        try (UpcallGuard guard = new UpcallGuard()) {
            CheckpointInfoVisitor visitor = (context, pointer) -> guard.run(() ->
                result.add(Optional.ofNullable(pointer).map(value -> convert.apply(
                    FfiConverterUtils.readStruct(
                        new FfiCheckpointInfo(FfiRuntime.runtime()), value)))));
            ExternResultBool out = new ExternResultBool(FfiRuntime.runtime());
            guard.invoke("snapshot_checkpoint_info", () ->
                FfiRuntime.lib().kernel_snapshot_checkpoint_info(
                    snapshot, engine, null, visitor, out), visitor);
            KernelErrors.unwrapEngineResult("snapshot_checkpoint_info", errors, out);
            if (result.size() != 1) {
                throw new IllegalStateException("checkpoint export did not deliver one result");
            }
            return result.get(0);
        }
    }

    private static CheckpointInfo copy(FfiCheckpointInfo value) {
        // Snapshot.checkpointType exposes the type; preserve this leaf summary's value API.
        return new CheckpointInfo(FfiConverterUtils.readString(value.leaf_schema),
            value.leaf_file_count.get(), value.size_in_bytes.get(),
            LastCheckpointConverter.fromFfi(value.last_checkpoint),
            CheckpointKind.fromDiscriminant(value.kind.get()));
    }
}
