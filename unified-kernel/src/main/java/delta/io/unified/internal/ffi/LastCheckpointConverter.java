package delta.io.unified.internal.ffi;

import delta.io.unified.Snapshot.DomainMetadata;
import delta.io.unified.snapshot.Metadata;
import delta.io.unified.Snapshot.Protocol;
import delta.io.unified.snapshot.SetTransaction;
import delta.io.unified.snapshot.CheckpointMetadata;
import delta.io.unified.snapshot.CheckpointNonFileAction;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.LastCheckpointV2;
import delta.io.unified.snapshot.Sidecar;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.util.List;
import java.util.Optional;

import delta.io.unified.internal.ffi.bindings.FfiCheckpointMetadata;
import delta.io.unified.internal.ffi.bindings.FfiCheckpointNonFileAction;
import delta.io.unified.internal.ffi.bindings.FfiCheckpointNonFileAction_Tag;
import delta.io.unified.internal.ffi.bindings.FfiDomainMetadata;
import delta.io.unified.internal.ffi.bindings.FfiLastCheckpoint;
import delta.io.unified.internal.ffi.bindings.FfiLastCheckpointV2;
import delta.io.unified.internal.ffi.bindings.FfiMetadata;
import delta.io.unified.internal.ffi.bindings.FfiProtocol;
import delta.io.unified.internal.ffi.bindings.FfiSetTransaction;
import delta.io.unified.internal.ffi.bindings.FfiSidecar;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiCheckpointNonFileActionArray;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiSidecarArray;

/** Converts Kernel last-checkpoint hints to generated ABI structs. */
public final class LastCheckpointConverter {
    private LastCheckpointConverter() {}

    /** Copies borrowed checkpoint state, including V2 sidecars and non-file actions. */
    public static LastCheckpointHint fromFfi(FfiLastCheckpoint value) {
        return new LastCheckpointHint(
            value.version.get(), value.size.get(),
            FfiConverterUtils.readOptionalUnsignedLong(value.parts),
            FfiConverterUtils.readOptionalLong(value.size_in_bytes),
            FfiConverterUtils.readOptionalLong(value.num_of_add_files),
            FfiConverterUtils.readOptionalString(value.checkpoint_schema),
            FfiConverterUtils.readOptionalString(value.checksum),
            FfiConverterUtils.readOptionalMap(value.tags),
            Optional.ofNullable(value.v2_checkpoint.get()).map(pointer -> fromFfi(
                FfiConverterUtils.readStruct(
                    new FfiLastCheckpointV2(value.getRuntime()), pointer))));
    }

    private static LastCheckpointV2 fromFfi(FfiLastCheckpointV2 value) {
        Runtime runtime = value.getRuntime();
        Optional<List<Sidecar>> sidecars =
            FfiConverterUtils.isSome(value.sidecar_files.tag.get())
                ? Optional.of(FfiConverterUtils.readArray(
                    value.sidecar_files.some.ptr.get(), value.sidecar_files.some.len.get(),
                    () -> new FfiSidecar(runtime), row -> new Sidecar(
                        FfiConverterUtils.readString(row.path), row.size_in_bytes.get(),
                        row.modification_time.get(),
                        FfiConverterUtils.readOptionalMap(row.tags))))
                : Optional.empty();
        Optional<List<CheckpointNonFileAction>> actions =
            FfiConverterUtils.isSome(value.non_file_actions.tag.get())
                ? Optional.of(FfiConverterUtils.readArray(
                    value.non_file_actions.some.ptr.get(), value.non_file_actions.some.len.get(),
                    () -> new FfiCheckpointNonFileAction(runtime),
                    LastCheckpointConverter::readAction))
                : Optional.empty();
        return new LastCheckpointV2(
            FfiConverterUtils.readString(value.path),
            FfiConverterUtils.readOptionalLong(value.size_in_bytes),
            FfiConverterUtils.readOptionalLong(value.modification_time), sidecars, actions);
    }

    private static CheckpointNonFileAction readAction(FfiCheckpointNonFileAction value) {
        Runtime runtime = value.getRuntime();
        Pointer payload = value.payload.get();
        switch (value.tag.get()) {
            case FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionMetadata:
                return CheckpointNonFileAction.metadata(MetadataConverter.fromFfi(
                    FfiConverterUtils.readStruct(new FfiMetadata(runtime), payload)));
            case FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionProtocol:
                return CheckpointNonFileAction.protocol(ProtocolConverter.fromFfi(
                    FfiConverterUtils.readStruct(new FfiProtocol(runtime), payload)));
            case FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionTransaction:
                return CheckpointNonFileAction.transaction(CrcConverter.fromFfi(
                    FfiConverterUtils.readStruct(new FfiSetTransaction(runtime), payload)));
            case FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionDomainMetadata:
                return CheckpointNonFileAction.domainMetadata(CrcConverter.fromFfi(
                    FfiConverterUtils.readStruct(new FfiDomainMetadata(runtime), payload)));
            case FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionCheckpointMetadata:
                FfiCheckpointMetadata checkpoint = FfiConverterUtils.readStruct(
                    new FfiCheckpointMetadata(runtime), payload);
                return CheckpointNonFileAction.checkpointMetadata(new CheckpointMetadata(
                    checkpoint.version.get(),
                    FfiConverterUtils.readOptionalMap(checkpoint.tags)));
            default:
                throw new IllegalArgumentException(
                    "invalid native checkpoint action tag: " + value.tag.get());
        }
    }

    /** Packs checkpoint state into storage owned by the supplied scope. */
    public static FfiLastCheckpoint toFfi(
            FfiScope scope, Runtime runtime, LastCheckpointHint checkpoint) {
        FfiLastCheckpoint out =
            FfiConverterUtils.allocate(scope, new FfiLastCheckpoint(runtime));
        out.version.set(checkpoint.getVersion());
        out.size.set(checkpoint.getSize());
        FfiConverterUtils.writeOptionalUnsignedLong(out.parts, checkpoint.getParts());
        FfiConverterUtils.writeOptionalLong(
            out.size_in_bytes, checkpoint.getSizeInBytes());
        FfiConverterUtils.writeOptionalLong(
            out.num_of_add_files, checkpoint.getNumOfAddFiles());
        FfiConverterUtils.writeOptionalString(
            scope, out.checkpoint_schema, checkpoint.getCheckpointSchema());
        FfiConverterUtils.writeOptionalString(
            scope, out.checksum, checkpoint.getChecksum());
        FfiConverterUtils.writeOptionalMap(scope, runtime, out.tags, checkpoint.getTags());
        out.v2_checkpoint.set(
            checkpoint.getV2Checkpoint()
                .map(value -> toFfi(scope, runtime, value))
                .map(Struct::getMemory)
                .orElse(null));
        return out;
    }

    private static FfiLastCheckpointV2 toFfi(
            FfiScope scope, Runtime runtime, LastCheckpointV2 checkpoint) {
        FfiLastCheckpointV2 out =
            FfiConverterUtils.allocate(scope, new FfiLastCheckpointV2(runtime));
        FfiConverterUtils.writeValueString(scope, out.path, checkpoint.getPath());
        FfiConverterUtils.writeOptionalLong(
            out.size_in_bytes, checkpoint.getSizeInBytes());
        FfiConverterUtils.writeOptionalLong(
            out.modification_time, checkpoint.getModificationTime());
        writeOptionalSidecars(scope, runtime, out.sidecar_files, checkpoint.getSidecars());
        writeOptionalActions(
            scope, runtime, out.non_file_actions, checkpoint.getNonFileActions());
        return out;
    }

    private static void writeOptionalSidecars(
            FfiScope scope,
            Runtime runtime,
            OptionalValueFfiSidecarArray out,
            Optional<List<Sidecar>> sidecars) {
        out.tag.set(
            sidecars.isPresent()
                ? FfiConverterUtils.OPTIONAL_SOME
                : FfiConverterUtils.OPTIONAL_NONE);
        if (!sidecars.isPresent()) {
            return;
        }
        List<Sidecar> values = sidecars.get();
        Pointer memory = FfiConverterUtils.packArray(
            scope, values, () -> new FfiSidecar(runtime), (row, sidecar) -> {
                FfiConverterUtils.writeValueString(scope, row.path, sidecar.getPath());
                row.size_in_bytes.set(sidecar.getSizeInBytes());
                row.modification_time.set(sidecar.getModificationTime());
                FfiConverterUtils.writeOptionalMap(scope, runtime, row.tags, sidecar.getTags());
            });
        FfiConverterUtils.writeArray(out.some, memory, values.size());
    }

    private static void writeOptionalActions(
            FfiScope scope,
            Runtime runtime,
            OptionalValueFfiCheckpointNonFileActionArray out,
            Optional<List<CheckpointNonFileAction>> actions) {
        out.tag.set(
            actions.isPresent()
                ? FfiConverterUtils.OPTIONAL_SOME
                : FfiConverterUtils.OPTIONAL_NONE);
        if (!actions.isPresent()) {
            return;
        }
        List<CheckpointNonFileAction> values = actions.get();
        Pointer memory = FfiConverterUtils.packArray(
            scope, values, () -> new FfiCheckpointNonFileAction(runtime),
            (row, action) -> writeAction(scope, runtime, row, action));
        FfiConverterUtils.writeArray(out.some, memory, values.size());
    }

    private static void writeAction(
            FfiScope scope,
            Runtime runtime,
            FfiCheckpointNonFileAction out,
            CheckpointNonFileAction action) {
        Pointer payload = action.accept(new CheckpointNonFileAction.Visitor<Pointer>() {
            @Override
            public Pointer visitMetadata(Metadata value) {
                FfiMetadata ffi =
                    FfiConverterUtils.allocate(scope, new FfiMetadata(runtime));
                MetadataConverter.write(scope, runtime, ffi, value);
                return Struct.getMemory(ffi);
            }

            @Override
            public Pointer visitProtocol(Protocol value) {
                FfiProtocol ffi =
                    FfiConverterUtils.allocate(scope, new FfiProtocol(runtime));
                ProtocolConverter.write(scope, runtime, ffi, value);
                return Struct.getMemory(ffi);
            }

            @Override
            public Pointer visitTransaction(SetTransaction value) {
                return Struct.getMemory(toFfi(scope, runtime, value));
            }

            @Override
            public Pointer visitDomainMetadata(DomainMetadata value) {
                return Struct.getMemory(toFfi(scope, runtime, value));
            }

            @Override
            public Pointer visitCheckpointMetadata(CheckpointMetadata value) {
                return Struct.getMemory(toFfi(scope, runtime, value));
            }
        });
        switch (action.getKind()) {
            case METADATA:
                out.tag.set(FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionMetadata);
                break;
            case PROTOCOL:
                out.tag.set(FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionProtocol);
                break;
            case TRANSACTION:
                out.tag.set(FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionTransaction);
                break;
            case DOMAIN_METADATA:
                out.tag.set(
                    FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionDomainMetadata);
                break;
            case CHECKPOINT_METADATA:
                out.tag.set(
                    FfiCheckpointNonFileAction_Tag.FfiCheckpointNonFileActionCheckpointMetadata);
                break;
            default:
                throw new IllegalArgumentException(
                    "unsupported checkpoint action kind: " + action.getKind());
        }
        out.payload.set(payload);
    }

    private static FfiSetTransaction toFfi(
            FfiScope scope, Runtime runtime, SetTransaction transaction) {
        FfiSetTransaction out =
            FfiConverterUtils.allocate(scope, new FfiSetTransaction(runtime));
        CrcConverter.writeTransaction(scope, out, transaction);
        return out;
    }

    private static FfiDomainMetadata toFfi(
            FfiScope scope, Runtime runtime, DomainMetadata domain) {
        FfiDomainMetadata out =
            FfiConverterUtils.allocate(scope, new FfiDomainMetadata(runtime));
        CrcConverter.writeDomainMetadata(scope, out, domain);
        return out;
    }

    private static FfiCheckpointMetadata toFfi(
            FfiScope scope,
            Runtime runtime,
            CheckpointMetadata checkpointMetadata) {
        FfiCheckpointMetadata out =
            FfiConverterUtils.allocate(scope, new FfiCheckpointMetadata(runtime));
        out.version.set(checkpointMetadata.getVersion());
        FfiConverterUtils.writeOptionalMap(
            scope, runtime, out.tags, checkpointMetadata.getTags());
        return out;
    }
}
