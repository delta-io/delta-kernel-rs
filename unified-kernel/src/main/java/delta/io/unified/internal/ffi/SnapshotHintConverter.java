package delta.io.unified.internal.ffi;

import delta.io.unified.PublicationWatermark;
import delta.io.unified.SnapshotHint;
import delta.io.unified.SnapshotHintFreshness;
import delta.io.unified.SelectedCheckpointType;
import delta.io.unified.snapshot.LastCheckpointHint;
import delta.io.unified.snapshot.Crc;
import delta.io.unified.FileMeta;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;

import java.util.List;
import java.util.Optional;

import delta.io.unified.internal.ffi.bindings.FfiCrc;
import delta.io.unified.internal.ffi.bindings.FfiLastCheckpoint;
import delta.io.unified.internal.ffi.bindings.FfiLogPath;
import delta.io.unified.internal.ffi.bindings.FfiPublicationWatermark_Tag;
import delta.io.unified.internal.ffi.bindings.FfiSnapshotHint;
import delta.io.unified.internal.ffi.bindings.FfiScope;
import delta.io.unified.internal.ffi.bindings.OptionalValueFfiSelectedCheckpointType;

/**
 * Copies snapshot-hint state into scope-owned FFI inputs or out of borrowed native exports.
 * Reading an export copies every retained value before the native callback returns.
 * String contents, including empty values, survive round trips without path validation.
 */
public final class SnapshotHintConverter {
    private SnapshotHintConverter() {}

    /** Assembles transport state without invoking getters or reconstructing native state. */
    static SnapshotHint fromSnapshot(SnapshotState snapshot) {
        return new SnapshotHint(snapshot.version, snapshot.freshness, snapshot.logFiles,
            snapshot.protocol, snapshot.metadata, snapshot.lastCheckpoint, snapshot.crc,
            snapshot.publicationWatermark).withCheckpointType(snapshot.checkpointType);
    }

    /** Copies all exported values before the native callback returns. */
    public static SnapshotHint fromFfi(FfiSnapshotHint value) {
        Runtime runtime = value.getRuntime();
        List<FileMeta> files = FfiConverterUtils.readArray(
            value.log_paths.ptr.get(), value.log_paths.len.get(),
            () -> new FfiLogPath(runtime),
            row -> new FileMeta(FfiConverterUtils.readString(row.location),
                row.last_modified.get(), row.size.get()));
        Optional<LastCheckpointHint> checkpoint =
            Optional.ofNullable(value.last_checkpoint.get()).map(pointer ->
                LastCheckpointConverter.fromFfi(
                    FfiConverterUtils.readStruct(new FfiLastCheckpoint(runtime), pointer)));
        Optional<Crc> crc =
            Optional.ofNullable(value.crc.get()).map(pointer ->
                CrcConverter.fromFfi(
                    FfiConverterUtils.readStruct(new FfiCrc(runtime), pointer)));
        SnapshotHintFreshness freshness =
            SnapshotHintFreshness.fromDiscriminant(value.freshness.get());
        if (freshness == SnapshotHintFreshness.UNRECOGNIZED) {
            throw new IllegalArgumentException("invalid native snapshot freshness");
        }
        PublicationWatermark watermark = switch (value.publication_watermark.tag.get()) {
            case FfiPublicationWatermark_Tag.FfiPublicationWatermarkInferFromLogPaths ->
                PublicationWatermark.inferFromLogPaths();
            case FfiPublicationWatermark_Tag.FfiPublicationWatermarkNoPublishedCommits ->
                PublicationWatermark.noPublishedCommits();
            case FfiPublicationWatermark_Tag.FfiPublicationWatermarkPublishedThrough ->
                PublicationWatermark.publishedThrough(
                    value.publication_watermark.published_through.get());
            default -> throw new IllegalArgumentException("invalid native publication watermark");
        };
        return new SnapshotHint(value.version.get(), freshness,
            files, ProtocolConverter.fromFfi(value.protocol),
            MetadataConverter.fromFfi(value.metadata), checkpoint, crc,
            watermark).withCheckpointType(readCheckpointType(value.checkpoint_type));
    }

    static Optional<SelectedCheckpointType> readCheckpointType(
            OptionalValueFfiSelectedCheckpointType value) {
        if (!FfiConverterUtils.isSome(value.tag.get())) return Optional.empty();
        var type = SelectedCheckpointType.fromDiscriminant(value.some.get());
        if (type == SelectedCheckpointType.UNRECOGNIZED) {
            throw new IllegalArgumentException("invalid native checkpoint type");
        }
        return Optional.of(type);
    }

    /** Packs an ordinary hint into scope-owned inputs for native reconstruction. */
    public static FfiSnapshotHint toFfi(
            FfiScope scope, Runtime runtime, SnapshotHint hint) {
        FfiSnapshotHint ffi =
            FfiConverterUtils.allocate(scope, new FfiSnapshotHint(runtime));
        ffi.version.set(hint.getVersion());
        ffi.freshness.set(hint.getFreshness().discriminant());
        ffi.log_paths.ptr.set(LogPathConverter.pack(scope, runtime, hint.getLogFiles()));
        ffi.log_paths.len.set(hint.getLogFiles().size());
        ProtocolConverter.write(scope, runtime, ffi.protocol, hint.getProtocol());
        MetadataConverter.write(scope, runtime, ffi.metadata, hint.getMetadata());
        ffi.last_checkpoint.set(
            hint.getLastCheckpoint()
                .map(value -> LastCheckpointConverter.toFfi(scope, runtime, value))
                .map(Struct::getMemory)
                .orElse(null));
        ffi.crc.set(
            hint.getCrc()
                .map(value -> CrcConverter.toFfi(scope, runtime, value))
                .map(Struct::getMemory)
                .orElse(null));
        ffi.checkpoint_type.tag.set(hint.getCheckpointType().isPresent()
            ? FfiConverterUtils.OPTIONAL_SOME : FfiConverterUtils.OPTIONAL_NONE);
        hint.getCheckpointType().ifPresent(type ->
            ffi.checkpoint_type.some.set(type.discriminant()));
        PublicationWatermark watermark = hint.getPublicationWatermark();
        switch (watermark.getKind()) {
            case INFER_FROM_LOG_PATHS -> ffi.publication_watermark.tag.set(
                FfiPublicationWatermark_Tag.FfiPublicationWatermarkInferFromLogPaths);
            case NO_PUBLISHED_COMMITS -> ffi.publication_watermark.tag.set(
                FfiPublicationWatermark_Tag.FfiPublicationWatermarkNoPublishedCommits);
            case PUBLISHED_THROUGH -> {
                ffi.publication_watermark.tag.set(
                    FfiPublicationWatermark_Tag.FfiPublicationWatermarkPublishedThrough);
                ffi.publication_watermark.published_through.set(watermark.getVersion().getAsLong());
            }
        }
        return ffi;
    }
}
