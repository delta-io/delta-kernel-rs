package delta.io.unified.snapshot;

import java.util.Objects;

/**
 * A copied summary of a snapshot's selected checkpoint, valid after the snapshot closes.
 *
 * @param leafSchema schema JSON for files containing Add and Remove actions
 * @param leafFileCount sidecar count for a manifest, otherwise checkpoint-part count
 * @param sizeInBytes bytes in top-level checkpoint parts and referenced sidecars; unsigned u64
 * @param lastCheckpoint metadata for the selected checkpoint; {@code size} is -1 when the
 *     action count is unknown, and optional fields and bounded hint lists may be absent.
 *     This derived metadata is not a complete, writable {@code _last_checkpoint} record.
 * @param kind whether file actions are inline or stored in sidecars
 */
public record CheckpointInfo(String leafSchema, long leafFileCount, long sizeInBytes,
        LastCheckpointHint lastCheckpoint, CheckpointKind kind) {
    /** Creates a summary with copied, independently owned values. */
    public CheckpointInfo {
        Objects.requireNonNull(leafSchema, "leafSchema");
        Objects.requireNonNull(lastCheckpoint, "lastCheckpoint");
        Objects.requireNonNull(kind, "kind");
        if (leafFileCount < 0) throw new IllegalArgumentException("negative leaf file count");
    }
}
