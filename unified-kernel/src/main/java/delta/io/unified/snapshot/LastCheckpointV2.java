package delta.io.unified.snapshot;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import static delta.io.unified.internal.ValueChecks.immutableListOptional;

/** Typed V2 checkpoint state retained from {@code _last_checkpoint}. */
public final class LastCheckpointV2 {
    private final String path;
    private final OptionalLong sizeInBytes;
    private final OptionalLong modificationTime;
    private final Optional<List<Sidecar>> sidecars;
    private final Optional<List<CheckpointNonFileAction>> nonFileActions;

    /**
     * Creates V2 checkpoint state decoded from {@code _last_checkpoint}.
     *
     * @param path checkpoint path retained from {@code _last_checkpoint}
     * @param sizeInBytes checkpoint size in bytes, or empty when absent
     * @param modificationTime checkpoint modification time, or empty when absent
     * @param sidecars presence-preserving sidecar field; empty means absent, while a present empty
     *     list means the field was present with no values
     * @param nonFileActions presence-preserving action field; empty means absent, while a present
     *     empty list means the field was present with no values
     */
    public LastCheckpointV2(
            String path,
            OptionalLong sizeInBytes,
            OptionalLong modificationTime,
            Optional<List<Sidecar>> sidecars,
            Optional<List<CheckpointNonFileAction>> nonFileActions) {
        this.path = Objects.requireNonNull(path, "path");
        this.sizeInBytes = Objects.requireNonNull(sizeInBytes, "sizeInBytes");
        this.modificationTime = Objects.requireNonNull(modificationTime, "modificationTime");
        this.sidecars = immutableListOptional(sidecars, "sidecars");
        this.nonFileActions = immutableListOptional(nonFileActions, "nonFileActions");
    }

    /** @return the checkpoint path retained from {@code _last_checkpoint} */
    public String getPath() { return path; }

    /** @return the checkpoint size in bytes, or empty when absent */
    public OptionalLong getSizeInBytes() { return sizeInBytes; }

    /** @return the checkpoint modification time, or empty when absent */
    public OptionalLong getModificationTime() { return modificationTime; }

    /** @return sidecars while preserving absent versus present-empty state */
    public Optional<List<Sidecar>> getSidecars() { return sidecars; }

    /** @return non-file actions while preserving absent versus present-empty state */
    public Optional<List<CheckpointNonFileAction>> getNonFileActions() {
        return nonFileActions;
    }

}
