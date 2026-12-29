package delta.io.unified.snapshot;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import static delta.io.unified.internal.ValueChecks.immutableMapOptional;
import static delta.io.unified.internal.ValueChecks.nonNullOptional;

/** Typed fields retained from {@code _last_checkpoint}. */
public final class LastCheckpointHint {
    private final long version;
    private final long size;
    private final OptionalLong parts;
    private final OptionalLong sizeInBytes;
    private final OptionalLong numOfAddFiles;
    private final Optional<String> checkpointSchema;
    private final Optional<String> checksum;
    private final Optional<Map<String, String>> tags;
    private final Optional<LastCheckpointV2> v2Checkpoint;

    /**
     * Creates state decoded from a {@code _last_checkpoint} record.
     *
     * @param version checkpoint version
     * @param size number of actions in the checkpoint
     * @param parts multipart checkpoint part count, or empty when the field is absent
     * @param sizeInBytes total checkpoint size in bytes, or empty when absent
     * @param numOfAddFiles number of Add actions, or empty when absent
     * @param checkpointSchema encoded checkpoint schema, or empty when absent
     * @param checksum checkpoint checksum, or empty when absent
     * @param tags checkpoint tags, or empty when the field is absent
     * @param v2Checkpoint V2 checkpoint fields, or empty for a V1 checkpoint
     */
    public LastCheckpointHint(
            long version,
            long size,
            OptionalLong parts,
            OptionalLong sizeInBytes,
            OptionalLong numOfAddFiles,
            Optional<String> checkpointSchema,
            Optional<String> checksum,
            Optional<Map<String, String>> tags,
            Optional<LastCheckpointV2> v2Checkpoint) {
        this.version = version;
        this.size = size;
        this.parts = Objects.requireNonNull(parts, "parts");
        this.sizeInBytes = Objects.requireNonNull(sizeInBytes, "sizeInBytes");
        this.numOfAddFiles = Objects.requireNonNull(numOfAddFiles, "numOfAddFiles");
        this.checkpointSchema = nonNullOptional(checkpointSchema, "checkpointSchema");
        this.checksum = nonNullOptional(checksum, "checksum");
        this.tags = immutableMapOptional(tags, "tags");
        this.v2Checkpoint = nonNullOptional(v2Checkpoint, "v2Checkpoint");
    }

    /** @return the checkpoint version */
    public long getVersion() { return version; }

    /** @return the number of actions in the checkpoint */
    public long getSize() { return size; }

    /** @return the multipart part count, or empty when absent */
    public OptionalLong getParts() { return parts; }

    /** @return the total checkpoint size in bytes, or empty when absent */
    public OptionalLong getSizeInBytes() { return sizeInBytes; }

    /** @return the number of Add actions, or empty when absent */
    public OptionalLong getNumOfAddFiles() { return numOfAddFiles; }

    /** @return the encoded checkpoint schema, or empty when absent */
    public Optional<String> getCheckpointSchema() { return checkpointSchema; }

    /** @return the checkpoint checksum, or empty when absent */
    public Optional<String> getChecksum() { return checksum; }

    /** @return checkpoint tags, preserving whether the field was absent */
    public Optional<Map<String, String>> getTags() { return tags; }

    /** @return V2 checkpoint fields, or empty for a V1 checkpoint */
    public Optional<LastCheckpointV2> getV2Checkpoint() { return v2Checkpoint; }

}
