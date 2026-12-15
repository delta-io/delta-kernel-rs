package delta.io.unified.snapshot;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import static delta.io.unified.internal.ValueChecks.immutableMapOptional;

/** Checkpoint-metadata action retained in a V2 checkpoint hint. */
public final class CheckpointMetadata {
    private final long version;
    private final Optional<Map<String, String>> tags;

    /** Captures a checkpoint version and defensively copies optional tags. */
    public CheckpointMetadata(long version, Optional<Map<String, String>> tags) {
        this.version = version;
        this.tags = immutableMapOptional(tags, "tags");
    }

    /** Version represented by the checkpoint. */
    public long getVersion() { return version; }
    /** Immutable tags, preserving absent versus present-empty state. */
    public Optional<Map<String, String>> getTags() { return tags; }

}
