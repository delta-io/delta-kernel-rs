package delta.io.unified.snapshot;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import static delta.io.unified.internal.ValueChecks.immutableMapOptional;

/** Sidecar action retained in a V2 checkpoint hint. */
public final class Sidecar {
    private final String path;
    private final long sizeInBytes;
    private final long modificationTime;
    private final Optional<Map<String, String>> tags;

    /** Captures the sidecar descriptor and defensively copies optional tags. */
    public Sidecar(
            String path,
            long sizeInBytes,
            long modificationTime,
            Optional<Map<String, String>> tags) {
        this.path = Objects.requireNonNull(path, "path");
        this.sizeInBytes = sizeInBytes;
        this.modificationTime = modificationTime;
        this.tags = immutableMapOptional(tags, "tags");
    }

    /** Path as retained in the checkpoint action. */
    public String getPath() { return path; }
    /** Encoded sidecar file size in bytes. */
    public long getSizeInBytes() { return sizeInBytes; }
    /** Modification time in milliseconds since epoch. */
    public long getModificationTime() { return modificationTime; }
    /** Immutable tags, preserving absent versus present-empty state. */
    public Optional<Map<String, String>> getTags() { return tags; }

}
