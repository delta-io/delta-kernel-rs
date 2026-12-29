package delta.io.unified.snapshot;

import java.util.Map;
import java.util.HashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import delta.io.unified.DeletionVectorDescriptor;

/**
 * Add action retained by a CRC, including optional tags and deletion-vector state.
 * Null partition values are represented by omitted keys, matching Kernel's Add representation.
 */
public record Add(String path, Map<String, String> partitionValues, long size,
        long modificationTime, boolean dataChange, Optional<String> stats,
        Optional<Map<String, Optional<String>>> tags,
        Optional<DeletionVectorDescriptor> deletionVector, OptionalLong baseRowId,
        OptionalLong defaultRowCommitVersion, Optional<String> clusteringProvider) {
    /** Copies maps and preserves absent fields, present-empty maps, and null tag values. */
    public Add {
        Objects.requireNonNull(path, "path");
        Map<String, String> partitions = new HashMap<>();
        partitionValues.forEach((key, value) -> {
            Objects.requireNonNull(key, "partitionValues key");
            if (value != null) partitions.put(key, value);
        });
        partitionValues = Map.copyOf(partitions);
        Objects.requireNonNull(stats, "stats");
        tags = tags.map(Map::copyOf);
        Objects.requireNonNull(deletionVector, "deletionVector");
        Objects.requireNonNull(baseRowId, "baseRowId");
        Objects.requireNonNull(defaultRowCommitVersion, "defaultRowCommitVersion");
        Objects.requireNonNull(clusteringProvider, "clusteringProvider");
    }
}
