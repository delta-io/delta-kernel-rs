package delta.io.unified.snapshot;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import delta.io.unified.internal.ValueChecks;

/**
 * Metadata action retaining its original schema JSON.
 * Required fields, collection elements, and map entries must be non-null, matching Kernel values.
 */
public record Metadata(String id, Optional<String> name, Optional<String> description,
        String formatProvider, Map<String, String> formatOptions, String schemaString,
        List<String> partitionColumns, Optional<Long> createdTime,
        Map<String, String> configuration) {
    /** Copies collections so exported metadata can be safely shared across operations. */
    public Metadata {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(formatProvider, "formatProvider");
        Objects.requireNonNull(schemaString, "schemaString");
        Objects.requireNonNull(createdTime, "createdTime");
        formatOptions = ValueChecks.immutableMap(formatOptions, "formatOptions");
        partitionColumns = ValueChecks.immutableList(partitionColumns, "partitionColumns");
        configuration = ValueChecks.immutableMap(configuration, "configuration");
    }
}
