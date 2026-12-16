// Copyright (2025) The Delta Lake Project Authors.
// Adapted from https://github.com/delta-io/delta/blob/00f330f344c23a49da854120bcd896c6e26f92a9/kernel/kernel-benchmarks/src/test/java/io/delta/kernel/benchmarks/models/WorkloadSpec.java

package delta.io.unified.benchmarks;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Path;

/** DAT workload specification, deserialized by its type. */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
    @JsonSubTypes.Type(value = ReadSpec.class, name = "read"),
    @JsonSubTypes.Type(value = SnapshotConstructionSpec.class, name = "snapshotConstruction"),
    @JsonSubTypes.Type(value = SnapshotConstructionSpec.class, name = "snapshot_construction"),
    @JsonSubTypes.Type(value = SnapshotConstructionSpec.class, name = "snapshot")
})
abstract class WorkloadSpec {
    @JsonProperty("version")
    Long version;

    @JsonProperty("timestamp")
    Object timestamp;

    @JsonProperty("columns")
    Object columns;

    @JsonProperty("expected")
    Object expected;

    @JsonProperty("error")
    Object error;

    /** Loads the spec and attaches its table and case context in the caller. */
    static WorkloadSpec fromJsonPath(ObjectMapper mapper, Path workloadPath) throws IOException {
        return mapper.readValue(workloadPath.toFile(), WorkloadSpec.class);
    }
}
