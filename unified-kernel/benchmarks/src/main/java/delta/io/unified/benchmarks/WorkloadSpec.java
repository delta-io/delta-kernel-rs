/*
 * Copyright (2025) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Adapted from delta-io/delta at 00f330f344c23a49da854120bcd896c6e26f92a9,
// kernel/kernel-benchmarks/src/test/java/io/delta/kernel/benchmarks/models/WorkloadSpec.java.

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
