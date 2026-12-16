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
// kernel/kernel-benchmarks/src/test/java/io/delta/kernel/benchmarks/models/TableInfo.java.

package delta.io.unified.benchmarks;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/** The DAT table metadata used to locate and select benchmark workloads. */
@JsonIgnoreProperties(ignoreUnknown = true)
final class TableInfo {
    @JsonProperty("name")
    String name;

    @JsonProperty("tablePath")
    String tablePath;

    @JsonProperty("catalogInfo")
    Object catalogInfo;

    @JsonSetter(value = "tags", nulls = Nulls.FAIL, contentNulls = Nulls.FAIL)
    List<String> tags = List.of();

    /** Reads metadata from its DAT JSON file. */
    static TableInfo fromJsonPath(ObjectMapper mapper, Path jsonPath) throws IOException {
        return mapper.readValue(jsonPath.toFile(), TableInfo.class);
    }
}
