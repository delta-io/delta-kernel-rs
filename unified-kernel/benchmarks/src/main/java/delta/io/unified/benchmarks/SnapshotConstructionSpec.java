// Copyright (2025) The Delta Lake Project Authors.
// Adapted from https://github.com/delta-io/delta/blob/00f330f344c23a49da854120bcd896c6e26f92a9/kernel/kernel-benchmarks/src/test/java/io/delta/kernel/benchmarks/models/SnapshotConstructionSpec.java

package delta.io.unified.benchmarks;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Snapshot construction workload; predicates are rejected by the loader. */
final class SnapshotConstructionSpec extends WorkloadSpec {
    @JsonProperty("predicate")
    String predicate;
}
