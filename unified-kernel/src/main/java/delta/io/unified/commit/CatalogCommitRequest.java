package delta.io.unified.commit;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The commit request fields available through the pinned kernel FFI.
 * Metadata/protocol updates are rejected by the callback adapter because the FFI exposes only
 * their presence, not their values.
 */
public record CatalogCommitRequest(String tableId, Optional<StagedCommit> stagedCommit,
        OptionalLong latestBackfilledVersion) {
    public CatalogCommitRequest {
        Objects.requireNonNull(tableId, "tableId");
        Objects.requireNonNull(stagedCommit, "stagedCommit");
        Objects.requireNonNull(latestBackfilledVersion, "latestBackfilledVersion");
    }

    public record StagedCommit(long version, long timestamp, String fileName,
            long fileSize, long fileModificationTimestamp) {
        public StagedCommit { Objects.requireNonNull(fileName, "fileName"); }
    }
}
