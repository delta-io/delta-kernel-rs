package delta.io.unified.snapshot;

import java.util.Objects;
import java.util.Optional;

/**
 * Application transaction version retained in snapshot hints and checkpoints.
 * The application ID is required. An absent update timestamp uses Optional.empty().
 */
public record SetTransaction(String appId, long version, Optional<Long> lastUpdated) {
    /** Creates an application transaction with an optional update timestamp. */
    public SetTransaction {
        Objects.requireNonNull(appId, "appId");
        Objects.requireNonNull(lastUpdated, "lastUpdated");
    }
}
