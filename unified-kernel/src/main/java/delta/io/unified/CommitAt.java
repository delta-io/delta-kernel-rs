package delta.io.unified;

/**
 * A commit version and its timestamp in milliseconds since the Unix epoch.
 * Uses the in-commit timestamp when enabled, otherwise the commit file's modification time.
 * Values are copied and remain usable after the snapshot and engine close.
 */
public record CommitAt(long version, long timestamp) {}
