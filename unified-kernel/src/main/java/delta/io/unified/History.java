package delta.io.unified;

import java.util.OptionalLong;

import delta.io.unified.engine.Engine;
import delta.io.unified.internal.ffi.HistoryFFI;

/** History queries over retained transaction-log files and catalog commit boundaries. */
public final class History {
    private History() {}

    /**
     * Finds the earliest published or reconstructable version at an encoded log-root URL.
     * The URL must include the trailing slash after {@code _delta_log/}.
     *
     * @param engine caller-owned engine, which must remain open during this call
     * @param logRootUrl encoded transaction-log directory URL
     * @param earliestRatifiedCommitVersion optional earliest catalog-ratified version
     * @param commitType whether reconstruction is required
     * @return the earliest retained version
     * @throws delta.io.unified.exceptions.RustException if history cannot be resolved
     * @throws IllegalStateException if the engine is closed
     */
    public static long getEarliestCommit(Engine engine, String logRootUrl,
            OptionalLong earliestRatifiedCommitVersion, HistoryCommitType commitType) {
        return HistoryFFI.getEarliestCommit(
            engine, logRootUrl, earliestRatifiedCommitVersion, commitType);
    }
}
