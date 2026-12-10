package delta.io.unified;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Log files and publication state retained by a snapshot, copied without I/O.
 * Values stay valid after the snapshot closes and may be stale; staged paths can outlive
 * publication.
 *
 * @param logRoot encoded URL of the table's log directory
 * @param endVersion last version represented by the segment
 * @param checkpointVersion selected checkpoint version, if present
 * @param commitFiles retained commits in ascending version order, including staged commits
 * @param compactionFiles retained compactions sorted by start version then end version, ascending
 * @param checkpointFiles selected top-level checkpoint files, excluding sidecars
 * @param latestCommitFile retained end-version commit, even if subsumed by the checkpoint
 * @param latestCrcFile retained CRC file, which may precede the end version
 * @param maxPublishedVersion highest published commit version recorded; empty if no watermark
 *     is recorded, independently of retained staged paths
 */
public record LogSegment(
        String logRoot,
        long endVersion,
        OptionalLong checkpointVersion,
        List<FileMeta> commitFiles,
        List<FileMeta> compactionFiles,
        List<FileMeta> checkpointFiles,
        Optional<FileMeta> latestCommitFile,
        Optional<FileMeta> latestCrcFile,
        OptionalLong maxPublishedVersion) {
    /** Copies all file lists; optional fields must use empty values rather than null. */
    public LogSegment {
        Objects.requireNonNull(logRoot, "logRoot");
        Objects.requireNonNull(checkpointVersion, "checkpointVersion");
        commitFiles = List.copyOf(commitFiles);
        compactionFiles = List.copyOf(compactionFiles);
        checkpointFiles = List.copyOf(checkpointFiles);
        Objects.requireNonNull(latestCommitFile, "latestCommitFile");
        Objects.requireNonNull(latestCrcFile, "latestCrcFile");
        Objects.requireNonNull(maxPublishedVersion, "maxPublishedVersion");
    }
}
