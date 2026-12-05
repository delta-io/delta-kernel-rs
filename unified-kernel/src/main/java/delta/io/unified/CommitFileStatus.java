package delta.io.unified;

/**
 * Metadata for one commit JSON file in a commit range.
 *
 * @param version commit version represented by the file
 * @param file encoded file metadata
 */
public record CommitFileStatus(long version, FileMeta file) {
    /** Returns the exact encoded URL of the commit file. */
    public String path() {
        return file.location();
    }

    /** Returns the last-modified time in milliseconds since the epoch. */
    public long modificationTime() {
        return file.lastModified();
    }

    /** Returns the file size in bytes. */
    public long size() {
        return file.size();
    }
}
