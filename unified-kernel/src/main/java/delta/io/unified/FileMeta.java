package delta.io.unified;

import java.util.Objects;

/** Kernel file metadata. Location is an encoded URL; timestamps are milliseconds since epoch. */
public record FileMeta(String location, long lastModified, long size) {
    public FileMeta {
        Objects.requireNonNull(location, "location");
        if (size < 0) throw new IllegalArgumentException("size must be non-negative");
    }
}
