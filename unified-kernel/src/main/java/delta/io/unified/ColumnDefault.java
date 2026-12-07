package delta.io.unified;

import java.util.Objects;

/** A kernel column default expressed as the SQL text exposed by the FFI. */
public record ColumnDefault(String sql) {
    public ColumnDefault { Objects.requireNonNull(sql, "sql"); }
}
