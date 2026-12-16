package delta.io.unified.internal.ffi;

/** Typed view of a Rust {@code ExternResult<T>} returned through FFI. */
public interface ExternResult<T> {

    int TAG_OK = 0;
    int TAG_ERR = 1;

    /** Return the result discriminant. */
    int tag();

    /** Decode the OK variant. Valid only when {@link #tag()} is {@link #TAG_OK}. */
    T value();

    /** Return the aliased opaque error pointer address for a non-OK result. */
    long errorAddress();
}
