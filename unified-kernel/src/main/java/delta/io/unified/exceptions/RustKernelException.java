package delta.io.unified.exceptions;

/** A Rust {@code Error::Kernel} with its error discriminant and message preserved across FFI. */
public class RustKernelException extends RustException {

    /** Sentinel for an exception constructed without a known kernel etype. */
    public static final int UNKNOWN_ETYPE = -1;

    private final int etype;

    public RustKernelException(String message) {
        this(null, UNKNOWN_ETYPE, message);
    }

    public RustKernelException(String message, Throwable cause) {
        super(null, message, cause);
        this.etype = UNKNOWN_ETYPE;
    }

    public RustKernelException(String op, int etype, String message) {
        super(op, message);
        this.etype = etype;
    }

    /** Creates a coded Kernel error with its native diagnostics. */
    public RustKernelException(String op, int etype, String message, Diagnostics diagnostics) {
        super(op, message, diagnostics.sourceMessages(), diagnostics.backtrace(),
            diagnostics.omittedSourceCount());
        this.etype = etype;
    }

    /**
     * The kernel {@code KernelError} discriminant that produced this error, or
     * {@link #UNKNOWN_ETYPE} when it was not captured (e.g. a Java-side failure
     * wrapped through the cause constructor). Values mirror {@code enum FFIKernelError}
     * in {@code delta_kernel_ffi.h}.
     */
    public int etype() {
        return etype;
    }

    /** The typed FFI variant, or UNRECOGNIZED for an unavailable or newer discriminant. */
    public KernelError kind() {
        return KernelError.fromDiscriminant(etype);
    }
}
