package delta.io.unified.internal.ffi;

/** Discriminants of the schema visitor trampoline. */
public final class SchemaKinds {
    public static final int KIND_STRUCT        = 0;
    public static final int KIND_ARRAY         = 1;
    public static final int KIND_MAP           = 2;
    public static final int KIND_DECIMAL       = 3;
    public static final int KIND_STRING        = 4;
    public static final int KIND_LONG          = 5;
    public static final int KIND_INTEGER       = 6;
    public static final int KIND_SHORT         = 7;
    public static final int KIND_BYTE          = 8;
    public static final int KIND_FLOAT         = 9;
    public static final int KIND_DOUBLE        = 10;
    public static final int KIND_BOOLEAN       = 11;
    public static final int KIND_BINARY        = 12;
    public static final int KIND_DATE          = 13;
    public static final int KIND_TIMESTAMP     = 14;
    public static final int KIND_TIMESTAMP_NTZ = 15;
    public static final int KIND_VARIANT       = 16;
    public static final int KIND_VOID          = 17;
    public static final int KIND_INTERVAL_YEAR_MONTH = 18;
    public static final int KIND_INTERVAL_DAY_TIME   = 19;
    public static final int KIND_GEOMETRY      = 20;
    public static final int KIND_GEOGRAPHY     = 21;
    public static final int KIND_USER_DEFINED  = 22;
    private SchemaKinds() {}
}
