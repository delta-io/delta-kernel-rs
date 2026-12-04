package delta.io.unified.internal.schema;

import java.util.List;
import java.util.Map;

/**
 * Build a schema of type S. For a struct, field specifications are of type F.
 *
 * <p>The {@code metadata} parameter on each {@code construct*} method carries the
 * Delta field metadata associated with the field, as a kernel-agnostic
 * {@code Map<String, Object>} (keys are always strings; values are untyped
 * {@link Object}). The map may be {@code null} or empty when the field carries no
 * metadata; implementations should treat both cases as "no metadata".
 *
 * <p><b>Value typing.</b> The FFI delivery path
 * (see {@code delta.io.unified.internal.ffi.SchemaConstructorAdapter}) types each value
 * from the kernel's {@code CMetadataValueKind} tag: numbers arrive as {@link Long},
 * booleans as {@link Boolean}, strings as {@link String}, and JSON as nested
 * {@link Map}/{@link List} structures or boxed JSON scalars ({@link Long},
 * {@link Double}, {@link Boolean}, {@link String}, or null). Direct in-JVM callers
 * (e.g. tests) may supply any of these runtime types; implementations should dispatch
 * on the runtime type rather than assume one.
 */
public interface SchemaConstructor<S, F> {
  F constructField(String name, DataType dataType, boolean isNullable,
                   Map<String, Object> metadata);
  F constructDecimal(String name, short precision, short scale, boolean isNullable,
                     Map<String, Object> metadata);
  F constructStruct(String name, List<F> fields, boolean isNullable,
                    Map<String, Object> metadata);
  F constructArray(String name, F elementTypeField, boolean isNullable,
                   Map<String, Object> metadata);
  F constructMap(String name, F keyTypeField, F valueField, boolean isNullable,
                 Map<String, Object> metadata);
  F constructGeometry(String name, String crs, boolean isNullable, Map<String, Object> metadata);
  F constructGeography(String name, String crs, String algorithm, boolean isNullable,
                       Map<String, Object> metadata);
  S constructSchema(List<F> fields);
}
