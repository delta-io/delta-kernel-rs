# Validate special schema types at their owning boundary

[`schema` validation](../../kernel/src/schema/validation.rs) reuses the recursive transform
machinery without rewriting values. Casefolded paths use NUL separators so literal dotted names
cannot collide with nested paths. Newlines remain invalid even with column mapping. Unsupported
SQL invariants fail closed, including on Variant fields, because Kernel cannot evaluate them.
Nested types are validated when constructed, allowing enclosing checks to rely on those results.

Variant and File internals belong to their protocols rather than the user schema: mapping does
not recurse into them, Variant cannot carry metadata columns, and its required internal fields
do not make the user schema nonnullable. File subfields remain addressable for statistics,
predicates, and clustering. File is never a comparable map key, including inside nested keys.
An opaque UDT cannot hide a File in `sqlType`, and its required wire members remain separate from
engine annotations. File and Variant require reader-writer feature declarations on both sides;
the File validation/write helpers' engine dependency has its own compile-time feature boundary.
See [`file_utils`](../../kernel/src/schema/file_utils.rs),
[`variant_utils`](../../kernel/src/schema/variant_utils.rs), and
[`user_defined`](../../kernel/src/schema/user_defined.rs).

[`void_utils`](../../kernel/src/schema/void_utils.rs) rejects Void-containing structs inside
arrays/maps when schema stripping cannot be reconstructed by runtime expression traversal.
Stripping the only interior Void can remove its container. Defaults preserve raw SQL even when
literal parsing fails so connectors can evaluate it; the evaluator fixture constructs a
nonliteral explicitly because the current parser only emits literals. Nested generation metadata
does not enable nested generated-expression evaluation. Nested StructFields own their collation
annotations. See [`column_default`](../../kernel/src/schema/column_default.rs),
[`generated_column`](../../kernel/src/schema/generated_column.rs), and
[`collation_utils`](../../kernel/src/schema/collation_utils.rs).
