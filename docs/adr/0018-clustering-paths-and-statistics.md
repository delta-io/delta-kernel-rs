# Persist physical clustering paths and collect mandatory statistics

[`clustering`](../../kernel/src/clustering.rs) normalizes user path casing to the schema, then
persists physical paths when mapping is enabled. Eligibility is narrower than primitive type
membership: Boolean and Binary are excluded. Domain metadata serialization operates on a typed
`Vec<Vec<String>>` payload without unsupported JSON map keys.

Clustering columns require statistics even beyond the default indexed-column limit; the
[creation fixture](../../kernel/tests/integration/create_table/clustering.rs) places a column past
that limit to establish the requirement. For all-null clustering columns, JSON omits null bounds
while retaining `nullCount`; see the
[end-to-end fixture](../../kernel/tests/integration/features/clustering_e2e.rs). The
[mapped-table fixture](../../kernel/tests/integration/create_table/column_mapping.rs) checks that
domain metadata stores physical names.
