# Preserve schema order, metadata, and explicit sharing

[`StructType`](../../kernel/src/schema/mod.rs) uses an ordered name index so field order survives
serialization without making every name lookup linear. Metadata columns have a separate lookup
map; logical field names remain case-insensitively unique. `Clone` preserves deep-copy behavior,
while `share_selected_fields` makes sharing explicit. `ColumnName` is re-exported here because
schema consumers need paths independently of expression construction.

`MetadataValue::Other` preserves arbitrary JSON allowed by the StructField metadata wire format.
The reserved-key set also recognizes Spark's `comment` and `EXISTS_DEFAULT` keys outside
`ColumnMetadataKey`. The schema derive helpers carry `allow_null_container_values` into container
field construction; their type-only test fixtures intentionally do not read stored field values.

Sources: [`metadata_key`](../../kernel/src/schema/metadata_key.rs),
[`derive_macro_utils`](../../kernel/src/schema/derive_macro_utils.rs).
