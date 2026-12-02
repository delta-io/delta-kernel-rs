# Make schema fixtures distinguish plausible incorrect implementations

Schema fixtures deliberately preserve distinctions that ordinary round trips can hide. Raw JSON
in [`schema` tests](../../kernel/src/schema/mod.rs) retains duplicate keys until deserialization.
The [mapping reader tests](../../kernel/tests/integration/features/column_mapping.rs) omit physical
names in Id-mode files and assert every output value to catch positional lookup and silent null
substitution. [UDT tests](../../kernel/tests/integration/read/user_defined.rs) reverse storage fields
to distinguish name lookup from position and leave opaque `sqlType` internals unmapped. The
[nullability fixture](../../kernel/tests/integration/read/schema_nullability.rs) exercises an
Arrow child that allows nulls while Delta requires a value whenever its nullable parent is present.

[Collation fixtures](../../kernel/tests/integration/features/collations/passthrough.rs) choose bounds
whose collation order differs from binary order, simulate protocol upgrades directly when ALTER
cannot enable features, and remove binary bounds to isolate struct-only stats synthesis. The
[connector fixture](../../kernel/tests/integration/features/collations/connector.rs) has one row
per file so an ID predicate precisely represents selected files.

[Mapping writer tests](../../kernel/tests/integration/write/column_mapping.rs) construct log
commits directly when they need states that CREATE validation rejects, and allow repeated leaf
physical names under different full paths. These are intentional negative/read-compatibility
fixtures. [Creation tests](../../kernel/tests/integration/create_table/column_mapping.rs) reload
Snapshots to exercise the read validator. [Nested-ID footer tests](../../kernel/tests/integration/write/nested_field_ids.rs)
write empty batches because a schema-only Parquet file is sufficient to check field IDs.
