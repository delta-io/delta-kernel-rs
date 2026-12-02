# Separate column identity, physical paths, and allocation

[`column_mapping`](../../kernel/src/table_features/column_mapping.rs) distinguishes protocol
support from mode enablement: a feature alone does not enable mapping, and an unsupported mode
property is ignored. Mapping IDs are globally unique, while physical names need only be unique
among siblings to make complete paths unique. Physical conversion relies on validated logical
annotations; metadata columns and protocol-owned Variant/File internals are outside that mapping.

Real StructFields receive IDs before synthetic array/map slots to preserve Spark allocation
order. Connector-supplied IDs and physical names survive allocation, and new IDs start above the
preserved global maximum. Synthetic slot IDs live on the nearest StructField as physical-name-rooted
paths in `delta.columnMapping.nested.ids`. File values reserve contiguous IDs for their fixed
subfields, including when a File occupies a synthetic slot. Allocation recognizes the legacy
`parquet.field.nested.ids` key separately from the canonical key; see
[delta#6688](https://github.com/delta-io/delta/issues/6688).

[`StructField::logical_to_physical_metadata`](../../kernel/src/schema/mod.rs) writes the ecosystem
`parquet.field.id` key in both Name and Id modes and roots collation paths at physical field names.
Read conversion tolerates inert mapping metadata after mapping is disabled; strict writer
validation and presence-based stripping have different responsibilities. Stripping detection
counts malformed values by key presence. Mode gating remains at callers, while the helper compares
current and candidate annotations. A successful path visitor establishes a nonempty field stack;
the metadata-presence transform skips further local key scans after a match without assuming
global traversal termination. Nested-ID bounds and collision validation remain tracked in
[#2551](https://github.com/delta-io/delta-kernel-rs/issues/2551).
