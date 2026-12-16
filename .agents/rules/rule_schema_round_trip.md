### SCHEMA_ROUND_TRIP

**Applies when:** A change serializes or deserializes Delta schemas or types as JSON.

**Question:** Does the Delta representation preserve field names and `fields` array order,
primitive parameters such as precision, nested structs, arrays and maps, nullability and metadata?

**A finding must show:** Valid schema or supported JSON, the changed conversion and which
field, type, nullability or metadata it loses, changes or rejects.

**Do not flag:** Whitespace or object-key order changes, intentional schema evolution or
rejection of unsupported types under the declared contract. Kernel may normalize omitted
metadata and, when metadata is also absent, omitted `nullable` to documented defaults.

**Example input (illustrative):** On a valid name-mapped table, integer field `id` has
`nullable = false` and metadata
`{"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-id"}`.

**Incorrect:** Drop `delta.columnMapping.physicalName`, losing the stored column's identity.

**Correct:** Preserve the integer type, false nullability and both mapping entries regardless
of JSON object-key order.

**Basis:** Delta protocol,
[Schema Serialization Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format),
including Struct Type, Struct Field, Array Type, Map Type, and Column Metadata;
Kernel's schema types and serialization in `kernel/src/schema/mod.rs`.
