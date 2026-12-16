### SCHEMA_ROUND_TRIP

**Applies when:** A change serializes or deserializes Delta schemas or types as JSON.

**Question:** Does the round trip use each type's required Delta representation and preserve
field names, `fields` array order, primitive parameters such as precision, nested structs, arrays
and maps, nullability and metadata?

**A finding must show:** Valid schema or supported JSON, the changed conversion and which
field, type, nullability or metadata it loses, changes or rejects.

**Do not flag:** JSON whitespace or object-key order changes that preserve the schema,
intentional schema evolution or rejection of types outside the declared support contract.
Kernel can apply documented defaults for absent metadata and for absent `nullable` when
metadata is also absent.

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
