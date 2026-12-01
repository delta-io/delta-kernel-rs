### rule_11: schema serialization preserves Delta schema meaning

**Applies when:** Reviewing JSON serialization or deserialization of Delta schemas and data types.

**Question:** Does the Delta JSON representation preserve field names and order, primitive type
parameters, nested struct/array/map types, nullability, and field metadata through the changed
round trip? Use the Delta schema representation required by the affected type.

**A finding must show:** A valid input schema or supported JSON representation, the changed
conversion, and the field, type, nullability, or metadata information lost, changed, or rejected.

**Do not flag:** JSON whitespace or object-key ordering differences that preserve the schema.
The `fields` array order is meaningful. Kernel documents defaults for omitted metadata and for
omitted `nullable` when metadata is also absent; those inputs may normalize on serialization.
A round trip need not reproduce the original JSON bytes.
Rejecting a type outside the implementation's declared support is legitimate.
An intentional schema evolution operation is not a serialization round trip.

**Example input (illustrative):** In a valid name-mapped table, field `id` has type `integer`,
`nullable = false`, and metadata
`{"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-id"}`.

**Incorrect:** Serialize the field without `delta.columnMapping.physicalName`, losing the
physical name needed to resolve the stored column.

**Correct:** Preserve the type, false nullability, and both mapping metadata entries in the
field's JSON representation, even if whitespace or object-key ordering changes.

**Basis:** Delta protocol,
[Schema Serialization Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format),
including Struct Type, Struct Field, Array Type, Map Type, and Column Metadata;
Kernel's [schema types and serialization](../../../../kernel/src/schema/mod.rs).
