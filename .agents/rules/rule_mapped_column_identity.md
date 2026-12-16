### MAPPED_COLUMN_IDENTITY

**Applies when:** A change resolves user-data fields, partition values or column statistics.

**Question:** Does lookup use `Snapshot::schema()` and the mapping mode? In data files use physical
names in name mode and field IDs in id mode. For partition values and statistics use physical
names in both modes.

**A finding must show:** Valid schema and stored data, the names or IDs the change confuses and
the wrong value, missing field or pruning decision.

**Do not flag:** Display names in none mode despite stale mapping metadata, unmapped protocol
action or system fields, or explicit logical-to-physical conversion before lookup.

**Example input (illustrative):** In name mode, partition column `country` becomes `region` but
keeps physical name `col-a`. An Add stores `partitionValues = {"col-a": "CA"}`.

**Incorrect:** Look up `region` and treat the missing entry as the value.

**Correct:** Resolve `region` to `col-a` via the snapshot schema and return `"CA"` under `region`.

**Basis:** Delta protocol,
[Column Mapping](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping).
