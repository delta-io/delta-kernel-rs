### rule_04: mapped user-data identity

**Applies when:** Reviewing mapped user-data fields, partition-value lookup, or column statistics.

**Question:** Does code derive user-data identity from `Snapshot::schema()` and the table's mapping
mode, resolving data-file columns by physical name in name mode or field ID in id mode, and
partition values and statistics by physical names in both mapped modes?

**A finding must show:** A valid mapped schema and stored data, the logical and physical name or
field ID the changed code confuses, and the resulting incorrect value, missing field, or pruning
decision.

**Do not flag:** Mapping-none tables using display names, even if stale mapping metadata remains.
Protocol action fields and other system-schema columns are not subject to user-data column mapping.
An explicit conversion from logical to physical identity before lookup is legitimate.

**Example input (illustrative):** With `delta.columnMapping.mode` set to `name`, a partition
column is renamed from `country` to `region` while retaining physical name `col-a`. An Add stores
`partitionValues = {"col-a": "CA"}`.

**Incorrect:** Look up `region` in that map and treat the absent key as the column's value.

**Correct:** Resolve `region` to physical name `col-a` using the snapshot schema, then retrieve
`"CA"` from the partition map. Return the column under its logical name to the caller.

**Basis:** Delta protocol,
[Column Mapping](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#column-mapping).
