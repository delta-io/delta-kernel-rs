### PARTITION_VALUE_ENCODING

**Applies when:** A change serializes or parses log `partitionValues`.

**Question:** Does conversion follow the Delta type and the operation's parsing contract?
The protocol maps empty strings of every type to null. Preserve `TIMESTAMP_NTZ` wall time
and fractions independently of process or reader time zone.

**A finding must show:** Type, input, changed conversion, actual value or error and the value
or representation the contract requires.

**Do not flag:** Equivalent permitted encodings, including legacy timestamps. For timestamps
with time zones, writes and checkpoint reconstruction may follow their documented UTC convention.
Kernel scans preserve empty string and binary values for Spark compatibility.
`PrimitiveType::parse_scalar` returns null. The scan exception changes neither protocol writes
nor other readers' obligations.

**Example input (illustrative):** A `TIMESTAMP_NTZ` partition holds `2026-01-02 12:00:00.123456`.

**Incorrect:** Shift to UTC and write `2026-01-02 20:00:00.123456`.

**Correct:** Write `2026-01-02 12:00:00.123456` unchanged.

**Basis:** Delta protocol,
[Partition Value Serialization](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization)
and [Schema Serialization Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format);
Kernel's partition parsing contracts in `kernel/src/expressions/scalars.rs`.
