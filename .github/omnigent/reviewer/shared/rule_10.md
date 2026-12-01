### rule_10: partition values use the protocol's type-specific encoding

**Applies when:** Reviewing serialization or parsing of `partitionValues` in the Delta log.

**Question:** Does the column's Delta type determine its partition-value representation and
interpretation, including nulls and the distinction between timestamps with and without time zones?
Check the operation's documented parsing contract when assessing compatibility inputs.

**A finding must show:** The column type, input value or serialized string, changed conversion,
actual value or error, and the value or accepted representation required by the applicable contract.

**Do not flag:** Permitted legacy timestamp encodings, equivalent representations allowed by the
protocol, or preserving Kernel's documented scan compatibility behavior. The protocol maps empty
strings of every type to null. Kernel documents a Spark-compatible exception for scan: empty
string/binary values remain empty; `PrimitiveType::parse_scalar` maps them to null. This exception
does not change the protocol's write encoding or prescribe the behavior of other readers.
TIMESTAMP_NTZ has no time zone; ignoring a reader time zone for that type is correct.
For timestamps with time zones, write-side and checkpoint reconstruction may use their
documented UTC convention.

**Example input (illustrative):** A TIMESTAMP_NTZ partition value is
`2026-01-02 12:00:00.123456`.

**Incorrect:** Apply a local-to-UTC adjustment and serialize the partition value as
`2026-01-02 20:00:00.123456`, changing the stored local timestamp.

**Correct:** Preserve `2026-01-02 12:00:00.123456` as a timestamp without time zone, including its
fractional seconds, independently of the process or reader time zone.

**Basis:** Delta protocol,
[Partition Value Serialization](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization)
and [Schema Serialization Format](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#schema-serialization-format);
Kernel's [partition parsing contracts](../../../../kernel/src/expressions/scalars.rs).
