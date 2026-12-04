### rule_09: present statistics are valid and correctly serialized

**Applies when:** Reviewing file statistics written to or read from Add/Remove actions.

**Question:** Do `minValues`, `maxValues`, and `nullCount` mirror the data schema and describe the
file according to their tight/wide-bound semantics? Absent `tightBounds` means true. Is
`numRecords` the physical record count? DV-bearing logical files require it; check other statistics
requirements under the conditions of the affected table features.

**A finding must show:** The schema, relevant file contents, produced or consumed statistics,
and the invalid statistic, incorrect interpretation, or unsound file exclusion caused by the change.
An invalid bound can establish the defect without reproducing a particular pruning query.

**Do not flag:** Missing optional statistics, valid wide bounds, or declining an optimization when
statistics carry insufficient information. With wide bounds, `nullCount = 0` proves all valid
rows non-null in that column, and `nullCount = numRecords` proves all valid rows null. Treat any
other wide-bound `nullCount` as absent. Checkpoint Remove tombstones omit statistics (rule_06).

**Example input (illustrative):** A file has nested integer column `s.x` with values 1 and 9.

**Incorrect:** Write `minValues = {"s": {"x": 9}}`. A reader can then exclude the file for
`s.x = 1`, even though a matching row exists.

**Correct:** With tight bounds, write `minValues = {"s": {"x": 1}}` and
`maxValues = {"s": {"x": 9}}`, retaining the nested field structure. If these optional bounds
are unavailable, omit them and keep the file when the remaining statistics cannot exclude it.

**Basis:** Delta protocol,
[Per-file Statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics).
