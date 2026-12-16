### FILE_STATISTICS

**Applies when:** A change reads or writes Add or Remove statistics.

**Question:** Do `minValues`, `maxValues` and `nullCount` mirror schema nesting and honor tight
or wide bounds? Missing `tightBounds` means true. Count physical rows in `numRecords`. Require
it for files with DVs and check other feature-specific requirements.

**A finding must show:** Schema, file contents, statistics and how the change produces invalid
values, misinterprets them or prunes unsafely. An invalid bound alone suffices without a query.

**Do not flag:** Missing optional statistics, valid wide bounds or skipping an optimization
when statistics are insufficient. With wide bounds, `nullCount = 0` proves all valid rows
non-null and `nullCount = numRecords` proves all valid rows null. Treat any other wide-bound
`nullCount` as absent. Checkpoint Removes omit statistics (see `REMOVE_ACTION_SEMANTICS`).

**Example input (illustrative):** Nested integer column `s.x` contains 1 and 9.

**Incorrect:** Write `minValues = {"s": {"x": 9}}`, allowing pruning for `s.x = 1`.

**Correct:** Write tight `minValues = {"s": {"x": 1}}` and `maxValues = {"s": {"x": 9}}`.
If unavailable and optional, omit both and keep the file unless other statistics exclude it.

**Basis:** Delta protocol,
[Per-file Statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics).
