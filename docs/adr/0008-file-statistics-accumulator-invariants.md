# Keep raw bounds until file statistics are complete

`FileStatsAccumulator` stores raw bounds during row-group merging and truncates only in `finish`.
Truncating an unrepresentable maximum too early would replace it with a null; a later reduction
could ignore that null and select a smaller bound, causing incorrect data skipping. For example,
merging a string of 65 U+10FFFF characters with `apple` and then `banana` must not publish `banana`
as the file maximum. Keeping the original maximum until finishing safely leaves the bound absent.

Every row group must have the same original Arrow schema, including metadata, and the same
resulting nested statistics shape. Comparing statistics shapes alone loses type distinctions
between null-count-only columns; Arrow schema equality can also overlook mismatched nested names
in underlying arrays. Diagnostics use `Debug` to include schema metadata. Logical interval types
must come from the kernel physical schema because Arrow represents year-month and day-time
intervals as ordinary Int32 and Int64 columns.

Any merge error permanently fails the accumulator so already-merged row groups cannot become
publishable partial statistics. Counts use checked addition; null count leaves and null
`tightBounds` are errors rather than assumed zero counts or assumed tight bounds. Unknown
top-level statistics sections indicate internal shape errors. A zero-row batch is a real merged
row group, distinct from an accumulator that received no row groups.

Source: [`stats.rs`](../../default-engine/src/stats.rs), `AccumulatorState`,
`FileStatsAccumulator`, `merge_raw_stats`, and `reduce_stats`.
