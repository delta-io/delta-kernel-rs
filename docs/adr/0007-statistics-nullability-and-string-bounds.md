# Preserve logical nulls and conservative string bounds in file statistics

Variant values are Arrow structs but terminal statistics leaves, so their null counts apply to
the whole value without descending into its physical fields. Ordinary structs propagate their
validity mask to descendants. Dictionary leaves use logical null counts because valid keys can
point to null values. Void arrays synthesize null counts from their length because Arrow's null
array has no validity buffer and its inherited physical null count can be zero. Collections,
intervals, and designated file subfields receive null counts without ordered min/max bounds.

Missing primitive bounds are represented by typed, null-valued fields in the in-memory statistics
struct. The stats verifier can then find the column and validate all-null data; JSON serialization
omits null fields to match Spark's output. Boolean and binary bounds are not produced by the
current primitive aggregator, so verifier fixtures exercise their all-null cases.

String statistics use a 32-character prefix policy. This particular length is an implementation
choice; the Delta protocol requires conservative bounds, not that numeric prefix length. Maximum
bounds append a tie-breaker chosen from the first removed character: ASCII DEL for characters
below it, otherwise U+10FFFF. A truncation point at U+10FFFF must be skipped because no greater
tie-breaker exists. The search is bounded; when no safe point is found, no upper bound is
published. The 32-byte early-return shortcut also conservatively omits some short multibyte
maxima; that limitation is tracked in a local issue draft.

Source: [`stats.rs`](../../default-engine/src/stats.rs), `compute_column_stats`,
`truncate_min_string`, and `truncate_max_string`; [Delta per-file statistics](https://github.com/delta-io/delta/blob/master/PROTOCOL.md#per-file-statistics).
