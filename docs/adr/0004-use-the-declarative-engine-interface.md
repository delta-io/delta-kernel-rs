# Use the declarative interface for every Engine interaction

The checker requires the Engine's `PlanExecutor` and submits file listing and original-byte reads
as `IoOperation`s. A missing executor or an invalid result is an inspection error. There is no
fallback to the imperative storage, JSON, Parquet, or evaluation handlers.

Raw-byte operations preserve missing fields, nulls, duplicate keys, and original value types.
The pure Rust assertions consume that evidence; a projected JSON scan would erase information
they need. This preserves the independent validation boundary while giving the engine ownership
of I/O execution. Additional engine work must use the same declarative interface.

The default writer engine does not expose a plan executor. Integration tests inspect its store
through `SyncPlanExecutor` on an engine whose legacy handlers panic. This exercises the complete
writer-to-checker path without silently adapting an imperative-only reader.
