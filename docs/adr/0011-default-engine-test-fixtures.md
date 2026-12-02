# Make async ordering and statistics fixtures explicit

The JSON test store performs the real GET before imposing artificial completion order. HEAD
requests bypass that queue because file metadata probes must not consume content-read positions.
One mutex covers the completion queue and registered wakers, keeping removal of a completed key
and registration/waking of its successor synchronized. A successor can already be waiting, can
arrive later, or the queue can be empty. On a multi-thread executor, the serialization point is
the wake operation; returning a result alone does not enforce cross-thread order. The fixture's
duplicate-request limitation is tracked in a local issue draft.

Task-spawning iterators are lazy. The ordering test consumes and awaits them before reading its
synchronous result channel, then drops the remaining sender so channel exhaustion is observable.
Tokio tasks do not require awaiting their join handles merely to start running.

Statistics fixture comparisons accept equivalent Spark and Arrow timestamp formatting, including
UTC suffixes and trailing fractional zeros. They compare keys Spark publishes; single-shot
collection separately checks fields Spark omits, including `tightBounds`. Overflow tests seed
internal counters to exercise checked addition without allocating an impossible row count. A
schema-equal/nested-name mismatch fixture disables Arrow's field-name matching deliberately.

Shared default-engine test helpers live in a sibling workspace crate. A normal dependency from
the engine to the broader `test_utils` crate would cycle back through the engine. The separate
helper crate lets the engine's tests share conversions and assertions without that cycle.

Source: [`json.rs`](../../default-engine/src/json.rs), `OrderedGetStore` and ordering tests;
[`stats.rs`](../../default-engine/src/stats.rs), `assert_stats_match` and accumulator regression
tests; [`test-utils/src/lib.rs`](../../default-engine/test-utils/src/lib.rs).
