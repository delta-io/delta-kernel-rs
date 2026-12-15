### rule_29: tests execute reliably and independently

**Applies when:** Reviewing test ordering, shared state, timing, concurrent work or runtime setup.

**Question:** Can the test exercise and observe its intended behavior without relying on another
test's execution order or uncontrolled scheduling? Check supported parallel `cargo test` execution
as well as nextest's usual process isolation. Check that async/runtime setup supports the called
operations, including checkpointing's multi-threaded runtime requirement.

**A finding must show:** The shared state, execution-order or timing assumption, or incompatible
runtime setup. Explain a specific execution order, interaction or runtime call that makes the
test pass incorrectly, fail unexpectedly or deadlock.
Investigate timestamp comparisons that assume ordering, sleeps used to infer progress, threads or
async tasks without synchronization, and failures under load; establish the actual failure.

**Do not flag:** A timestamp, sleep, thread or async task by itself. Controlled clocks, appropriate
barriers, independent capture buffers and intentionally synchronized race tests are legitimate.
Parallel execution is not a defect when the state and assertions remain independent.

**Example input (illustrative):** Parallel tests A and B write tables in the same temporary
directory. A expects to read its table while B removes that directory during cleanup.

**Incorrect:** Rely on nextest's process isolation or the usual completion order. A can read
after B's cleanup and fail because its table has disappeared.

**Correct:** Give each test its own temporary table directory, retaining its lifetime until the
test's operations finish. B's cleanup then cannot remove A's table.

**Basis:** Project
[runtime guidance](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS.md#common-gotchas)
and [table setup helpers](https://github.com/delta-io/delta-kernel-rs/blob/main/AGENTS/testing.md);
the Test coverage reviewer's independence and flakiness criteria.
