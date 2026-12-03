### rule_21: changed paths avoid material unnecessary work

**Applies when:** Reviewing changed paths that allocate, clone, perform I/O, or repeat computation,
including loops and validation whose result a caller may need again.

**Question:** Does the changed path perform material work that can be avoided while preserving
behavior, ownership, and lifetime requirements? Consider repeated reads, copies, allocations, and
algorithmic cost for reachable workloads. Correctness takes priority over optimization.

**A finding must show:** The changed path, a reachable workload, the concrete avoidable cost, and
a behavior-preserving alternative. Operation counts or copied data sizes can establish the cost;
a benchmark is not mandatory. Do not invent latency estimates or infer severity from a construct.

**Do not flag:** Ownership-required copies, justified shared lifetimes, useful caching, or small
test allocations. A `Clone`, `Arc`, or nested loop alone proves no defect. A validator need not
return a payload unless doing so avoids demonstrated redundant work at its callers.

**Example input (illustrative):** A caller validates and then consumes the same immutable JSON
object. Validation already reads and parses the entire object, and the parsed value can be moved
to the caller without changing the validation result or its error behavior.

**Incorrect:** Discard the parsed value and have the caller read and parse that same object
again, doubling full-object reads and parses on every call.

**Correct:** Return the validated parsed value and let this caller consume it, preserving the
same checks and errors with one read and parse. Account for other callers before changing a
shared API; a wrapper can preserve their existing contract.

**Basis:** The affected operation's API and workload. For provenance, see the
[original Maintainer guidance](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/.github/omnigent/reviewer/shared/maintainer.md).
