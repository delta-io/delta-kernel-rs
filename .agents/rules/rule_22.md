### rule_22: responsibilities follow abstraction contracts

**Applies when:** Reviewing changed interfaces, abstraction boundaries, or the allocation of
policy, protocol, engine, and caller responsibilities.

**Question:** Does the component responsible for a decision make that decision? Check whether
reusable code must implement caller policy, or whether callers or protocol code must unnecessarily
depend on lower-level implementation details.

**A finding must show:** Identify the decision, the component currently making it, and the component
that should make it. Explain the concrete cost for affected callers or implementations. Give a
workable alternative that preserves required behavior.

**Do not flag:** A narrow interface, one caller, or similar caller and callee signatures alone.
A wrapper can intentionally own policy. An optional engine capability with a conservative default
can respect the engine contract without every implementation supporting it.

**Example input (illustrative):** A Kernel write needs a Delta table-feature eligibility check
followed by a JSON write through the engine.

**Incorrect:** Require every `JsonHandler` implementation to interpret the table's protocol and
decide whether the feature permits the write. Each storage implementation must reproduce Kernel's
protocol decision.

**Correct:** Kernel makes the feature eligibility decision and asks `JsonHandler` to write the
permitted JSON. Storage implementations retain responsibility for performing that I/O.

**Basis:** [Former abstraction and layering criteria](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/.github/omnigent/reviewer/agents/architecture-reviewer/REVIEW.md#your-mission) (superseded by this rule),
the [Kernel/engine boundary](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/AGENTS/architecture.md#boundaries-that-matter-in-implementation-work),
and the [`Engine` contract](https://docs.rs/delta_kernel/latest/delta_kernel/trait.Engine.html).
