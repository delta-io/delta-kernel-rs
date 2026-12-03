### rule_26: code placement and API form fit their concern

**Applies when:** Reviewing the crate or module of a helper, type, or API, or its form as an
inherent method, free function, or trait operation.

**Question:** Does the chosen crate, module, or API form fit the operation's responsibilities and
actual callers? Check for unnecessary dependencies or work imposed on callers. Compare related
operations on the same type and explain relevant differences.

**A finding must show:** Identify the operation, affected callers, and concrete cost of its placement
or API form. Examples include importing unrelated code, constructing an otherwise unnecessary
object, or duplicating conversions between API types. Describe an alternative that removes the cost
while preserving required behavior. Cite relevant related operations, or state that none were found.

**Do not flag:** A helper solely because it sits beside its only caller, or an adapter solely
because it is consumer-specific. A different contract can justify a different API form.
Sibling precedent is evidence, not mandatory uniformity. A helper does not require dedicated tests
merely because it exists; test effectiveness belongs to the test-coverage reviewer. Names and
syntax spelling belong to the maintainer reviewers.

**Example input (illustrative):** Scan and checkpoint code need the same consumer-independent
expression traversal. The traversal does not use scan state.

**Incorrect:** Put the traversal on a scan-specific type and require checkpoint code to construct
that type and import scan-specific dependencies just to traverse an expression.

**Correct:** Put the reusable traversal with expression transforms and let both consumers use it
without constructing scan state. Keep scan-specific adaptation beside its scan caller.

**Basis:** [Former placement and form criteria and sibling investigation](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/.github/omnigent/reviewer/agents/architecture-reviewer/REVIEW.md) (superseded by this rule),
and Kernel's [shared transform infrastructure](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/kernel/src/transforms/mod.rs).
