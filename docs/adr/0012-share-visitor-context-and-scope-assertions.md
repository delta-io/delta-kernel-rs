# Share visitor context and scope expression assertions

Lint authors use typed visitor builders with shared read-only providers and one optional mutable
local state value. Shared infrastructure owns traversal, effective commit state, historical joins,
physical evidence and provenance. Canonical Kernel types remain the semantic inputs; typestate
records requested capabilities rather than introducing per-rule context models.

Support callback passes, terminal expression assertions and terminal single-action Rust checks.
`assert_add_expr(predicate, name)` encapsulates action guards and relative field binding;
`assert_add(check_fn)` supplies canonical inputs and requested context to one Rust check. Both
return a finished check. This keeps generated invariants small without requiring per-rule traits or
error payload types. Callback passes retain multiple action hooks and end with `finish_commit()`
for relationships that need Rust or local state. Every form collects independent failures and
preserves localized gaps. Reuse Kernel's expression algebra and shared evaluation. Precommit's
first-error aggregation does not fit integrity reporting. See the
[lint conventions](../lint-conventions.md#scoped-assertions-and-callback-passes).

Commit and history visitors have distinct local-state lifetimes. Commit scratch resets per original
commit; history scratch persists per branch and supports cloning and equivalence comparison.
Observation of a checkpoint or CRC does not initialize replay. Reconstruction roots explicitly
establish only their qualified available state. Sharing equal table contents does not establish
equal path-sensitive rule executions or erase missing original history.

Assertion bounds follow the inspection's temporal scope. Shared analyses can read an explicit
earlier bootstrap prefix without expanding the asserted versions or changing rule-local state.
Queries retain known positive witnesses across gaps and require complete evidence for negative
claims. This keeps selected-version checks precise while full-history visitors retain their
missing-input contract.

The visitor bounds an aggregate query's complete input. Filtering, grouping and joins belong in
the query rather than an additional population model. Use Kernel aggregate declarations and the
synchronous executor, with exact ToSchema/TryFromStructData result contracts. Runtime query failure
fails inspection with its partial report; no subdivision or retry recovery. The
[visitor spec](../../.scratch/delta-integrity/visitor-spec.md) defines the migration contract.
