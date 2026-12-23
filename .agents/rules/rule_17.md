### rule_17: duplicate representations and unsafe helper reuse

**Applies when:** Reviewing newly added private helpers (such as comparators, schema/predicate
utilities, or path/commit helpers) or validation logic that may overlap with an existing helper in
a sibling utility module (for example, `kernel/src/schema/compare.rs`) or repeat logic across
multiple sites in the selected diff.

**Question:** After searching sibling utility modules for an existing helper, do two sites maintain
the same invariant independently so they can drift, and does the existing helper preserve every
comparison and feature-flag constraint the caller requires?

**A finding must show:** Which concrete invariant both sites maintain, how the copies can drift,
and confirmation that the recommended shared helper preserves required semantics (such as metadata
sensitivity or nested field order) and is available under the caller's feature flags.

**Do not flag:** Separate implementations whose invariants intentionally differ (for example, one
that compares field metadata and one that ignores it) or when reusing a helper would couple
unrelated layers or feature gates.

**Example input (illustrative):** A PR adds a custom schema comparator in `update_table.rs` that
checks field names, types, and nested field order alongside an existing helper in
`kernel/src/schema/compare.rs`.

**Incorrect:** Recommend replacing a metadata-sensitive check with an existing helper that ignores
metadata.

**Correct:** Recommend reusing the sibling helper only when it preserves the required comparisons
and is available under the caller's feature flags; otherwise note the exact semantic difference.

**Basis:** [Schema comparison helpers](../../kernel/src/schema/compare.rs),
[module map](../../AGENTS/architecture.md), and PRs #4431 and #4253.
