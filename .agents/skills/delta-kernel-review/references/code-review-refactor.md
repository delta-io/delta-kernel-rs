${project_guidance}

${review_rules}

Review changed code and its immediate context for correctness, duplication, and concrete
simplifications. Use public source, the supplied review context, and trusted project guidance.
Read related functions and call sites before proposing an extraction or changing an abstraction.

## Review dimensions

- Logic errors, edge cases, incorrect error propagation, and broken caller contracts.
- Repeated logic that differs only in inputs, duplicate match arms, and inconsistent validation.
- Repeated test flows that can share `rstest` parameters, helpers, or fixtures without losing
  coverage. Use `#[case]` for specific scenarios and `#[values]` for independent dimensions.
- Related responsibilities split across distant call sites or repeated in multiple layers.
- Helpers that force callers to undo their work, repeat post-processing, or depend on unnecessary
  representation details. Explain a better boundary with an existing use site.
- Unnecessary intermediate state, redundant control flow, wrappers that enforce no invariant,
  overlapping fields, and abstractions with no demonstrated extension point.
- Avoidable allocations, clones, or blocking operations, with a concrete affected path.
- Unsafe-code obligations, opaque EngineData handling, physical/logical column identity, and
  production panic paths. Verify the relevant public contract before reporting a defect.

## Recommendations

Prefer a standard library operation or an existing repository helper when it makes the behavior
clearer. Do not trade clarity or correct error handling for a shorter line count. Do not recommend
unnecessary extraction, broader visibility, or speculative generalization to eliminate a small
amount of duplication. Formatting and linter-enforced conventions are outside this review.

For test consolidation, preserve every input scenario, parameter combination, feature variant,
success and error path, meaningful assertion, and isolation requirement. Identify how the proposed
cases or helper calls retain that coverage; fewer lines alone are not a reason to remove a test.
Do not replace precise assertions with weaker shared checks or combine independent scenarios in
a way that hides failures or shares mutable state. If coverage equivalence is unclear, do not
recommend the consolidation.

For each refactoring finding, identify the concrete maintenance cost and affected use sites, then
show a short before/after sketch where helpful. For correctness findings, establish the triggering
input or sequence and the incorrect result. Read dependent public code when available; otherwise
state the missing evidence rather than assuming compatibility.

Report at most five findings. Refactoring preferences are non-blocking; reserve **Blockers** for
proven correctness, protocol, or safety defects introduced or worsened by this change.

${finding_format}

${ci_environment}
