### rule_23: public API commitments are justified

**Applies when:** Reviewing new or widened public APIs, including public representation details.

**Question:** Do consumers need each newly public item or exposed implementation detail? Could a
narrower operation or more restrictive visibility support the same uses while allowing internal
changes without breaking callers?

**A finding must show:** The exposed item or detail, the unnecessary dependency it creates for
consumers or maintainers, and a narrower alternative that preserves supported use. Consider
external OSS consumers; repository-local caller absence is insufficient evidence.

**Do not flag:** Public visibility required by external connectors. Backend-type exposure for
interoperability or a deliberate public API break is not a defect by itself. Establish an
unnecessary design cost while preserving supported use.

**Example input (illustrative):** Connectors need to evaluate expressions, but do not need access
to an evaluator's mutable internal instruction buffer.

**Incorrect:** Expose the buffer as a public field to enable evaluation. Callers can then depend
on its layout and mutate execution state, making internal evaluator changes affect the public API.

**Correct:** Expose an evaluation operation and keep the instruction buffer private. Connectors
can evaluate expressions without depending on that representation.

**Basis:** [Former API commitment criteria](https://github.com/delta-io/delta-kernel-rs/blob/38da4d787eff262261317647ea3efb5bacc64b93/.github/omnigent/reviewer/agents/architecture-reviewer/REVIEW.md#your-mission) (superseded by this rule)
and Kernel's connector-provided [`ExpressionEvaluator` API](https://docs.rs/delta_kernel/latest/delta_kernel/trait.ExpressionEvaluator.html).
