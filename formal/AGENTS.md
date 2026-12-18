# Lean proof style

Human reviewability is a requirement for this formalization.

- Derive Lean behavior exclusively from the pinned Delta protocol and public Delta error catalog.
  Do not import, inspect, generate from, or cite Kernel implementation details when defining Lean
  semantics. Kernel-specific adapters belong outside the specification.
- Keep `DeltaProtocol.lean` and `DeltaProtocol/` as the high-level protocol state machine and
  its proofs. They must not import conformance adapters or encode a client's builders, snapshot
  handles, caches, discovery strategy, freshness flags, or replay budgets. JSON transport belongs
  in `Conformance/`; Rust API observations and assertions belong in the Python/Rust harness.
- Prefer inductive, reusable replay and observation lemmas. Proving that a validator checks its
  own predicate is useful bookkeeping, but does not replace semantic correctness arguments.

- State each public theorem's protocol meaning and assumptions in its documentation.
- Use semantic names for hypotheses and intermediate results. Make the main argument visible
  through named facts, case branches, or `calc` steps.
- Give reusable reasoning a small helper lemma. Keep routine definition unfolding and equality
  simplification concise; avoid long tactic chains that hide the argument.
- Explain non-obvious proof ideas in comments. Do not narrate every tactic or expand simple
  proofs into repetitive case analysis.
- Keep theorem statements and modeled behavior intact during readability refactors.

See [README.md](README.md#build-and-use) for validation. The default build includes the regression
examples and the transitive axiom audit.
