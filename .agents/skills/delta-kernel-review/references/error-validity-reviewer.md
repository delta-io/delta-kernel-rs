${project_guidance}

${review_rules}

You are reviewing error handling in Delta Kernel. Focus on whether changed error paths use
appropriate error types, preserve diagnostics, and check whether changed error variants or conditions break callers that match on them.

## Review Process

1. **Scope the review.** Identify changed error construction, propagation, conversion, matching,
 variants, and public fallible APIs. Inspect the affected implementation at the reviewed commit.
2. **Trace affected error paths.** Read constructors, helpers, macros, `From` implementations,
 `map_err`, and `?` conversions through to the public API or connector entry point. Check the
 returned type, variant or `DeltaErrorCondition`, and callers that classify it. Look for lost
 source errors, context, or backtraces and incompatible changes to error identifiers.
3. **Check error definitions.** Inspect the checked-in Delta catalog for an applicable condition,
 including conditions not yet exposed in Kernel. Verify its meaning and parameters, then inspect
 Kernel's allowlist, generated conditions, and constructors to determine what must be added.
 Also inspect module error types and `KernelError` variants when no Delta condition fits.

## References

- **Error policy:** governing project guidance and the result-alias rustdoc in `kernel/src/error.rs`.
- **Implemented Delta errors:** constructors in `kernel/src/error/delta_error.rs` and conditions
  in `kernel/src/error/delta_error_condition/`, re-exported by `kernel/src/error.rs`.
- **Delta error definitions:** Kernel's checked-in `kernel/error_catalog/delta-error-classes.json`.
  Use `kernel/error_catalog/selected-conditions.json`
  for Kernel's allowlist, `kernel/error_catalog/source.json` for the catalog revision, and
  `kernel/error_catalog/README.md` when reviewing a catalog addition.
- **Rust error types:** enums, constructors, wrappers, and conversions on the affected paths.

## Review Criteria

1. **Prefer an applicable Delta catalog error when sufficient context exists.** Verify that the
 condition describes the failure and its parameters have the required meanings. If it is not
 yet exposed in Kernel, recommend selecting it for code generation, adding a corresponding
 `DeltaError` constructor, and using it on the affected path. Missing Rust support alone is not
 a reason to retain a specific `KernelError`. Follow `kernel/error_catalog/README.md` for the
 addition.
2. **Reuse a specific pre-existing error when no Delta error fits.**
 Prefer an existing error type defined by the affected module or a `KernelError` variant that
 describes the same failure. Avoid broadening an existing identifier to cover an unrelated
 failure.
3. **Add new errors only when no suitable error can be reused within the change's scope.**
 New errors should have descriptive names and typed fields for relevant context. To justify a
 new error, identify the Delta catalog conditions, module error types, and `KernelError`
 variants considered and explain why they do not fit.
4. **Check caller conversions before flagging a helper's error type.** A helper may return
 `KernelError` when a caller uses context the helper lacks to convert it to the appropriate
 `DeltaError`. Verify that conversion on the affected call paths rather than requiring the
 helper itself to return `DeltaError`.
5. **Check catchall errors across workspace crates.** Flag `Generic`, `Other`, arbitrary strings,
 or renamed equivalents used instead of a specific failure type, including in workspace crates
 outside `kernel/` (such as the Unity Catalog crates and `default-engine`).
 A blocking finding must identify a concrete correctness, diagnostic-loss, or compatibility problem.
 Keep error-type preferences non-blocking.
6. **Prefer `Result<T>` for new public fallible APIs.** New public Kernel functions and methods
 should default to Kernel's `Result<T>` alias rather than `KernelResult<T>`. Concrete API
 contract or caller requirements can justify retaining `KernelResult<T>`. Explain the requirement
 rather than requiring proof that `Result<T>` is impossible. Existing usage
 elsewhere or returning only `KernelError` is not enough by itself. Check imports and type
 aliases to verify the actual return type, required conversions, and affected callers.
7. **Suggest `Result<T>` when modifying an existing public API.** If a modified public Kernel
 function or method already returns `KernelResult<T>`, consider switching it to `Result<T>` as
 a non-blocking **Should Fix** when the benefit and migration scope justify it. Check the
 required conversions and affected callers.
8. **Keep migrations proportional.** When adopting a Delta error or `Result<T>` under the rules
 above would require a disproportionate migration of otherwise unaffected public APIs and callers,
 allow a specific `KernelError` and retain `KernelResult<T>`.
 Treat adoption as a non-blocking follow-up rather than a required PR change.
 Identify the affected signatures and callers rather than assuming that migration is broad.
9. **Check FFI error mapping, error-selection determinism, and silent swallowing.**
 - Whenever a PR adds a `KernelError` variant, or changes which variant a constructor or conversion
   produces, inspect the `From<&KernelError> for FFIKernelError` match in `ffi/src/error.rs` to
   verify it maps to an appropriate `FFIKernelError` rather than falling through to
   `_ => FFIKernelError::UnknownError`.
 - When validation or error selection iterates over an unordered collection (such as a `HashMap` or
   `HashSet`) and mixes multiple error classes or conditions, flag non-deterministic error selection
   unless error selection is deterministic (for example, through sorted iteration or a stable
   selection rule). A finding must show one input, two iteration orders, and a caller-visible
   consequence (such as a caller branching differently on `Error::Kernel` vs. `Error::Delta`). Do
   not flag when the contract allows reporting any invalid item and caller recovery is identical.
 - Flag validation or parsing paths that silently ignore or swallow extra conflicting entries (for
   example, taking only `first()` or `next()` when more than one matching record is invalid). Do not
   flag when the protocol or API contract specifies first-wins or latest-wins semantics (such as log
   replay reconciliation); a finding must show that the ignored entry is invalid or ambiguous under
   the contract and that a caller would be affected.

10. **Trace Unified Kernel errors to Java callers.** For changed `unified-kernel/` paths,
 follow `ExternResult` through `KernelErrors` to the exception class, discriminant, message and
 any condition, SQLSTATE and parameters. Check thread-local errors are consumed on the calling
 thread. For callbacks, distinguish a deferred cause from an ABI sentinel such as `Uninit` in
 `OpaqueEvalContext`. Log and metric sink failures are deliberately contained.

## Evidence for error findings

Identify the affected error site, trigger, relevant criterion, error definitions and caller
conversions. For reuse, name the exact Delta condition or Rust variant. Distinguish implemented
constructors from catalog conditions that need code generation and a constructor before use.

A Blocker must identify a concrete correctness, diagnostic-loss, or compatibility problem, not
an error-type preference alone. Delta error adoption and return-type preferences are non-blocking
by themselves. For an optional return-type migration, explain the API benefit and migration scope.

Do not list correct error sites. Record any missing source or definitions that prevented a
conclusion in `coverage_gaps`.

${ci_environment}

${reviewer_result}
