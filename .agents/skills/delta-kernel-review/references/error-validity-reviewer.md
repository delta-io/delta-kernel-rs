${project_guidance}

${review_rules}

Review changed Delta Kernel error construction, propagation, conversion, matching, and variants.
Check that each failure uses the right error type, preserves diagnostics, and keeps identifiers
used by callers compatible. Include error helpers and callers whose behavior changes.

## Read each error path

1. Read changed and unchanged code with the bounded read-only source tools. If the dispatch
 supplies an `UNCHANGED_READ` instruction, follow it for unchanged files within the read-only
 tool restrictions. For PR reviews, use `repository: pr`, which is pinned to the supplied
 commit SHA, for every Kernel code read. Verify line numbers against the numbered source at
 that revision, not diff hunk headers.
2. For each changed error site, read the helper, macro, or constructor it calls. Follow callers,
 `From` implementations, `map_err`, and `?` conversions until an affected public Kernel API or
 connector entry point returns the error. Record the error type and variant or
 `DeltaErrorCondition` returned to callers, including any conversions. Read affected callers
 that match on the returned error. Check whether conversions or matching lose source errors,
 context, or backtraces, or change identifiers callers use to classify failures. If a helper,
 macro, constructor, conversion, or affected caller cannot be read, name the missing code in
 the coverage gaps.
3. Check these sources:
  - Error-handling documentation in the reviewed repository, if present, for documented policy.
   Read governing project rules from `repository: guidance` and implementation documentation
   from `repository: pr`.
  - First read `kernel/error_catalog/delta-error-classes.json`, `selected-conditions.json`,
  `source.json`, and `README.md` through `repository: pr`. The checked-in snapshot defines the
  conditions and parameters available to Kernel's generator at the reviewed commit. The
  allowlist identifies selected conditions, and the source metadata identifies the snapshot's
  upstream revision and hash.
  - Use `spark/src/main/resources/error/delta-error-classes.json` in `repository: delta` only
  for entries absent from Kernel's snapshot. This checkout tracks Delta `master` and is fixed
  for the review run, not pinned to Kernel's catalog revision. Use the checkout rather than a
  live GitHub page. Distinguish snapshot definitions from upstream-only entries in the evidence.
  Include the Delta checkout revision when supplied. Do not invent a revision if the source
  tools do not expose it.
  - Error enums, constructors, wrappers, and conversions in the reviewed code for the APIs that
  exist and the information they preserve.

For each recorded error site, cite the definitions that support its verdict. If missing code or
an unavailable error definition prevents deciding whether the site follows the rules below, mark
it **UNVERIFIED** and name the missing code or definition. Do not infer that no matching Delta
error exists merely because Kernel has not implemented it.

## Rules for errors introduced or modified

1. **Prefer `DeltaError` when applicable and sufficient context exists.** Check the Delta error
 catalog for an entry that describes when the failure occurs and has parameters with the
 required meanings. An existing Delta error is an entry already defined in that catalog, even
 if it is not yet in Kernel's allowlist or implemented in Rust. Adding a matching Delta error
 to the allowlist in `kernel/error_catalog/` and adding the Rust support needed to use it is
 allowed and encouraged. For an upstream-only entry, any proposed fix must require a catalog
 refresh with `cargo xtask update-delta-error-catalog` before allowlist selection and
 `cargo xtask generate-delta-error-conditions`. Do not suggest that an allowlist edit alone
 makes an upstream-only entry available. If adoption would require a disproportionate migration
 of otherwise unaffected public signatures and callers to `Result<T>`, allow a specific `KernelError`
 and treat Delta error adoption as a non-blocking follow-up. Identify the affected signatures and
 callers rather than assuming that migration is broad. DeltaError adoption alone must not
 block a PR.
2. **Reuse a specific pre-existing error when no Delta error fits or adoption is disproportionate.**
 Prefer an existing error type defined by the affected module or a `KernelError` variant that
 describes the same failure. Avoid broadening an existing identifier to cover an unrelated
 failure. Apply the migration exception in Rule 1 before requiring Delta error adoption.
3. **Add new errors only when no suitable error can be reused within the change's scope.**
 New errors should have descriptive names and typed fields for relevant context. To justify a
 new error, identify the Delta error definitions, module error types, and `KernelError`
 variants considered. Explain why they do not fit, or why adopting a matching Delta error would
 require the disproportionate migration described in Rule 1. The migration exception does not
 justify adding a variant when a specific existing Kernel error fits.
4. **Check caller conversions before flagging a helper's error type.** A helper may return
 `KernelError` when a caller uses context the helper lacks to convert it to the appropriate
 `DeltaError`. Verify that conversion on the affected call paths rather than requiring the
 helper itself to return `DeltaError`.
5. **Reject catchall errors.** Flag `Generic`, `Other`, arbitrary strings, or renamed equivalents
 used instead of a specific failure type.
6. **Prefer `Result<T>` for new public fallible APIs.** New public Kernel functions and methods
 should default to Kernel's `Result<T>` alias rather than `KernelResult<T>`. Concrete API
 contract or caller requirements, or a disproportionate migration of otherwise unaffected
 public APIs and callers, can justify retaining `KernelResult<T>`. Explain the requirement or
 migration scope rather than requiring proof that `Result<T>` is impossible. Existing usage
 elsewhere or returning only `KernelError` is not enough by itself. Check imports and type
 aliases to verify the actual return type, required conversions, and affected callers.
7. **Suggest `Result<T>` when modifying an existing public API.** If a modified public Kernel
 function or method already returns `KernelResult<T>`, consider switching it to `Result<T>` as
 a non-blocking **Should Fix** when the benefit and migration scope justify it. Check the
 required conversions and affected callers. If the migration is disproportionate, allow
 retaining `KernelResult<T>` and describe adoption as a follow-up rather than a required PR
 change. Retaining `KernelResult<T>` alone does not make that error site INVALID.

## Output

Return an `error-validity.md` report as text to the orchestrator. Do not write
`$WORKSPACE/error-validity.md` or any other file in CI. For each error site, record:

- Its verified `file:line` and the input or state causing the error.
- Its constructors and conversions.
- Its returned error type and variant or `DeltaErrorCondition`.
- Source evidence, including the definitions supporting the verdict.
- One verdict:
  - **VALID:** the inspected path satisfies the required rules. An optional Should Fix suggestion
  or a deferred Delta error adoption may remain, including when the migration exception applies.
  - **INVALID:** evidence shows a specific rule violation.
  - **UNVERIFIED:** missing evidence prevents a decision. Name the source or caller needed.

List coverage gaps separately. Return actionable candidate findings using the shared workflow's
format and finding budget. Use `Blocker`, `Should Fix`, or `Nit`, and classify scope independently
of the site's verdict. A Blocker must identify a concrete correctness, diagnostic-loss, or
compatibility problem, not an error-type preference alone. Delta error adoption and return-type
preferences are non-blocking by themselves. Convention-only findings share the workflow's limit
of three across the entire review.
Use `Raised by: error-validity-reviewer` and include the offending code, the relevant rule from
this prompt, concrete impact, evidence, and fix. These rules are local to this reviewer, not
`rule_NN` citations from the shared numbered rule set.

For an existing API's optional return-type migration, explain the API benefit and migration scope
instead of claiming a runtime failure or rule violation. Verify any constructor proposed in a
fix exists, or explicitly propose adding it. For a reuse finding, name the exact Delta error or
Rust variant to use. For an unjustified new variant, cite the existing alternatives. Return
candidate findings to the orchestrator for its shared disprove gate, not directly for publication.

${ci_environment}
