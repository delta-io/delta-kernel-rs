# Delta error catalog

`cargo xtask generate-delta-error-conditions` generates
`kernel/src/error/delta_error_condition/generated.rs` from these checked-in inputs:

- `delta-error-classes.json`: a verbatim snapshot of [Delta's error catalog][upstream-catalog].
- `source.json`: the delta-io/delta repository, full commit SHA, source path, and catalog SHA-256.
- `selected-conditions.json`: the allowlist of exact leaf condition names to expose in Kernel.
  Subclasses use `PARENT.SUB`; selecting a parent does not select its children.

Add a condition to `selected-conditions.json` when Kernel code needs to use it. Preserve upstream
names, SQLSTATEs, message templates, and parameter names. Duplicate selections, unknown names, and
selected names that map to the same Rust variant are rejected.

## Adding a DeltaError

An applicable catalog condition should be used even if Kernel does not expose it yet. Check that
the condition describes the actual failure and that the affected path can supply its parameters
with their intended meanings. Do not substitute a similarly named condition for an unrelated
failure. Reuse an existing Kernel constructor when one already fits.

1. Find the exact condition in `delta-error-classes.json` and add its name to
   `selected-conditions.json` if absent. For a subclass, select `PARENT.SUB`, not its parent.
2. Run `cargo xtask generate-delta-error-conditions` to generate its `DeltaErrorCondition` variant.
3. Add a documented, condition-specific constructor to `DeltaError` in
   `kernel/src/error/delta_error.rs`. Follow the existing constructors: call `Self::new` with the
   generated condition and `DeltaErrorParameter` values whose names and order exactly match
   `DeltaErrorCondition::parameter_names()`. Accept domain types where appropriate and format
   them at this boundary. Retain any original diagnostic error as a source, including its
   backtrace wrappers, rather than converting it to text or reconstructing it.
4. Use the constructor on the affected error path. Functions that produce or propagate the Delta
   error return Kernel's top-level `Result<T>`. If only a caller has the required context, keep
   classification at that boundary and preserve the helper's error as the source. Follow the
   [error policy](../../AGENTS.md#code-style) when adoption would require a disproportionate
   migration of otherwise unaffected public signatures and callers.
5. Extend the constructor tests in `kernel/src/error/delta_error.rs` to verify the condition,
   SQLSTATE, named parameter values, rendered message, and source preservation where applicable.
   Extend the affected path's tests to verify the returned Delta classification and diagnostics.
   Follow [the testing guidance](../../AGENTS/testing.md) and run the relevant Rust tests along
   with the repository's pre-push checks.
6. Run `cargo xtask generate-delta-error-conditions --check` and commit the changed allowlist,
   generated Rust, constructor, call sites, and tests together. The catalog snapshot and its
   source metadata need not change when the condition is already present.

## Updating and checking the catalog

To download the latest upstream catalog, run `cargo xtask update-delta-error-catalog` (requires
`git`, `curl`, and network access). It resolves delta-io/delta master to a commit, downloads the
catalog at that commit, and updates the snapshot and source metadata. It leaves the allowlist and
generated Rust untouched.

To generate Rust, edit `selected-conditions.json` as needed and run
`cargo xtask generate-delta-error-conditions`. Generation always uses local inputs and verifies the
catalog hash. Review and commit the inputs and generated Rust together. Normal builds compile the
generated Rust directly.

For a manual freshness check, run `cargo xtask generate-delta-error-conditions --check`.
It fails if generated Rust differs from the local inputs, without writing files.
Do not edit the snapshot's individual entries or the generated Rust by hand.

Removing or renaming a selected condition removes a `DeltaErrorCondition` variant, which is a
breaking Kernel API change. Unselected upstream conditions do not become public Rust variants.

[upstream-catalog]:
  https://github.com/delta-io/delta/blob/master/spark/src/main/resources/error/delta-error-classes.json
