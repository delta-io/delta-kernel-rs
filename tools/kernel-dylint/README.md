# Kernel Dylint rules

These compiler lints resolve Kernel's defining crate, types, and functions. They catch aliases
of Kernel APIs and ignore unrelated APIs with the same names.

| Lint | Prefer |
|---|---|
| `kernel_named_nullability` | `StructField::nullable(...)` / `not_null(...)` for literal booleans |
| `kernel_expression_literal` | `lit(value)` over `Expression::literal(value)` |
| `kernel_null_literal` | `null_lit(data_type)` over `lit(Scalar::Null(data_type))` |
| `kernel_predicate_constant` | `Predicate::TRUE` / `FALSE` over `Predicate::literal(true/false)` |

The lints emit warnings with help text. They do not apply edits or add imports. Runtime boolean
values and macro expansions are excluded. Helper implementations that delegate to the longer
constructors are excluded to avoid recursive advice. Use a narrow `#[allow(kernel_...)]` when a
test intentionally exercises a constructor.

## Run

Install the pinned compiler and Dylint CLI:

```sh
rustup toolchain install nightly-2026-07-20 --profile minimal \
  --component rustc-dev --component llvm-tools --component rustfmt
cargo +nightly-2026-07-20 install cargo-dylint dylint-link --version 6.4.0 --locked
```

Run the real-Kernel fixtures and the manual repository audit from the root:

```sh
python3 tools/kernel-dylint/test.py
cargo dylint --path tools/kernel-dylint --fail-on-no-libraries \
  -p delta_kernel -- --lib --all-features --locked
```

The library and fixtures use independent workspaces and lockfiles, keeping the pinned compiler
dependency separate from Kernel's MSRV and root dependencies. The fixture harness requires the
expected diagnostics, clean negative examples, and unchanged lockfiles. Fixtures cover direct
calls, aliases, runtime values, preferred constructors, local lookalikes, explicit allowances,
and macro-generated calls.

CI enforces the constructor rules in the Kernel library. The fixture step retains warnings
to verify expected diagnostics and clean negatives. Its production command is:

```sh
DYLINT_RUSTFLAGS='-Dkernel_named_nullability -Dkernel_predicate_constant -Dkernel_expression_literal -Dkernel_null_literal' \
  cargo dylint --path tools/kernel-dylint --fail-on-no-libraries \
  -p delta_kernel -- --lib --all-features --locked
```
