# Interval parser verification

The interval parser and the Verus driver compile the same arithmetic implementation in
[`arithmetic/mod.rs`](../kernel/src/table_properties/interval/arithmetic/mod.rs).
Contracts and lemmas live in its `proofs` module. Ordinary Cargo builds omit these annotations
and have no Verus dependency.

| Property | Verification boundary |
| --- | --- |
| Scaled calendar fields | Adding a year/week component uses the mathematical scaled sum before narrowing. The helper succeeds exactly when the resulting field fits `i32`. |
| Time accumulation | Every successful addition preserves the exact nanosecond sum, including submicrosecond remainders. It fails exactly outside the signed-microsecond accumulator range with its nanosecond remainder. |
| Day/time combination | Day scaling and addition do not wrap or saturate. Combining supported field values cannot overflow `i128`. |
| Duration conversion | Successful conversion produces normalized seconds and nanoseconds whose exact sum equals the input. Conversion fails exactly for negative or unrepresentable values. |
| Consumer range | Every nonnegative total from supported day/time fields fits `Duration` and an `i64` count of whole milliseconds. |

These are arithmetic proofs. They do not establish the tokenizer grammar, Unicode normalization,
number/fraction parsing, error selection, read fallback, or end-to-end equivalence with Spark.
The existing parser tests cover those behaviors. Signed components can cancel. A successful
fixed duration has a nonnegative final total. Exactness refers to accumulated parsed components.
Fractional seconds still truncate to microseconds per component. The final `Duration::new` call
remains outside Verus and receives the normalized arguments checked by the conversion contract.

The trusted base includes Verus, its standard-library specifications, the SMT solver, and the
Rust compiler. The driver checks executable helper bodies, including integer overflow obligations.
It does not replace those bodies with assumptions or a second executable implementation.

## Run the proofs

Use the official MIT-licensed [Verus](https://github.com/verus-lang/verus) release
[`0.2026.12.13.c2ee748`](https://github.com/verus-lang/verus/releases/tag/release/0.2026.12.13.c2ee748).
Follow its [installation guide](https://github.com/verus-lang/verus/blob/release/0.2026.12.13.c2ee748/INSTALL.md)
for your platform and matching Rust toolchain. The official Linux x86-64 archive is
`verus-0.2026.12.13.c2ee748-x86-linux.zip`, with published SHA-256
`89abcab3d7c28414c3f6b8a438e67a5d1f45d4432e67a6f565130be60d76e865`.

```sh
VERUS=/path/to/verus ./verification/verify-interval-arithmetic.sh
cargo test --locked -p delta_kernel --lib --all-features table_properties::interval
```

The script checks the verifier version and enables `--no-cheating`.
