# Dylint foundations

This independent workspace builds and loads Kernel's typed lint library. Its registration
is empty; production rules and their source fixes are introduced separately.

The library and tools use Dylint 6.4.0 with `nightly-2026-07-20`. This does not change
Kernel's MSRV or root lockfile.

Install the toolchain with `rustc-dev`, `llvm-tools`, and `rustfmt`, then run:

```sh
cargo +nightly-2026-07-20 install cargo-dylint dylint-link --version 6.4.0 --locked
export RUSTUP_TOOLCHAIN=nightly-2026-07-20
export CARGO_TARGET_DIR=/tmp/kernel-dylint-target
cargo build --manifest-path tools/kernel-dylint/Cargo.toml --locked
cargo test --manifest-path tools/kernel-dylint/Cargo.toml --locked
cargo dylint list --path tools/kernel-dylint --fail-on-no-libraries
```

The final command loads the library through Dylint's compiler driver to list its lints,
so missing libraries and compiler incompatibilities fail before production rules are added.

## Typed field metadata advisory

`kernel_struct_field_metadata_getter` recommends
`field.get_config_value(&key)` for a direct typed lookup in `StructField.metadata`.
It resolves the Kernel field and key types, standard `HashMap::get`, and the
standard `AsRef<str>` conversion. Import aliases and borrowed keys qualify.

The getter must exist and be accessible to the caller. Its implementation,
unrelated types and maps, string keys, separated map bindings, custom dereference
wrappers, and macro-generated or macro-forwarded expressions are excluded.
The rule emits a warning with help text and never supplies automatic edits.

Intentional exceptions support Rust's per-rule
`#[allow(kernel_struct_field_metadata_getter, reason = "...")]`.
For code also compiled without Dylint, use the portable form exercised by the
fixture:

```rust,ignore
#[cfg_attr(
    dylint_lib = "kernel_dylint",
    allow(kernel_struct_field_metadata_getter, reason = "explain the exception")
)]
```

Register `cfg(dylint_lib, values("kernel_dylint"))` in that package's
`lints.rust.unexpected_cfgs.check-cfg`. Native Kernel code needs no suppression.

Run its focused fixtures and native checks from the repository root with the pinned toolchain
and separate target directory above:

```sh
python3 tools/kernel-dylint/tests/metadata_getter/check.py
cargo test --manifest-path tools/kernel-dylint/tests/metadata_getter/Cargo.toml --locked
cargo test --manifest-path tools/kernel-dylint/tests/metadata_getter/Cargo.toml --locked --no-default-features
DYLINT_RUSTFLAGS='-Dkernel_struct_field_metadata_getter -Dunknown_lints' \
  cargo dylint --path tools/kernel-dylint --fail-on-no-libraries -- \
  --workspace --all-features --tests --benches --locked
```

The fixture checks exact diagnostic locations, clean negatives, portable per-rule ignores,
absence of automatic edits and unchanged source/lockfiles in both API profiles. Semantic
tests check missing/differently typed values and borrowed value identity.
