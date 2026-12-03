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
