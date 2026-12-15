# Kernel Dylint audit

`kernel_lossy_error_conversion` warns on `KernelError::generic(error.to_string())` when `error`
has the same `KernelError` type. Propagate the original error to preserve its variant, source,
and backtrace. The lint leaves conversions from other types and messages with added context alone.

From the repository root, install `cargo-dylint` using the toolchain pinned in
`tools/kernel-dylint/rust-toolchain.toml`, then audit the workspace:

```sh
(cd tools/kernel-dylint && cargo install --locked --version 6.4.0 cargo-dylint)
cargo dylint --path tools/kernel-dylint --fail-on-no-libraries -- \
  --locked --workspace --all-features --all-targets
```

Run the regression fixture from `tools/kernel-dylint` so Cargo picks up its toolchain:

```sh
cargo dylint --path . --fail-on-no-libraries -- --locked --example delta_kernel
```

The fixture denies the lint and uses `#[expect]` for known findings, so missing and unexpected
diagnostics both fail the check. The audit is opt-in; CI does not run it.
