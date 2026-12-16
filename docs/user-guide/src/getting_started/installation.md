# Installation

The Delta Kernel ships as two crates on crates.io:

- [`delta_kernel`](https://crates.io/crates/delta_kernel): the core library. No I/O, no Arrow.
- [`delta_kernel_default_engine`](https://crates.io/crates/delta_kernel_default_engine): the default
  Arrow + Tokio implementation of the `Engine` trait.

Cargo feature flags keep both crates dependency-light.

## Requirements

- **Rust edition**: 2024
- **Minimum Rust version**: 1.95

## Adding the dependency

For the common case (use the default engine), add both crates:

```toml
[dependencies]
delta_kernel = "0.31.0"
delta_kernel_default_engine = "0.31.0"
```

The default engine reads and writes files, evaluates expressions on Arrow data, and uses rustls
for HTTPS connections.

For a custom engine that uses Kernel's Arrow conversions and expression evaluation, add
`delta_kernel` with the following features. The `arrow` feature selects the latest Arrow version
supported by your Kernel release.

```toml
[dependencies]
delta_kernel = { version = "0.31.0", features = ["arrow", "arrow-conversion", "arrow-expression"] }
```

## Choosing features

If your connector uses a specific Arrow version or needs its platform TLS library, see
[Feature flags](../concepts/feature_flags.md) for the default engine settings.

## What's next

With the dependencies added, head to [Quick Start: Reading a Table](./quick_start_read.md) to
read your first Delta table.
