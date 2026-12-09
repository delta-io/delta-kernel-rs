# Delta Kernel for Rust

[![Build status][build-badge]][build]
[![Crate version][version-badge]][crate]
[![API docs][docs-badge]][api-docs]
![Minimum supported Rust version][msrv-badge]

Delta Kernel is a Rust library for building [Delta Lake] connectors. It implements the
[Delta transaction protocol] so your connector can read and write Delta tables without
interpreting the transaction log itself. Connectors can call Kernel from Rust, C, or C++.
There is also a [Java implementation].

## Getting started

In your Rust project, add Kernel and its default engine.

```sh
cargo add delta_kernel delta_kernel_default_engine
```

The default engine uses Apache Arrow for in-memory data and Tokio for asynchronous I/O. If
your connector supplies its own implementation of the `Engine` trait, you only need
`delta_kernel`. The [installation guide] covers dependency and feature choices.

Follow the [read quick start] to open a table and print its rows, or the [write quick start]
to create a table, append data, and read it back. For C and C++, the [FFI guide] shows how
to build the library and generate the headers for your connector.

From the root of this repository, you can read a sample table with this command.

```sh
cargo run --locked -p read-table-single-threaded -- kernel/tests/data/basic_partitioned
```

The example prints six rows with the columns `letter`, `number`, and `a_float`. The
[examples directory] also includes a multithreaded reader and a writer.

## How Kernel works

When a compute engine reads or writes a Delta table, it calls your connector. The connector
uses Kernel to interpret the transaction log and prepare commits. Kernel calls an implementation
of the `Engine` trait for file I/O and expression evaluation.

- **Reads.** The connector opens a `Snapshot` at a table version and builds a `Scan`.
  Kernel identifies the active data files and any deletion vectors, which tell the reader
  which rows to skip. The connector can call `Scan::execute` to get batches of table data,
  or use `Scan::scan_metadata` to distribute file reads across its own workers.
- **Writes.** For an append, the connector starts a `Transaction`, writes Parquet data
  files, and registers their metadata with the transaction. Kernel prepares the changes
  to the Delta log and passes them to the table's `Committer`. A successful commit makes
  the changes visible together in a new table version. Transactions can also remove files
  or add a nullable column to an existing table.

With the optional `declarative-plans` feature, Kernel can express work as a query that your
compute engine optimizes and runs. For example, a plan can find the active files for a scan
or validate file metadata before a commit. The plan APIs are under development. See the
[architecture overview] for the connector workflow and the [plans documentation] for the
execution model.

## Compatibility

Kernel follows [Semantic Versioning]. In the `0.x` series, minor releases can introduce
breaking changes to the public Rust API. APIs exposed by `internal-api` can also change
in patch releases.

The default engine uses the newest Arrow version supported by your Kernel release. If your
connector needs an older supported Arrow version, disable default features on
`delta_kernel_default_engine` and select the matching `arrow-N` feature. For HTTPS access,
also select a TLS backend. See the [feature guide] for an example.

## Documentation and community

- [User guide] for connector workflows and [Rust API reference][api-docs] for API contracts.
- [GitHub issues] for bug reports and feature requests. For questions, join `#delta-kernel`
  on the [Delta Lake Slack].
- [Contributing guide] for building Kernel, running tests, and submitting changes.

Delta Kernel is licensed under the [Apache License 2.0].

[build-badge]: https://img.shields.io/github/actions/workflow/status/delta-io/delta-kernel-rs/build.yml?branch=main
[build]: https://github.com/delta-io/delta-kernel-rs/actions/workflows/build.yml?query=branch%3Amain
[version-badge]: https://img.shields.io/crates/v/delta_kernel.svg
[crate]: https://crates.io/crates/delta_kernel
[docs-badge]: https://img.shields.io/docsrs/delta_kernel
[api-docs]: https://docs.rs/delta_kernel/latest/delta_kernel/
[msrv-badge]: https://img.shields.io/crates/msrv/delta_kernel
[Delta Lake]: https://delta.io/
[Delta transaction protocol]: https://github.com/delta-io/delta/blob/master/PROTOCOL.md
[Java implementation]: https://github.com/delta-io/delta/tree/master/kernel
[installation guide]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/getting_started/installation.md
[read quick start]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/getting_started/quick_start_read.md
[write quick start]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/getting_started/quick_start_write.md
[FFI guide]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/ffi/overview.md
[examples directory]: https://github.com/delta-io/delta-kernel-rs/tree/main/kernel/examples
[architecture overview]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/concepts/architecture.md
[plans documentation]: https://docs.rs/delta_kernel/latest/delta_kernel/plans/
[Semantic Versioning]: https://semver.org/
[feature guide]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/concepts/feature_flags.md
[User guide]: https://github.com/delta-io/delta-kernel-rs/blob/main/docs/user-guide/src/SUMMARY.md
[GitHub issues]: https://github.com/delta-io/delta-kernel-rs/issues
[Delta Lake Slack]: https://go.delta.io/slack
[Contributing guide]: https://github.com/delta-io/delta-kernel-rs/blob/main/CONTRIBUTING.md
[Apache License 2.0]: https://github.com/delta-io/delta-kernel-rs/blob/main/LICENSE
