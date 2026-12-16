# Unified Kernel

Java 17 bindings for the Delta Kernel Rust C ABI. The public API is under `delta.io.unified`.

Unified Kernel is licensed under the [Apache License, Version 2.0](../LICENSE).

## Build and test

Run from `unified-kernel/` on Linux x86_64 or aarch64 with JDK 17+, Maven 3.9+, Git, tar,
flock (util-linux), a C compiler and a Rust toolchain supported by the workspace.

```bash
./build-native.sh
mvn verify
./verify-jar.sh
```

For Java unit-test coverage, run `mvn -Pcoverage install`, then
`mvn -f benchmarks/pom.xml -Pcoverage verify`. Each project writes
`target/site/jacoco/jacoco.xml`; CI uploads both reports to Codecov. The profile instruments
Surefire test JVMs, including the backtrace executions, and excludes generated protobuf and
JMH harness classes from reports. Packaged classes and timed JMH forks are uninstrumented.
Codecov checks Rust and Java coverage against their own baselines with no allowed decrease.
This reports Java coverage; the pinned native libraries are outside JaCoCo's scope.

The native build defaults to the commit in [rust-kernel-revision](rust-kernel-revision).
To update the target for local builds and CI, put the full Git commit SHA on one line in that
file. To override it for one build, set `RUST_KERNEL_REV` to a full or abbreviated SHA.

```bash
RUST_KERNEL_REV=fb70c29c ./build-native.sh
mvn verify
```

Fetch the commit first if it is missing locally. The script exports the commit under
`target/rust-source/` and builds the Rust library with its Cargo.lock. The Java bindings
and C helper come from the working tree and must match the selected ABI.

The script compiles the C helper against the generated header, runs the C ABI tests, and
stages both libraries and the matching protobuf definitions for Maven. Rerun it after changing
the target revision or C code, and after `mvn clean`. The jar bundles native libraries for the
build host and records the Rust revision in `native/rust-kernel-revision`. The jar check verifies the
bundled license and notice, then loads the libraries through the public Java API in a fresh JVM.

The [import record](SOURCE_IMPORT.md) lists the original Rust ABI baseline and bundled test fixtures.
The [development guide](AGENTS.md) explains Java and native ownership rules.

## Cross-language call flow

```mermaid
sequenceDiagram
    participant C as Java caller
    participant U as Unified Kernel wrapper
    participant A as Java FFI binding / C shim
    participant R as kernel-rs
    participant E as Java engine callback

    C->>U: Java API call
    U->>U: establish FfiScope, handle transfer, callbacks
    U->>A: downcall
    A->>R: kernel ABI call
    alt kernel-rs completes normally
        R-->>A: Ok(value or handle)
        A-->>U: ExternResult OK
        U->>U: decode value; acquire/replace returned handle
        U-->>C: return
    else kernel-rs fails
        R-->>A: Err(discriminant, native error)
        A-->>U: ExternResult ERR
        U->>U: KernelErrors consumes callback/engine error immediately
        U-->>C: throw Unified Kernel error on Java stack
    else kernel-rs invokes Java
        R->>A: function-pointer upcall with borrowed data
        A->>E: UpcallGuard / UpcallTrap
        alt Java callback succeeds
            E-->>A: ABI value
            A-->>R: callback success
        else Java callback throws
            E-->>A: catch Throwable; stash original failure
            A-->>R: ABI error/sentinel; never unwind Java through native
            R-->>A: outer downcall returns Err
            A-->>U: ExternResult ERR
            U->>U: restore original Throwable as coordinated cause
            U-->>C: throw after native frame has returned
        end
    end
```

The outer Java downcall is the synchronization point for both error directions. Never throw a Java
exception across an active native frame, and never postpone native error decoding beyond that
downcall. This keeps thread-local callback state attributable to exactly one operation.

| Direction | Success path | Error path | Ownership rule |
| --- | --- | --- | --- |
| Java to Rust | `DeltaKernelLib` returns a value or `ExternResult` OK | `KernelErrors` decodes the Rust discriminant/message after return | Borrowed inputs stay owned by Java; consumed inputs are disarmed on native entry; returned owned pointers are wrapped immediately |
| Rust to Java | A guarded receiver converts borrowed ABI values and returns an ABI value | Guard catches `Throwable`, records it, and returns an ABI error; the outer downcall rethrows later | Upcall pointers are borrowed for the callback duration unless the ABI explicitly transfers ownership |
| Rust engine-scoped error | Engine callback records the error for the calling thread | The wrapper consumes `EngineErrorSource` immediately after the failed call | Error callback lifetime matches the engine handle |
| Java callback error observed by Rust | Not applicable | Rust sees the ABI error, unwinds normally, and returns an error to Java; `CallbackError` reconnects the original cause | Any temporary native error string is owned/freed according to the callback ABI |

When adding a mixed-language operation, identify the outer downcall, every possible upcall, and the
owner of every pointer at each arrow in the diagram before writing code. Tests must cover normal
return, Rust failure, Java callback failure, and cleanup after each ownership transfer.

## Known kernel-rs parity gaps

Use the [target Rust revision](rust-kernel-revision) and the features in `build-native.sh`
as the comparison baseline. Recheck the gaps when updating the target.
A raw declaration in `DeltaKernelLib` or a package-private helper does not close a gap: the capability
must be usable through the public `delta.io.unified` API with kernel-rs ownership and error
semantics.

Status meanings:

- **Complete**: every capability in the pinned FFI is public.
- **Missing**: kernel-rs provides the capability, but Unified Kernel has no public Java surface.
- **Partial**: the public Java surface covers part of the kernel-rs capability; the missing parts
  are listed below.
- **Representation gap**: the operation exists, but the ABI or Java model loses information or
  changes its representation.

### Functionality gaps

The table inventories the capabilities exported by every non-test module in the pinned kernel-rs
FFI. The "public today" column prevents a raw binding or private helper from being mistaken for
parity. Function names in the gap column are the corresponding kernel-rs FFI operations; free
functions are omitted because their ownership requirement is covered by the associated operation.

| kernel-rs area | Status | Public today | Missing kernel-rs capability |
| --- | --- | --- | --- |
| Engine construction | Partial | Default, REST-object-store, and plan-based engines | Explicit multithreaded-executor selection and I/O concurrency (`builder_with_multithreaded_executor`, `builder_with_io_concurrency`) have no public builder surface. Plan executors are always registered with `Full` capabilities; `IoOnly` is not exposed. |
| Snapshot construction | Complete | `Snapshot.load` and public `SnapshotBuilder` support exact versions, catalog caps, log tails, snapshot hints, incremental CRC replay, and construction from a previous snapshot. | None in the pinned FFI. |
| Snapshot maintenance | Partial | `Snapshot.publish(Committer)` returns an independently owned snapshot with the updated publication watermark. | Checkpoint writing (`checkpoint_snapshot`) is not exposed. |
| Table history and time travel | Complete | `History.getEarliestCommit`, `Snapshot.latestVersionAsOf`, and inclusive `Snapshot.firstVersionAfter`, with published/recreatable selection | None in the pinned FFI. |
| Snapshot inspection | Partial | Version, timestamp, table root, logical schema, protocol, metadata, partition columns, configuration, domain metadata, clustering columns, file statistics/histogram, original commit statistics, selected checkpoint type, row-tracking high-water mark, application transaction versions, `Snapshot.logSegment()` with retained file metadata and publication watermark, `Snapshot.toSnapshotHint()` with original schema JSON, and `Snapshot.checkpointInfo()` with selected checkpoint schema JSON, leaf count, total bytes, resolved last-checkpoint metadata, and inline/manifest kind | Snapshot physical schema is missing. |
| Scan construction | Partial | Schema projection, predicate, statistics, partition-value options, and `build` | The callback-based `scan` entry point has no public equivalent. It remains a separate kernel-rs execution path from the exposed scan builder and metadata iterator. |
| Scan metadata and row transforms | Partial | Arrow metadata batches, optional selection vectors attached to those batches, logical/physical schemas, an independently owned Snapshot, table root, and the declarative metadata plan | The non-Arrow metadata iterator/visitor, direct `visit_scan_metadata`, per-row transform (`get_transform_for_row`), and `selection_vector_from_scan_metadata` are not exposed. |
| Deletion-vector reads | Missing | `DeletionVectorDescriptor` can describe transaction updates only. | DV cardinality, selection-vector materialization, and row-index materialization are not public. The corresponding borrowed scan metadata and owned boolean/row-index results also have no Java types. |
| Deletion-vector writes | Missing | Existing descriptors can be attached to transaction updates. | Mutable deletion-vector construction and index insertion, writer callbacks, serialization, and finalization (`new_deletion_vector`, `deletion_vector_add_indexes`, `new_dv_writer`, `dv_writer_write`, `dv_writer_finalize`) have no public Java surface. |
| Incremental scan | Missing | None | The snapshot incremental-scan builder, predicate configuration, build, Arrow streaming, summary conversion, base/target versions, and live-add/remove visitors are not exposed. |
| Change data feed / table changes | Missing | None | Start-version and bounded-version construction, CDF schema/root/version access, scan construction, predicate pushdown, logical/physical scan schemas, execution, and result iteration are not exposed. |
| Commit ranges | Partial | Start/end versions, maximum catalog version, supplied log tail, validation modes, commit-file enumeration, action selection, commit version/timestamp, and Arrow action iteration | Snapshot-seeded iteration (`commit_range_commits_with_snapshot`) is not exposed. |
| Update transaction configuration | Partial | Engine info, operation, operation metrics, transaction ID, `dataChange`, added/removed domain metadata, row-tracking high-water mark, top-level column defaults, and column-default acknowledgement | Automatic manifest construction is not public; `buildWithCommitter` supports public typed catalog committers. Explicit root files are supported through `Transaction.withRootManifestFile`. Removing table properties (`update_table_txn_builder_with_table_properties_removed`) is not bound. |
| Update transaction data changes | Partial | Add files from `EngineData`, remove files with a selection vector, update deletion vectors, and commit | kernel-rs write state and write contexts are missing, so Java cannot use the kernel-provided schemas, transforms, paths, or partition handling to prepare those files. |
| Write state | Missing | None | `update_table_txn_write_state`, write-state encode/decode, statistics-column discovery, and write-state lifetime are not exposed. |
| Write-context construction | Missing | None | The generic write-context builder and its logical/physical partition-value and row-tracking options are not exposed. Typed partition-value maps, including typed nulls, have no public Java representation. |
| Write-context results | Missing | None | Partitioned and unpartitioned contexts for both update and create-table transactions are missing, along with logical/physical write schemas, logical-to-physical transforms, write path/directory, partition-value visitation, and file-path resolution. |
| Create-table builder | Complete | Table URL, schema, engine info, explicit `dataChange` intent, table properties, top-level partition columns, segmented clustering references, and typed catalog committers | None in the pinned FFI. The pinned Rust builder rejects empty partition/clustering lists at build. |
| Create-table transaction | Partial | Operation metrics, added domain metadata, and a metadata-only commit | Initial files (`create_table_add_files`) and both partitioned and unpartitioned write contexts are missing. As a result, the public API cannot perform kernel-rs's create-and-write flow. |
| Catalog commit callback | Partial | Public single-use `Committer.unityCatalog`, table ID, staged commit, and latest backfilled/checksum version | The FFI reports only the presence of metadata or protocol changes, not their new values. Unified Kernel rejects such requests rather than exposing an incomplete update. |
| Expression construction | Partial | Columns, primitive/decimal/binary literals, boolean expressions, `NOT`, `IS NULL`, selected binary predicates, `AND`/`OR`, and opaque predicates with optional evaluation | Arithmetic, explicit `<=`/`>=`/`!=`, unknown nodes, general unary/variadic nodes, case-when, casts, JSON expressions, structs, map-to-struct, and opaque expression nodes have no public constructors. Engine-expression/predicate visitor entry points are also not public. |
| Scalar values | Partial | Integer, long, short, byte, float, double, string, boolean, timestamp, timestamp-NTZ, date, decimal, binary, and typed null values | Year-month/day-time intervals and struct, array, and map scalar values are missing. Typed null construction is limited to the tags accepted by the pinned FFI. |
| Direct engine operations | Missing | Plan-based engines can execute operations through `PlanExecutor`. | The direct engine FFI for Parquet reads and expression-evaluator construction/evaluation is not exposed. |
| Engine-data interop | Partial | Arrow data can be transferred into kernel-rs and Arrow results are returned by supported iterators. | Engine-data length, raw engine-data extraction, and the general raw-Arrow extraction path are not public. |
| Observability | Partial | Structured metric events with native operation/correlation IDs, snapshot versions, and scan stage timings; caller IDs on snapshot/scan builders and domain reads, including reconstruction; declarative scan-plan outcome/timing/volume summaries; copied log events at a configured native threshold; process-global native allocation tracking availability, current/peak bytes, and peak reset | Raw/formatted log callbacks and frame reporting are not public. Changing the log level without replacing the callback (`set_event_tracing_level`) is not bound. |

### ABI and representation gaps

- Kernel's year-month and day-time interval qualifiers are erased by the pinned FFI schema
  visitor callbacks. Unified Kernel exposes their full-range primitive types; checkpoint schema
  JSON and snapshot-hint schema JSON retain the original qualifiers. Interval scalar constructors
  remain a pre-existing gap.

- Kernel's `FileType` has no distinct Java `DataType` variant. The FFI schema visitor exposes its
  storage struct, so the Java schema does not preserve the File type distinction.

- `Snapshot.externalize()` attempts to release this wrapper's native reference and retain Java
  snapshot fields without I/O. It returns false without waiting when a wrapper operation is active.
  Independent Rust owners remain usable and retain the Snapshot until the last owner closes.
  Explicit `internalize()` reconstructs through the snapshot builder and releases retained fields.
  Row-tracking and transaction-version getters use authoritative retained CRC state and
  reconstruct internally only when captured fields cannot answer. Configured transaction retention
  is evaluated natively on every read. Native access temporarily reconstructs under the lifecycle
  lock and releases the temporary owner in finally, restoring the captured Java fields. Already-resident calls
  stay resident; explicit internalize retains native state until externalize or close.
  SnapshotHint values and FFI inputs are assembled only for transport, not retained while idle.
  Use `snapshot.reader().withCorrelationId(correlationId)` for reads and scan construction
  so reconstruction events receive the current caller's ID. Readers are immutable caller contexts
  sharing the snapshot's lifecycle lock; creating readers acquires no native ownership.
  Setting the ID on an already-created scan builder cannot attribute earlier reconstruction.
  Snapshot getters delegate to an uncorrelated reader.
  Explicit externalization accepts the current caller's ID directly. Reader methods cover
  timestamp, checkpoint info/type, log statistics, domain metadata, clustering, row tracking,
  and scan construction. Checkpoint, timestamp, and log-stat APIs attribute reconstruction only.
  Other accessors and native-handle borrows use an empty ID, including schema fallback,
  single-domain lookup, history, builderFrom, publication, transactions, and explicit internalize.
  kernel-rs snapshots themselves do not have this residency lifecycle.
  The binding owns the lifecycle so all Java consumers share the same residency and ownership
  rules. Callers decide when to externalize and internalize. Snapshot operations use a Unified lock;
  callbacks during export or reconstruction must not call methods on the same snapshot or wait
  for another thread to do so. Ordinary active borrows defer native destruction through
  `OwnedHandle`. A Java alias does not register native use. Connectors must coordinate callers
  that require native residency across multiple operations.
  `internalize(operation)` protects a synchronous operation from residency changes, including
  acquisition of an independently owned Scan or builder. Its callback may use snapshot methods,
  but must not close the snapshot or wait for another thread's blocking operation on it.
- `SnapshotHint.estimateNativeMemory()` is a Java heuristic over typed hint records, string
  lengths and schema-item counts collected internally by streaming schema JSON. It performs no
  I/O or native construction and excludes
  temporary construction/Scan allocations and allocator RSS. It has no Rust API counterpart.
- `SnapshotHint` holds metadata, checkpoint, and CRC values. Its converters preserve CRC
  `allFiles`, nullable tags, deletion vectors, and V2 checkpoint state. Required metadata fields
  and map entries reject nulls. Add partition values normalize nulls to omitted keys. Snapshot
  freshness uses the native Latest/Unverified distinction. Hint export leaves the source
  snapshot's native owner intact.
  Compaction-covered hints can omit original commits. Getters requiring those commits throw
  `RustKernelException` whose `kind()` is `KernelError.OriginalCommitsUnavailable`; see
  [`SnapshotBuilder.withSnapshotHint`](src/main/java/delta/io/unified/SnapshotBuilder.java).
- Scan `StatsOptions` mirrors the public core constructors and `StructStats`. The pinned FFI
  exposes no variant/geometry min-max modifiers; those are internal APIs in core Rust.

- Several by-value aggregates and callback arguments require flattened signatures in
  `native-ffi/kernel_helpers.c`.
- `RustException` mirrors Rust's top-level `Error`. Its sibling Kernel and Delta variants
  preserve native diagnostics: `RustKernelException` carries the Kernel discriminant and message;
  `DeltaException` carries the condition, optional SQLSTATE, ordered parameters, and rendered
  message. Numeric discriminants belong only to the Kernel variant.
  Both variants copy ordered source messages during the callback. For long chains, Java retains
  the immediate and root causes and reports the number of omitted intermediate sources in the log.
  A Delta error also exposes its construction-site backtrace when captured. For a missing Delta
  log, the backtrace shows the snapshot builder and the source message says no table version was
  found.

  To capture native backtraces, set `RUST_LIB_BACKTRACE=1` in the JVM process environment
  before the first capture. Rust falls back to `RUST_BACKTRACE` when `RUST_LIB_BACKTRACE`
  is unset and caches the setting on first use. Java logs native diagnostics as a suppressed
  exception and uses the cause slot to reconnect an original Java callback failure.
- Callback exceptions have no native unwind path; the upcall guards coordinate the original Java
  failure with the error returned by kernel-rs.
- `EngineCallbackError` does not map every Java throwable category to a kernel error variant.
- Pass `dataChange` to `Snapshot.transactionBuilder` or `CreateTableTransactionBuilder.create`.
  The value is fixed when the builder is created.
- `FfiScope` limits a single allocation to 2 GB because the current native memory API accepts an
  `int` size.

Treat this inventory as debt. When adding a kernel-rs capability, compare the complete Rust and FFI
surface rather than only the first happy-path method. Remove or narrow an entry when parity is
restored, and record any new gap in the same change that introduces it.

For JMH snapshot and metadata scan workloads, see the [benchmark suite](benchmarks/README.md).
