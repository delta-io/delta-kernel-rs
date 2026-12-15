# Table feature and operation support

Use this reference when deciding which Delta tables a connector can read, write, or maintain with
Rust Kernel. It describes the code in this revision; consult the same tag or commit as the Kernel
version your connector uses. Recognizing a feature name does not mean every operation is available.

This page owns the compatibility overview. Its notes summarize restrictions needed to interpret the
cells; the linked user-guide pages explain connector workflows, and Rustdoc owns API contracts.

## Reading the matrices

- **Y**: available, subject to the common requirements and feature notes below.
- **C**: conditional support; click the cell to read its applicable condition. Cells with the same
  condition share a note; conditions that differ by operation have separate targets.
- **N**: unavailable through the operation described by the column.
- **P**: prohibited by the Delta protocol when the feature is active, rather than a missing Kernel
  capability.

The tables describe valid schemas and protocols with required feature dependencies satisfied.
Combining features combines their restrictions: a supported cell for one feature does not override
a restriction imposed by another. An engine must also support the data types, storage, expressions,
and execution capabilities needed by the operation.

A feature listed in the protocol can be inactive. For example, `appendOnly` restricts data changes
only when `delta.appendOnly=true`. Where a feature has an enablement property, its feature-specific
restrictions below describe the active state unless the note says otherwise. Legacy protocol
versions can imply features without explicit feature lists.

The main tables exclude the experimental `check-constraints-in-dev`, `geo-type-in-dev`, and
`adaptive-metadata-in-dev` build flags. Their additional capabilities are described under
[experimental builds](#experimental-builds). APIs exposed through `internal-api` are experimental
interfaces even when an operation is listed as available. `declarative-plans` requires a compatible
plan executor; support through one execution path does not establish support through every engine
or language binding.

## Read operations

**Snapshot construction** builds a snapshot and exposes its schema, protocol, and properties.
**Snapshot scan** discovers files and reads table rows for a particular snapshot. **CDF** reads the
ordinary Change Data Feed and assumes CDF is enabled throughout the requested range; it is distinct
from the row-tracking change listing described below.

| Feature | Snapshot construction | Snapshot scan | CDF |
|---|---|---|---|
| `appendOnly` | Y | Y | Y |
| `invariants` | Y | Y | Y |
| `checkConstraints` | Y | Y | Y |
| `checkpointProtection` | Y | Y | Y |
| `changeDataFeed` | Y | Y | Y |
| `generatedColumns` | Y | Y | Y |
| `identityColumns` | Y | Y | Y |
| `inCommitTimestamp` | Y | Y | Y |
| `rowTracking` | Y | [C][rt-s] | [C][rt-c] |
| `domainMetadata` | Y | Y | Y |
| `icebergCompatV1` | Y | Y | Y |
| `icebergCompatV2` | Y | Y | Y |
| `icebergCompatV3` | Y | [C][ib3-r] | [C][ib3-r] |
| `icebergNativeV4` | Y | N | N |
| `icebergNativeV4-preview` | Y | N | N |
| `icebergNativeV4-dev` | Y | N | N |
| `clustering` | Y | Y | Y |
| `materializePartitionColumns` | Y | Y | Y |
| `allowColumnDefaults` | Y | Y | Y |
| `collations` | Y | [C][co] | [C][co] |
| `collations-preview` | Y | [C][co] | [C][co] |
| `catalogManaged` | Y | [C][cat-r] | N |
| `catalogOwned-preview` | Y | [C][cat-r] | N |
| `columnMapping` | Y | [C][cm] | [C][cm] |
| `deletionVectors` | Y | [C][dv-r] | [C][dv-r] |
| `timestampNtz` | Y | Y | Y |
| `typeWidening` | Y | Y | [C][tw-c] |
| `typeWidening-preview` | Y | Y | [C][tw-c] |
| `v2Checkpoint` | Y | Y | Y |
| `vacuumProtocolCheck` | Y | Y | Y |
| `variantType` | Y | Y | Y |
| `variantType-preview` | Y | Y | Y |
| `variantShredding` | Y | Y | Y |
| `variantShredding-preview` | Y | Y | Y |
| `fileType` | Y | [C][ft] | [C][ft] |
| `fileType-preview` | Y | [C][ft] | [C][ft] |
| `adaptiveMetadata` | Y | N | N |
| `adaptiveMetadata-preview` | Y | N | N |
| `adaptiveMetadata-dev` | Y | N | N |
| `geospatial` | N | N | N |

### Read requirements and related operations

- Snapshot loading and updating support a specified version or the latest discoverable version.
  A loaded snapshot does not imply that row scans, metadata lookups involving log replay, or writes
  are supported. This distinction matters for the load-only adaptive-metadata and Iceberg V4 names.
- A snapshot scan needs a nonempty table schema. Projection, data skipping, and metadata-column
  selection have their own input requirements. File skipping is conservative; connectors reading
  files themselves still apply the query's row filter and the required transforms/deletion vectors.
- Serial file discovery and data scans are distinct from parallel or declarative discovery.
  Parallel discovery cannot traverse adaptive-metadata checkpoint actions and does not support
  cancellation tokens or connector-supplied timezones on `TIMESTAMP` partition columns. Data
  execution is unavailable when row transforms are disabled, including the connector-timezone path
  for those partition columns; use file discovery and a connector reader instead. Declarative
  discovery requires `declarative-plans` and a plan executor, and also rejects those checkpoint
  actions and connector-timezone requests.
- [Incremental scans][incremental] return file changes or summaries, not a row-level change feed.
  They need the original commits after the base version. When the required history is unavailable,
  the connector must fall back to a full scan. Typed partition-value output is unsupported. A
  supported final table schema does not mean changes within the interval can be ignored.
- [Ordinary CDF][cdf] requires compatible history, CDF enablement throughout the range, and exact
  logical schema equality across the checked versions. Type widening or other schema evolution
  within the range can therefore make a CDF read unavailable even when ordinary snapshot reads work.
- Row-tracking change listings require row tracking throughout the range and materialized row ID
  and row commit version column names. They offer per-commit or net file actions. The connector
  reads files, applies deletion vectors, and reconciles rows by stable row identity/version. This
  listing cannot be used as an ordinary CDF row scan; it allows additive nullable fields and relaxed
  nullability, but not datatype changes. It also respects CDF reader-feature restrictions, including
  the catalog-managed table restriction.
- Commit/action inspection and commit summaries operate on available original commit history.
  Inspecting a raw change-data action does not materialize a CDF. Timestamp-to-version and history
  queries depend on the retained history and timestamp information.
- Schema/protocol/property inspection, cached file statistics, and lookups of application IDs,
  domain metadata, or row-tracking state are separate tasks. A missing cached statistic does not
  mean zero. Replay-backed metadata lookups reject load-only table features. System-controlled
  `delta.*` domains cannot be read through the user-domain metadata operation.

## Write and maintenance operations

**[CREATE TABLE][create-table]** creates a table carrying the named feature, including
schema/layout-based enablement where available. **Add** appends files. **DML** removes files,
updates deletion vectors, or combines those actions with additions while changing logical data.
Kernel supplies these file-level building blocks; the connector supplies SQL row processing.
**Rewrite** replaces files while preserving logical data with `dataChange=false`.
**[Schema][alter-table]** adds columns/fields or relaxes nullability on an existing table. **Log**
writes a checkpoint, checksum, or declarative minor log-compaction file.

Every C cell links to its condition in the feature notes. Read the
[common maintenance requirements](#common-maintenance-requirements) before using any Log cell.
Ordinary data rewrites and log maintenance are different operations.

| Feature | CREATE TABLE | Add | DML | Rewrite | Schema | Log |
|---|---|---|---|---|---|---|
| `appendOnly` | Y | Y | P | Y | Y | Y |
| `invariants` | [C][inv] | [C][inv] | [C][inv] | [C][inv] | [C][inv] | [C][inv] |
| `checkConstraints` | N | N | N | N | N | N |
| `checkpointProtection` | N | Y | Y | Y | Y | Y |
| `changeDataFeed` | Y | Y | [C][cdf-d] | Y | [C][cdf-s] | Y |
| `generatedColumns` | N | [C][gen-w] | [C][gen-w] | [C][gen-w] | [C][gen-s] | Y |
| `identityColumns` | N | N | N | N | N | N |
| `inCommitTimestamp` | Y | Y | Y | Y | Y | [C][ict] |
| `rowTracking` | [C][rt-n] | [C][rt-w] | [C][rt-w] | [C][rt-w] | Y | Y |
| `domainMetadata` | Y | Y | Y | Y | Y | Y |
| `icebergCompatV1` | N | N | N | N | N | N |
| `icebergCompatV2` | [C][ib2] | [C][ib2] | [C][ib2] | [C][ib2] | N | Y |
| `icebergCompatV3` | [C][ib3-w] | [C][ib3-w] | N | N | N | Y |
| `icebergNativeV4` | N | N | N | N | N | N |
| `icebergNativeV4-preview` | N | N | N | N | N | N |
| `icebergNativeV4-dev` | N | N | N | N | N | N |
| `clustering` | [C][cl-n] | [C][cl-w] | [C][cl-w] | [C][cl-w] | Y | Y |
| `materializePartitionColumns` | Y | Y | Y | Y | Y | Y |
| `allowColumnDefaults` | N | [C][def] | [C][def] | [C][def] | N | Y |
| `collations` | [C][co-n] | [C][co] | [C][co] | [C][co] | [C][co] | Y |
| `collations-preview` | N | [C][co] | [C][co] | [C][co] | [C][co] | Y |
| `catalogManaged` | [C][cat-w] | [C][cat-w] | [C][cat-w] | [C][cat-w] | [C][cat-w] | [C][cat-l] |
| `catalogOwned-preview` | N | [C][cat-w] | [C][cat-w] | [C][cat-w] | [C][cat-w] | [C][cat-l] |
| `columnMapping` | [C][cm] | [C][cm] | [C][cm] | [C][cm] | [C][cm] | Y |
| `deletionVectors` | Y | Y | [C][dv-w] | [C][dv-w] | Y | Y |
| `timestampNtz` | [C][ntz] | Y | Y | Y | Y | Y |
| `typeWidening` | Y | Y | Y | Y | [C][tw] | Y |
| `typeWidening-preview` | N | Y | Y | Y | [C][tw] | Y |
| `v2Checkpoint` | Y | Y | Y | Y | Y | [C][v2] |
| `vacuumProtocolCheck` | Y | Y | Y | Y | Y | Y |
| `variantType` | Y | Y | Y | Y | Y | Y |
| `variantType-preview` | N | Y | Y | Y | Y | Y |
| `variantShredding` | [C][vs] | [C][vs] | Y | [C][vs] | Y | Y |
| `variantShredding-preview` | N | [C][vs] | Y | [C][vs] | Y | Y |
| `fileType` | N | [C][ft] | [C][ft] | [C][ft] | Y | Y |
| `fileType-preview` | [C][ft-n] | [C][ft] | [C][ft] | [C][ft] | Y | Y |
| `adaptiveMetadata` | N | N | N | N | N | N |
| `adaptiveMetadata-preview` | N | N | N | N | N | N |
| `adaptiveMetadata-dev` | N | N | N | N | N | N |
| `geospatial` | N | N | N | N | N | N |

### Common write requirements and related operations

- Create supports an empty table or initial data, with unpartitioned, partitioned, or clustered
  layout. Partitioning and clustering are mutually exclusive. Replace-table operations are not
  supported. Creating a table that merely lists a feature is different from creating one that uses
  the feature's schema annotations or active properties.
- Write support does not imply automatic protocol upgrades. Schema additions cannot introduce a
  feature that the existing protocol does not support. Changing column types, dropping/renaming
  columns, tightening nullability, and changing partitioning/clustering are outside the supported
  schema-change operations.
- File additions need valid physical data, partition values, and required per-file statistics.
  Empty or all-void data schemas and unsupported void placements cannot be written. File removal
  and DV updates operate on selected existing files; callers supply correct matching metadata.
- A rewrite must preserve logical rows. Setting `dataChange=false` does not make an arbitrary
  delete or update a valid rewrite. Preserve row tracking and all other active-feature obligations.
- Column defaults, generated expressions, and CHECK constraints can require connector evaluation
  and acknowledgment. An acknowledgment records the connector's responsibility; it does not make
  Kernel evaluate arbitrary SQL expressions or verify rewritten row values.
- Property-only, domain-metadata, and application-transaction commits still require write support
  for the table. They do not bypass features that reject all writes. Metadata-only schema changes
  must use `dataChange=false` and cannot stage data-file actions.
- [Domain metadata][domains] changes require `domainMetadata`; user-controlled operations cannot
  modify `delta.*` domains. Setting and removing the same domain, or repeating a domain, in one
  transaction is rejected. Removing a nonexistent user domain is a no-op.
- Application transaction IDs support [idempotent writes][idempotent], with retention affecting
  lookups. The connector checks the recorded application version before writing and supplies a
  consistent ID; recording one alone does not replace the connector's retry/idempotency logic.

### Common maintenance requirements

- Checkpoint, checksum, and declarative log-compaction writes require read and write support for
  the table. A table that can be scanned may still reject log maintenance because of a writer-only
  feature. These operations do not need data-write acknowledgments simply to copy table state.
- [Checkpoints][checkpointing] need complete table state and a published snapshot. Catalog commits
  must be published before checkpointing. V2 can use sidecars or a single checkpoint file. Selecting
  V2 on a table without `v2Checkpoint`, or V1 on a table with it, is rejected; the latter is a
  Kernel limitation even though the Delta protocol permits it. The engine must implement the
  required checkpoint reads, Parquet writes, and metadata lookups. Declarative checkpoint writing
  supports V1 only; use the imperative writer for V2.
- [Checksum writing][checksums] needs reconstructible table statistics and required commit
  timestamps. A non-incremental operation or incomplete counted-file metadata can leave statistics
  indeterminate and make checksum writing unavailable. An existing checksum is not overwritten.
- [Declarative minor log compaction][log-compaction] requires `declarative-plans`, a plan executor,
  a fresh latest snapshot built with checkpoint discovery, and published original commits after the
  selected checkpoint. Adaptive-metadata tables and staged commit paths are unsupported. The legacy
  log-compaction writer returns an unsupported error.
- Publication copies catalog-ratified commits into the published log. Use the returned published
  snapshot for subsequent work. It is a no-op for ordinary filesystem tables without catalog
  commits, and it rejects load-only features. Publication is distinct from checkpointing.
- Physical data-file deletion/VACUUM, transaction-log cleanup, automatic optimization, and automatic
  maintenance scheduling are not supplied by these operations. `vacuumProtocolCheck` and retention
  properties do not imply that Kernel performs cleanup.

## Feature notes

### Append-only tables

When `delta.appendOnly=true`, logical removal/update is prohibited, including selected file removals
and deletion-vector updates with `dataChange=true`. Appends and valid data-preserving rewrites are
allowed. With the property false or absent, merely listing `appendOnly` does not prohibit DML.

### Invariants, constraints, defaults, and generated columns

#### Invariants

The `invariants` protocol feature can be listed, including for non-nullable columns, but schema
annotations containing SQL expression invariants prevent writes and log maintenance. Creating a
schema with those annotations is rejected. Listing the feature without expression invariants does
not by itself block writes.

#### Check constraints

[`checkConstraints`][constraints] reads are available. Existing-table writes need the experimental
flag and connector acknowledgment described below. Creating constraints through table-property
settings is unavailable, including when the flag is enabled.

#### Column defaults

For [`allowColumnDefaults`][defaults], existing-table data writers obtain defaults and acknowledge
that they supply the required values. Kernel exposes top-level defaults; nested-default discovery is
unavailable. Creating a table with this feature and changing a schema that lists it are unsupported.
This does not block checkpoints/checksums on an otherwise writable table.

#### Generated columns: data writes

For [`generatedColumns`][generated], the connector computes and validates the generated values and
explicitly acknowledges that responsibility. A table with generation expressions requires
acknowledgment even for a commit without file additions.

#### Generated columns: Schema

Creating generation expressions or changing a schema that contains effective generated columns is
unsupported. A feature-only table without expressions does not have the same schema-change
restriction.

#### Identity columns

For `identityColumns`, reading existing tables is available; writing, creation, and log maintenance
are unavailable.

### Change feeds and row tracking

#### CDF: DML

With `changeDataFeed`, add-only writes and whole-file removals are available. Data-changing
transactions that combine added files with removed files or DV updates are rejected: Kernel does not
write CDC files for that mixed DML path. A DV-only transaction is distinct from a mixed add-plus-DV
transaction. Valid `dataChange=false` rewrites are allowed.

#### CDF: Schema

Schema changes must avoid the CDF-reserved top-level names `_change_type`, `_commit_version`, and
`_commit_timestamp`, and the physical name `_change_type`. Ordinary CDF does not span differing
logical schemas.

#### Row tracking: CREATE TABLE

`rowTracking` depends on `domainMetadata`. Creation initializes required tracking metadata when
enabled. Enabled and suspended row tracking cannot coexist in one valid configuration.

#### Row tracking: data writes

File writers must provide metadata needed to assign row IDs/versions. Removals and matched DV
updates on enabled tables require explicit acknowledgment of stable-row preservation, including for
data-preserving rewrites. Copied/updated rows preserve stable IDs; copied rows preserve stable
commit versions. Kernel does not verify the connector's materialized values.

#### Row tracking: Snapshot scan

Reading row ID/commit-version metadata requires row tracking to be enabled and configured.

#### Row tracking: CDF

CDF reads can return table data columns and these CDF metadata columns:

- `_change_type`: `insert`, `delete`, `update_preimage`, or `update_postimage`.
- `_commit_version`: the table version containing the change.
- `_commit_timestamp`: the timestamp of that commit.

These CDF columns are distinct from row tracking's stable row ID and per-row commit version.
Requesting either of those row-tracking metadata fields in a CDF scan is rejected.

### Iceberg compatibility

#### Iceberg V1

For `icebergCompatV1`, existing Delta reads are available; writes and log maintenance are
unsupported.

#### Iceberg V2

`icebergCompatV2` requires active column mapping, excludes active V1/V3 and deletion vectors, and
requires compatible schemas and valid `numRecords` statistics on added files. Creation fills
compatible dependency defaults when V2 is enabled. Schema changes are unsupported. DV writes cannot
be combined with active V2. Whole-file removal and valid rewrites remain subject to the
schema/statistics requirements of any added files.

#### Iceberg V3: CREATE TABLE and Add

`icebergCompatV3` requires active column mapping and row tracking, excludes active V1/V2, and
requires compatible schemas and `numRecords` statistics. Creation fills compatible dependency
defaults. File removals, DV updates, rewrites that remove files, and schema changes are unsupported.
Append support does not imply support for arbitrary rearrangement/backfill operations.

#### Iceberg V3: Snapshot scan and CDF

Data reads work through the feature's dependencies, with the [row-tracking snapshot scan][rt-s] and
[CDF][rt-c] qualifications.

### Column mapping, types, and layout

#### Column mapping

`columnMapping` supports name and ID modes with valid field annotations. Connectors use logical
table schemas for user columns, physical schemas for file I/O, and the required mapping transforms.
New mapped fields need fresh IDs/physical names. CDF still has its range-wide schema restrictions. A
property value alone does not establish valid protocol support.

#### Deletion vectors: Snapshot scan and CDF

Reading data must apply the vector's deleted-row mask. A connector that consumes file metadata
supplies that filtering itself.

#### Deletion vectors: DML and Rewrite

Writes require the `deletionVectors` feature and `delta.enableDeletionVectors=true`; the connector
creates the DV content/descriptors. They are also subject to append-only, CDF, row-tracking, and
Iceberg restrictions. Kernel does not turn a row predicate into a new deletion vector for the
connector.

#### Type widening: Schema

For `typeWidening` / `typeWidening-preview`, reading compatible existing data and writing the
current schema are available. This does not implement altering a column's type. Creation can enable
the stable name, not the preview name.

#### Type widening: CDF

CDF cannot span datatype changes.

#### Timestamp without time zone

`timestampNtz` is inferred from timestamp-without-timezone columns at creation. An explicit create
feature signal is not the enablement route. The legacy name `timestampWithoutTimezone` is accepted
when reading; writers use `timestampNtz`.

#### Variant types

For `variantType` / `variantType-preview`, existing-table reads/writes are available with a
compatible engine representation. Creation infers or accepts the stable variant feature, not the
preview feature signal.

#### Variant shredding

For `variantShredding` / `variantShredding-preview`, support for reading shredded data does not mean
Kernel automatically chooses or produces a shredding layout. The connector/engine supplies a
protocol-compatible representation. Creation accepts the stable feature signal and adds its variant
dependency; it does not enable the preview name.

#### File references: reading and writing values

For `fileType` / `fileType-preview`, file-reference values are distinct from Delta data-file
actions. Connectors manage referenced content and use valid paths/locations; returning a value does
not fetch the referenced content.

#### File references: CREATE TABLE

Creation with file-typed schema fields infers `fileType-preview`; it does not write the stable
`fileType` name.

#### Clustering: CREATE TABLE

Create with a clustered layout, rather than an explicit `clustering` feature signal. The
clustering-column list may be empty. Depends on `domainMetadata` and cannot be combined with
partitioned layout.

#### Clustering: data writes

Added files need statistics for the selected clustering columns. The requirement applies to appends,
mixed DML, and rewrites that add files; removal-only or DV-only DML does not need added-file
statistics. The connector performs data clustering/rewriting; the feature does not supply an
optimizer.

#### Materialized partition columns

`materializePartitionColumns` materializes partition columns in the data files. It is a protocol
feature enabled by a create feature signal, not a boolean table property.

#### Collations: reads and existing-table writes

`collations` / `collations-preview` depends on `domainMetadata`. Kernel preserves collation
annotations/statistics but its string predicates retain binary semantics. The connector performs
collation-aware filtering/comparison. Push down only a conservative binary predicate or an opaque
predicate that implements the intended comparison. Opaque predicates can request bounds by exact
collation/version for file skipping; missing bounds must keep the file, and declarative discovery
does not use these bounds. Apply the original row filter after reading. See [filter
pushdown][filters] for the workflow.

#### Collations: CREATE TABLE

Creation infers or accepts the stable `collations` name, not the preview feature signal. Its
[dependency and comparison requirements][co] still apply.

### Catalogs and log features

#### Catalog-managed tables: Snapshot scan

For `catalogManaged` / `catalogOwned-preview`, reads need the catalog-provided log tail/version
information when commits are not yet published. Do not substitute filesystem-only discovery for
catalog commit discovery. Ordinary CDF is unsupported.

#### Catalog-managed tables: writes

Writes need a compatible catalog committer and active in-commit timestamps. Creation uses
`catalogManaged`, not `catalogOwned-preview`.

#### Catalog-managed tables: Log

In addition to the [catalog write requirements][cat-w], publish commits before checkpointing;
log-compaction ranges must also be published.

#### In-commit timestamps

For `inCommitTimestamp`, commit timestamps and enablement metadata must be valid. Checksum writing
requires the snapshot's in-commit timestamp when the property is enabled; absent required timestamp
information prevents the write.

#### V2 checkpoints

Existing V2 checkpoints can be read. Writers choose a compatible V2 format; forcing a V1 write on
such a table is unsupported. Other read/write restrictions still apply.

#### Checkpoint protection

For `checkpointProtection`, existing tables can be read, written, and checkpointed under their other
feature requirements. Create does not expose a feature signal for this feature. Kernel does not
perform history cleanup; a connector implementing cleanup must respect its protection boundary and
the protocol's cleanup rules.

#### Vacuum protocol checks

`vacuumProtocolCheck` recognition does not supply VACUUM or authorize skipping its protocol checks.
A connector performing physical cleanup owns that operation.

#### Domain metadata

`domainMetadata` enables domain actions, with the reserved-domain and transaction restrictions
above. It does not make every system domain user-editable.

## Experimental builds

- With **`check-constraints-in-dev`**, an existing table with `checkConstraints` can be written when
  the connector enforces its constraints and acknowledges that responsibility. The acknowledgment
  is required at commit even for metadata-only transactions with effective constraints. Table
  creation still rejects constraint properties/feature signals. Log maintenance can pass this
  feature's writer gate without a data-write acknowledgment.
- With **`geo-type-in-dev`**, `geospatial` snapshot loads, scans, CDF, and writes are enabled for a
  compatible engine. Creation infers the feature from geometry/geography fields or accepts its
  feature signal. Geospatial fields cannot be partition columns, and compatibility-dependent
  schema restrictions still apply.
- **`adaptiveMetadata-preview`** and **`icebergNativeV4-preview`** gain in-development paths with
  `adaptive-metadata-in-dev`. Preview adaptive metadata requires ID column mapping, active row
  tracking, domain metadata, DVs, and in-commit timestamps; it excludes `v2Checkpoint`. Standalone
  checkpoints and declarative log compaction remain unavailable. Parallel/declarative discovery
  cannot traverse checkpoint actions. Incremental scans can require full-scan fallback for changes
  held only in manifests. Supplying a root manifest is distinct from having Kernel build/commit a
  manifest tree: committing the latter is unsupported.
  Active Iceberg V4 preview rejects ordinary data-file actions; enabling the build flag does not
  establish normal append/DML support for those tables.
- **`adaptiveMetadata`**, **`adaptiveMetadata-dev`**, **`icebergNativeV4`**, and
  **`icebergNativeV4-dev`** remain load-only even with the experimental flag. Their valid required
  dependencies must still be present. Loading their protocol/schema does not enable replay-backed
  metadata reads, scans, publication, or maintenance.

## Table properties and unknown features

Properties configure behavior; they are not another independent support matrix. Check the property
state together with the feature and operation. For example, a table can support deletion vectors
without enabling new DV writes, and can list append-only without prohibiting changes.

- Existing-table property updates accept supported configuration keys such as checkpoint/statistics
  settings, retention, and Parquet settings. They reject feature-enablement/protocol changes and
  kernel-managed keys. Removing `delta.*` properties is unsupported. Application properties outside
  that namespace can be set/unset.
- Create accepts a different set of properties and feature signals, including supported enablement
  properties. Internal values such as materialized row-tracking column names and column-mapping
  maximum ID are not caller-controlled configuration settings.
- Retention settings, automatic optimization hints, and file-size targets do not imply that Kernel
  schedules maintenance, optimizes files, or implements an engine's policy. Recognizing/parsing a
  property is distinct from accepting an update to it and from performing the behavior it names.
- Unknown or unparsable configuration can be retained unparsed when reading existing metadata.
  This is not a promise to honor it, or permission to set unknown `delta.*` keys.
- An unknown writer-only protocol feature does not by itself prevent reads. An unknown reader
  feature prevents snapshot loads/scans; unknown writer features prevent writes and log maintenance.
  Do not infer write support from a successful read.

The [Delta protocol](https://github.com/delta-io/delta/blob/master/PROTOCOL.md) defines legal
feature combinations and connector obligations. This page describes Kernel's available operations
within those requirements; it is not a substitute for the protocol or a performance guarantee.

[incremental]: user-guide/src/reading/incremental_scan.md
[cdf]: user-guide/src/reading/change_data_feed.md
[create-table]: user-guide/src/writing/create_table.md
[alter-table]: user-guide/src/writing/alter_table.md
[domains]: user-guide/src/writing/domain_metadata.md
[idempotent]: user-guide/src/writing/idempotent_writes.md
[checkpointing]: user-guide/src/maintenance/checkpointing.md
[checksums]: user-guide/src/maintenance/version_checksums.md
[log-compaction]: user-guide/src/maintenance/checkpointing.md#log-compaction
[constraints]: user-guide/src/writing/check_constraints.md
[defaults]: user-guide/src/writing/column_defaults.md
[generated]: user-guide/src/writing/generated_columns.md
[filters]: user-guide/src/reading/filter_pushdown.md

[inv]: operation-support.md#invariants
[def]: operation-support.md#column-defaults
[gen-w]: operation-support.md#generated-columns-data-writes
[gen-s]: operation-support.md#generated-columns-schema
[cdf-d]: operation-support.md#cdf-dml
[cdf-s]: operation-support.md#cdf-schema
[rt-n]: operation-support.md#row-tracking-create-table
[rt-w]: operation-support.md#row-tracking-data-writes
[rt-s]: operation-support.md#row-tracking-snapshot-scan
[rt-c]: operation-support.md#row-tracking-cdf
[ib2]: operation-support.md#iceberg-v2
[ib3-w]: operation-support.md#iceberg-v3-create-table-and-add
[ib3-r]: operation-support.md#iceberg-v3-snapshot-scan-and-cdf
[cm]: operation-support.md#column-mapping
[dv-r]: operation-support.md#deletion-vectors-snapshot-scan-and-cdf
[dv-w]: operation-support.md#deletion-vectors-dml-and-rewrite
[tw]: operation-support.md#type-widening-schema
[tw-c]: operation-support.md#type-widening-cdf
[ntz]: operation-support.md#timestamp-without-time-zone
[vs]: operation-support.md#variant-shredding
[ft]: operation-support.md#file-references-reading-and-writing-values
[ft-n]: operation-support.md#file-references-create-table
[cl-n]: operation-support.md#clustering-create-table
[cl-w]: operation-support.md#clustering-data-writes
[co]: operation-support.md#collations-reads-and-existing-table-writes
[co-n]: operation-support.md#collations-create-table
[cat-r]: operation-support.md#catalog-managed-tables-snapshot-scan
[cat-w]: operation-support.md#catalog-managed-tables-writes
[cat-l]: operation-support.md#catalog-managed-tables-log
[ict]: operation-support.md#in-commit-timestamps
[v2]: operation-support.md#v2-checkpoints
