# Table feature and operation support

Use this reference when deciding which Delta tables a connector can read, write, or maintain with
Rust Kernel. It describes the code in this revision; consult the same tag or commit as the Kernel
version your connector uses. Recognizing a feature name does not mean every operation is available.

This page owns the compatibility overview. Its notes summarize restrictions needed to interpret the
cells; the linked user-guide pages explain connector workflows, and Rustdoc owns API contracts.

## Reading the matrices

- **🟢 Supported**: available, subject to the common requirements and feature notes below.
- **🟡 Conditional**: available with the conditions linked from that cell. Cells with the same
  condition share a note; conditions that differ by operation have separate targets.
- **🔴 Unsupported**: unavailable through the operation described by the column.
- **⛔ Prohibited**: forbidden by the Delta protocol when the feature is active, rather than a
  missing Kernel capability.

The tables describe valid schemas and protocols with required feature dependencies satisfied.
Combining features combines their restrictions: a supported cell for one feature does not override a
restriction imposed by another. An engine must also support the data types, storage, expressions,
and execution capabilities needed by the operation.

A feature listed in the protocol can be inactive. For example, `appendOnly` restricts data changes
only when `delta.appendOnly=true`. Where a feature has an enablement property, its feature-specific
restrictions below describe the active state unless the note says otherwise. Legacy protocol
versions can imply features without explicit feature lists.

The main tables exclude the experimental `check-constraints-in-dev`, `geo-type-in-dev`, and
`adaptive-metadata-in-dev` build flags. Their additional capabilities are described under
[experimental builds](operation-support.md#experimental-builds). APIs exposed through `internal-api`
are experimental interfaces even when an operation is listed as available. `declarative-plans`
requires a compatible plan executor; support through one execution path does not establish support
through every engine or language binding.

## Read operations

### Snapshot operations

- **Snapshot construction** builds a snapshot and exposes its schema, protocol, and properties.
- **Snapshot file discovery** returns paths for the data files to read from that snapshot, with
  partition values, statistics, deletion-vector descriptors, and per-file transforms. The connector
  reads the data files and applies the required transforms and deletion vectors itself.
- **Kernel row reads** use Kernel's all-in-one scan execution to read the discovered files through
  the supplied Engine, apply row transforms and deletion vectors, and return logical row batches.

File discovery reads transaction-log/checkpoint metadata, not data-file rows. It can succeed when
Kernel row reads are unavailable; see the [row-reading requirements][read-rows]. The discovery and
row-read columns use the ordinary scan path. Cached and declarative file discovery have the separate
limitations described below.

| Feature | Snapshot construction | Snapshot file discovery | Kernel row reads |
|---|---|---|---|
| `appendOnly` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `invariants` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `checkConstraints` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `checkpointProtection` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `changeDataFeed` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `generatedColumns` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `identityColumns` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `inCommitTimestamp` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `rowTracking` | 🟢 Supported | [🟡 Conditional][rt-d] | [🟡 Conditional][rt-r] |
| `domainMetadata` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergCompatV1` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergCompatV2` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergCompatV3` | 🟢 Supported | [🟡 Conditional][ib3-d] | [🟡 Conditional][ib3-k] |
| `icebergNativeV4` | 🟢 Supported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-preview` | 🟢 Supported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-dev` | 🟢 Supported | 🔴 Unsupported | 🔴 Unsupported |
| `clustering` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `materializePartitionColumns` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `allowColumnDefaults` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `collations` | 🟢 Supported | [🟡 Conditional][co] | [🟡 Conditional][co] |
| `collations-preview` | 🟢 Supported | [🟡 Conditional][co] | [🟡 Conditional][co] |
| `catalogManaged` | 🟢 Supported | [🟡 Conditional][cat-r] | [🟡 Conditional][cat-r] |
| `catalogOwned-preview` | 🟢 Supported | [🟡 Conditional][cat-r] | [🟡 Conditional][cat-r] |
| `columnMapping` | 🟢 Supported | [🟡 Conditional][cm-d] | [🟢 Supported][cm-r] |
| `deletionVectors` | 🟢 Supported | [🟢 Supported][dv-d] | [🟢 Supported][dv-r] |
| `timestampNtz` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `typeWidening` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `typeWidening-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `v2Checkpoint` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `vacuumProtocolCheck` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantType` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantType-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantShredding` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantShredding-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `fileType` | 🟢 Supported | 🟢 Supported | [🟡 Conditional][ft] |
| `fileType-preview` | 🟢 Supported | 🟢 Supported | [🟡 Conditional][ft] |
| `adaptiveMetadata` | 🟢 Supported | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-preview` | 🟢 Supported | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-dev` | 🟢 Supported | 🔴 Unsupported | 🔴 Unsupported |
| `geospatial` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |

#### Kernel row-reading requirements

Kernel row reads require row transforms to remain enabled. Disabling them, or supplying a timezone
for `TIMESTAMP` partition columns, leaves ordinary file discovery available but rejects Kernel's
all-in-one row reads. The connector must then use its own reader and reconstruct logical rows,
including partition values, mapped column names, and requested row-tracking metadata. Deletion
vectors are still returned with discovered files and must also be applied.

### Change Data Feed reads

**CDF reads** return changed rows over an inclusive version range, with `_change_type`,
`_commit_version`, and `_commit_timestamp`. CDF must be enabled throughout the requested range. This
column describes the ordinary CDF row-reading path, not the separate row-tracking file listing.

| Feature | CDF reads |
|---|---|
| `appendOnly` | 🟢 Supported |
| `invariants` | 🟢 Supported |
| `checkConstraints` | 🟢 Supported |
| `checkpointProtection` | 🟢 Supported |
| `changeDataFeed` | 🟢 Supported |
| `generatedColumns` | 🟢 Supported |
| `identityColumns` | 🟢 Supported |
| `inCommitTimestamp` | 🟢 Supported |
| `rowTracking` | [🟡 Conditional][rt-c] |
| `domainMetadata` | 🟢 Supported |
| `icebergCompatV1` | 🟢 Supported |
| `icebergCompatV2` | 🟢 Supported |
| `icebergCompatV3` | [🟡 Conditional][ib3-c] |
| `icebergNativeV4` | 🔴 Unsupported |
| `icebergNativeV4-preview` | 🔴 Unsupported |
| `icebergNativeV4-dev` | 🔴 Unsupported |
| `clustering` | 🟢 Supported |
| `materializePartitionColumns` | 🟢 Supported |
| `allowColumnDefaults` | 🟢 Supported |
| `collations` | [🟡 Conditional][co] |
| `collations-preview` | [🟡 Conditional][co] |
| `catalogManaged` | 🔴 Unsupported |
| `catalogOwned-preview` | 🔴 Unsupported |
| `columnMapping` | [🟡 Conditional][cm-c] |
| `deletionVectors` | [🟢 Supported][dv-r] |
| `timestampNtz` | 🟢 Supported |
| `typeWidening` | [🟡 Conditional][tw-c] |
| `typeWidening-preview` | [🟡 Conditional][tw-c] |
| `v2Checkpoint` | 🟢 Supported |
| `vacuumProtocolCheck` | 🟢 Supported |
| `variantType` | 🟢 Supported |
| `variantType-preview` | 🟢 Supported |
| `variantShredding` | 🟢 Supported |
| `variantShredding-preview` | 🟢 Supported |
| `fileType` | [🟡 Conditional][ft] |
| `fileType-preview` | [🟡 Conditional][ft] |
| `adaptiveMetadata` | 🔴 Unsupported |
| `adaptiveMetadata-preview` | 🔴 Unsupported |
| `adaptiveMetadata-dev` | 🔴 Unsupported |
| `geospatial` | 🔴 Unsupported |

### Read requirements and related operations

- Snapshot loading and updating support a specified version or the latest discoverable version.
  A loaded snapshot does not imply that row scans, metadata lookups involving log replay, or writes
  are supported. This distinction matters for the load-only adaptive-metadata and Iceberg V4 names.
- Both snapshot file discovery and Kernel row reads need a nonempty table schema. Projection,
  data skipping, and metadata-column selection have their own input requirements. File skipping
  is conservative; connectors still apply the query's original row filter after reading.
- The snapshot columns describe ordinary file discovery and row reads. Reusing cached discovery
  metadata rejects connector-supplied timezones on `TIMESTAMP` partition columns. Declarative
  discovery requires `declarative-plans` and a plan executor, and rejects adaptive-metadata
  checkpoint actions and those timezone requests.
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

## Write operations

Kernel commits file actions and table metadata; the connector supplies SQL row processing and the
required file contents. Each column below describes a specific kind of change, not a SQL execution
engine or an automatic maintenance job.

### Table creation and data changes

- **CREATE TABLE** creates an empty table or a table with initial data, including the requested
  schema, table features, properties, and partitioned or clustered layout where available.
- **Append files** adds new data files to an existing table without removing existing files or
  updating their deletion vectors. The caller supplies the files and required per-file metadata.
- **Remove files / update DVs** records data-changing file removals or deletion-vector updates,
  optionally with replacement files, using `dataChange=true`. A deletion vector (DV) marks rows
  deleted within a file. These are building blocks for DELETE, UPDATE, or MERGE after the connector
  determines which rows to change; Kernel does not execute those SQL statements. Removing a file
  from the table does not physically delete it from storage.

| Feature | CREATE TABLE | Append files | Remove files / update DVs |
|---|---|---|---|
| `appendOnly` | 🟢 Supported | 🟢 Supported | ⛔ Prohibited |
| `invariants` | [🟡 Conditional][inv] | [🟡 Conditional][inv] | [🟡 Conditional][inv] |
| `checkConstraints` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `checkpointProtection` | 🔴 Unsupported | 🟢 Supported | 🟢 Supported |
| `changeDataFeed` | 🟢 Supported | 🟢 Supported | [🟡 Conditional][cdf-d] |
| `generatedColumns` | 🔴 Unsupported | [🟡 Conditional][gen-w] | [🟡 Conditional][gen-w] |
| `identityColumns` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `inCommitTimestamp` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `rowTracking` | [🟡 Conditional][rt-n] | [🟡 Conditional][rt-w] | [🟡 Conditional][rt-w] |
| `domainMetadata` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergCompatV1` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergCompatV2` | [🟡 Conditional][ib2] | [🟡 Conditional][ib2] | [🟡 Conditional][ib2] |
| `icebergCompatV3` | [🟡 Conditional][ib3-w] | [🟡 Conditional][ib3-w] | 🔴 Unsupported |
| `icebergNativeV4` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-preview` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-dev` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `clustering` | [🟡 Conditional][cl-n] | [🟡 Conditional][cl-w] | [🟡 Conditional][cl-w] |
| `materializePartitionColumns` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `allowColumnDefaults` | 🔴 Unsupported | [🟡 Conditional][def] | [🟡 Conditional][def] |
| `collations` | [🟡 Conditional][co-n] | [🟡 Conditional][co] | [🟡 Conditional][co] |
| `collations-preview` | 🔴 Unsupported | [🟡 Conditional][co] | [🟡 Conditional][co] |
| `catalogManaged` | [🟡 Conditional][cw] | [🟡 Conditional][cw] | [🟡 Conditional][cw] |
| `catalogOwned-preview` | 🔴 Unsupported | [🟡 Conditional][cw] | [🟡 Conditional][cw] |
| `columnMapping` | [🟡 Conditional][cm] | [🟡 Conditional][cm] | [🟡 Conditional][cm] |
| `deletionVectors` | 🟢 Supported | 🟢 Supported | [🟡 Conditional][dv-w] |
| `timestampNtz` | [🟡 Conditional][ntz] | 🟢 Supported | 🟢 Supported |
| `typeWidening` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `typeWidening-preview` | 🔴 Unsupported | 🟢 Supported | 🟢 Supported |
| `v2Checkpoint` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `vacuumProtocolCheck` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantType` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantType-preview` | 🔴 Unsupported | 🟢 Supported | 🟢 Supported |
| `variantShredding` | [🟡 Conditional][vs] | [🟡 Conditional][vs] | 🟢 Supported |
| `variantShredding-preview` | 🔴 Unsupported | [🟡 Conditional][vs] | 🟢 Supported |
| `fileType` | 🔴 Unsupported | [🟡 Conditional][ft] | [🟡 Conditional][ft] |
| `fileType-preview` | [🟡 Conditional][ft-n] | [🟡 Conditional][ft] | [🟡 Conditional][ft] |
| `adaptiveMetadata` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-preview` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-dev` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `geospatial` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |

### OPTIMIZE and schema changes

- **OPTIMIZE** replaces existing table data files while preserving the logical rows, using
  `dataChange=false`. Combining small data files into larger ones or reorganizing their layout
  are examples. The connector chooses and writes the replacement files; Kernel commits the file
  changes. This column does not imply that Kernel executes the SQL command or supplies an optimizer.
- **Schema changes** add nullable columns/fields or relax nullability on an existing table.
  They do not cover dropping or renaming columns, changing their types, tightening nullability,
  or changing partitioning/clustering. Feature-specific restrictions still apply. Property-only
  updates are a separate operation.

| Feature | OPTIMIZE | Schema changes |
|---|---|---|
| `appendOnly` | 🟢 Supported | 🟢 Supported |
| `invariants` | [🟡 Conditional][inv] | [🟡 Conditional][inv] |
| `checkConstraints` | 🔴 Unsupported | 🔴 Unsupported |
| `checkpointProtection` | 🟢 Supported | 🟢 Supported |
| `changeDataFeed` | 🟢 Supported | [🟡 Conditional][cdf-s] |
| `generatedColumns` | [🟡 Conditional][gen-w] | [🟡 Conditional][gen-s] |
| `identityColumns` | 🔴 Unsupported | 🔴 Unsupported |
| `inCommitTimestamp` | 🟢 Supported | 🟢 Supported |
| `rowTracking` | [🟡 Conditional][rt-w] | 🟢 Supported |
| `domainMetadata` | 🟢 Supported | 🟢 Supported |
| `icebergCompatV1` | 🔴 Unsupported | 🔴 Unsupported |
| `icebergCompatV2` | [🟡 Conditional][ib2] | 🔴 Unsupported |
| `icebergCompatV3` | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4` | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-preview` | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-dev` | 🔴 Unsupported | 🔴 Unsupported |
| `clustering` | [🟡 Conditional][cl-w] | 🟢 Supported |
| `materializePartitionColumns` | 🟢 Supported | 🟢 Supported |
| `allowColumnDefaults` | [🟡 Conditional][def] | 🔴 Unsupported |
| `collations` | [🟡 Conditional][co] | [🟡 Conditional][co] |
| `collations-preview` | [🟡 Conditional][co] | [🟡 Conditional][co] |
| `catalogManaged` | [🟡 Conditional][cat-o] | [🟡 Conditional][cw] |
| `catalogOwned-preview` | [🟡 Conditional][cat-o] | [🟡 Conditional][cw] |
| `columnMapping` | [🟡 Conditional][cm] | [🟡 Conditional][cm] |
| `deletionVectors` | [🟡 Conditional][dv-w] | 🟢 Supported |
| `timestampNtz` | 🟢 Supported | 🟢 Supported |
| `typeWidening` | 🟢 Supported | [🟡 Conditional][tw] |
| `typeWidening-preview` | 🟢 Supported | [🟡 Conditional][tw] |
| `v2Checkpoint` | 🟢 Supported | 🟢 Supported |
| `vacuumProtocolCheck` | 🟢 Supported | 🟢 Supported |
| `variantType` | 🟢 Supported | 🟢 Supported |
| `variantType-preview` | 🟢 Supported | 🟢 Supported |
| `variantShredding` | [🟡 Conditional][vs] | 🟢 Supported |
| `variantShredding-preview` | [🟡 Conditional][vs] | 🟢 Supported |
| `fileType` | [🟡 Conditional][ft] | 🟢 Supported |
| `fileType-preview` | [🟡 Conditional][ft] | 🟢 Supported |
| `adaptiveMetadata` | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-preview` | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-dev` | 🔴 Unsupported | 🔴 Unsupported |
| `geospatial` | 🔴 Unsupported | 🔴 Unsupported |

### Log writes

These columns write files under `_delta_log`; they do not compact or reorganize table data files.

- **Checkpoint** writes a checkpoint containing the table state at a version, so readers
  can reconstruct that state without replaying every earlier commit.
- **CRC** writes a version checksum containing table-state summaries used for faster
  snapshot loading and validation. This is not a checksum of the contents of every data file.
- **Log compaction** writes a reconciled summary of a range of transaction-log commit
  files. It reduces the files needed for log replay, not the number of table data files, and does
  not delete the original commits.

These log writes are separate from OPTIMIZE. None of them runs VACUUM, physically deletes data
files, or cleans up transaction-log history. Read the [common log-write requirements][log-req]
before using any of these cells.

| Feature | Checkpoint | CRC | Log compaction |
|---|---|---|---|
| `appendOnly` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `invariants` | [🟡 Conditional][inv] | [🟡 Conditional][inv] | [🟡 Conditional][inv] |
| `checkConstraints` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `checkpointProtection` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `changeDataFeed` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `generatedColumns` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `identityColumns` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `inCommitTimestamp` | 🟢 Supported | [🟡 Conditional][ict] | 🟢 Supported |
| `rowTracking` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `domainMetadata` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergCompatV1` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergCompatV2` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergCompatV3` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `icebergNativeV4` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-preview` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `icebergNativeV4-dev` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `clustering` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `materializePartitionColumns` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `allowColumnDefaults` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `collations` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `collations-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `catalogManaged` | [🟡 Conditional][cat-p] | [🟡 Conditional][cat-c] | [🟡 Conditional][cl] |
| `catalogOwned-preview` | [🟡 Conditional][cat-p] | [🟡 Conditional][cat-c] | [🟡 Conditional][cl] |
| `columnMapping` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `deletionVectors` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `timestampNtz` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `typeWidening` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `typeWidening-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `v2Checkpoint` | [🟡 Conditional][v2] | 🟢 Supported | 🟢 Supported |
| `vacuumProtocolCheck` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantType` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantType-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantShredding` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `variantShredding-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `fileType` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `fileType-preview` | 🟢 Supported | 🟢 Supported | 🟢 Supported |
| `adaptiveMetadata` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-preview` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `adaptiveMetadata-dev` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |
| `geospatial` | 🔴 Unsupported | 🔴 Unsupported | 🔴 Unsupported |

### Common write requirements and related operations

- Create supports an empty table or initial data, with unpartitioned, partitioned, or clustered
  layout. Partitioning and clustering are mutually exclusive. Replace-table operations are not
  supported. Creating a table that merely lists a feature is different from creating one that uses
  the feature's schema annotations or active properties.
- Write support does not imply automatic protocol upgrades. Schema additions cannot introduce a
  feature that the existing protocol does not support. Changing column types, dropping/renaming
  columns, tightening nullability, and changing partitioning/clustering are outside the supported
  schema-change operations. See [schema changes][alter-table] for the workflow and restrictions.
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

### Common log-write requirements

- Checkpoint, checksum, and declarative log-compaction writes require read and write support for
  the table. A table that allows reads may still reject log-file writes because of a writer-only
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
allowed. With the property false or absent, merely listing `appendOnly` does not prohibit
data-changing removals or updates.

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

#### Generated columns: schema changes

Creating generation expressions or changing a schema that contains effective generated columns is
unsupported. A feature-only table without expressions does not have the same schema-change
restriction.

#### Identity columns

For `identityColumns`, reading existing tables is available; writing, creation, and log maintenance
are unavailable.

### Change feeds and row tracking

#### CDF: remove files and update DVs

With `changeDataFeed`, add-only writes and whole-file removals are available. Data-changing
transactions that combine added files with removed files or DV updates are rejected: Kernel does not
write CDC files for that mixed write path. A DV-only transaction is distinct from a mixed
add-plus-DV transaction. Valid `dataChange=false` rewrites are allowed.

#### CDF: schema changes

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

#### Row tracking: snapshot file discovery

Requesting row ID or row commit-version metadata in a scan's schema requires row tracking to be
enabled and its materialized column names to be configured. File discovery returns the metadata and
transforms needed to reconstruct those values; the connector must apply them when reading.

#### Row tracking: Kernel row reads

The [same metadata-column requirements][rt-d] apply. Kernel's row reader reconstructs requested row
IDs and row commit versions through the supplied Engine, with row transforms enabled.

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

#### Iceberg V3: CREATE TABLE and Append files

`icebergCompatV3` requires active column mapping and row tracking, excludes active V1/V2, and
requires compatible schemas and `numRecords` statistics. Creation fills compatible dependency
defaults. File removals, DV updates, rewrites that remove files, and schema changes are unsupported.
Append support does not imply support for arbitrary rearrangement/backfill operations.

#### Iceberg V3: snapshot file discovery

Discovery uses the feature's column-mapping and row-tracking dependencies. The [column-mapping
discovery obligations][cm-d] and [row-tracking metadata requirements][rt-d] apply.

#### Iceberg V3: Kernel row reads

Kernel reads rows through the feature's dependencies. Requests for row-tracking metadata have [the
same row-reading requirements][rt-r].

#### Iceberg V3: CDF

CDF reads inherit the [row-tracking CDF restriction][rt-c].

### Column mapping, types, and layout

#### Column mapping: snapshot file discovery

Name and ID modes are supported with valid field annotations. A connector reading the discovered
files must use the physical schema and the mode's column identity, then apply the mapping back to
logical column names. Discovery supplies per-file transforms unless row transforms were disabled.

#### Column mapping: Kernel row reads

Kernel's row reader uses the physical schema and the supplied Engine to resolve file columns and
return logical names. The connector does not need to reapply Kernel's column-mapping transforms.

#### Column mapping: CDF

CDF reads apply column mapping but still require exact logical schema equality across the checked
versions. Renames or other logical schema changes within the range are not made readable merely by
enabling column mapping.

#### Column mapping: writes

New mapped fields need fresh IDs/physical names. A property value alone does not establish valid
protocol support. Writers must use valid mapping annotations and physical schemas.

#### Deletion vectors: snapshot file discovery

Discovery returns each file's deletion-vector descriptor; it does not filter the file's data rows. A
connector that reads the files itself must read and apply the vector's deleted-row mask.

#### Deletion vectors: Kernel row reads and CDF

Kernel's snapshot row reader reads the deletion vector and removes masked rows. The CDF row reader
also resolves changes between paired deletion vectors when deriving inserted and deleted rows. These
paths apply the vector processing through the supplied Engine.

#### Deletion vectors: file changes and rewrites

Updating deletion vectors requires the `deletionVectors` feature and
`delta.enableDeletionVectors=true`; the connector creates the DV content/descriptors. Whole-file
removals and rewrites are also subject to append-only, CDF, row-tracking, and Iceberg restrictions.
Kernel does not turn a row predicate into a new deletion vector for the connector.

#### Type widening: schema changes

For `typeWidening` / `typeWidening-preview`, reading compatible existing data and writing the
current schema are available. This does not implement altering a column's type. Creation can enable
the stable name, not the preview name.

#### Type widening: CDF

CDF cannot span datatype changes.

#### Timestamp without time zone

`timestampNtz` is inferred from timestamp-without-timezone columns at creation. An explicit create
feature signal is not the enablement route. The legacy name `timestampWithoutTimezone` is accepted
when reading; writers use `timestampNtz`. See [auto-enabled features][create-features].

#### Variant types

For `variantType` / `variantType-preview`, existing-table reads/writes are available with a
compatible engine representation. Creation infers or accepts the stable variant feature, not the
preview feature signal; see [auto-enabled features][create-features].

#### Variant shredding

For `variantShredding` / `variantShredding-preview`, support for reading shredded data does not mean
Kernel automatically chooses or produces a shredding layout. The connector/engine supplies a
protocol-compatible representation. Creation accepts the stable feature signal and adds its variant
dependency; it does not enable the preview name. See [creation feature signals][create-signals].

#### File references: reading and writing values

For `fileType` / `fileType-preview`, file-reference values are distinct from Delta data-file
actions. Connectors manage referenced content and use valid paths/locations; returning a value does
not fetch the referenced content.

#### File references: CREATE TABLE

Creation with file-typed schema fields infers `fileType-preview`; it does not write the stable
`fileType` name. See [auto-enabled features][create-features].

#### Clustering: CREATE TABLE

Create with a clustered layout, rather than an explicit `clustering` feature signal. The
clustering-column list may be empty. Depends on `domainMetadata` and cannot be combined with
partitioned layout. See [auto-enabled features][create-features].

#### Clustering: data writes

Added files need statistics for the selected clustering columns. The requirement applies to appends,
file changes with additions, and rewrites that add files; removal-only or DV-only changes do not
need added-file statistics. The connector performs data clustering/rewriting; the feature does not
supply an optimizer.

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
[dependency and comparison requirements][co] still apply; see
[auto-enabled features][create-features].

### Catalogs and log features

#### Catalog-managed tables: snapshot reads

For `catalogManaged` / `catalogOwned-preview`, reads need the catalog-provided log tail/version
information when commits are not yet published. Do not substitute filesystem-only discovery for
catalog commit discovery. Ordinary CDF is unsupported.

#### Catalog-managed tables: writes

Writes need a compatible catalog committer and active in-commit timestamps. Creation uses
`catalogManaged`, not `catalogOwned-preview`.

#### Catalog-managed tables: OPTIMIZE

The connector must obtain the managing catalog's explicit permission before performing OPTIMIZE,
in addition to meeting the [write requirements][cw]. The protocol prohibits this maintenance
operation by default.

#### Catalog-managed tables: checkpoint writes

Publish catalog-ratified commits before checkpointing. The snapshot must contain published
references for all its commits; loading or reading an unpublished catalog tail is not sufficient.

#### Catalog-managed tables: CRC writes

CRC writing requires the catalog table's active in-commit timestamp to be available, in addition to
the [common CRC requirements][log-req]. See [in-commit timestamps][ict].

#### Catalog-managed tables: log compaction writes

The compacted interval must consist of published original commits. A catalog-provided staged commit
path cannot be included merely because the snapshot can read it.

#### In-commit timestamps: CRC writes

For `inCommitTimestamp`, commit timestamps and enablement metadata must be valid. Checksum writing
requires the snapshot's in-commit timestamp when the property is enabled; absent required timestamp
information prevents the write.

#### V2 checkpoints: checkpoint writes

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
  creation still rejects constraint properties/feature signals. Log-file writes can pass this
  feature's writer gate without a data-write acknowledgment.
- With **`geo-type-in-dev`**, `geospatial` snapshot loads, scans, CDF, and writes are enabled for a
  compatible engine. Creation infers the feature from geometry/geography fields or accepts its
  feature signal. Geospatial fields cannot be partition columns, and compatibility-dependent
  schema restrictions still apply.
- **`adaptiveMetadata-preview`** and **`icebergNativeV4-preview`** gain in-development paths with
  `adaptive-metadata-in-dev`. Preview adaptive metadata requires ID column mapping, active row
  tracking, domain metadata, DVs, and in-commit timestamps; it excludes `v2Checkpoint`. Standalone
  checkpoints and declarative log compaction remain unavailable. Declarative discovery cannot
  traverse checkpoint actions. Incremental scans can require full-scan fallback for changes held
  only in manifests. Supplying a root manifest is distinct from having Kernel build/commit a
  manifest tree: committing the latter is unsupported.
  Active Iceberg V4 preview rejects ordinary data-file actions; enabling the build flag does not
  establish normal append or file-change support for those tables.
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
[create-features]: user-guide/src/writing/create_table.md#auto-enabled-features
[create-signals]: user-guide/src/writing/create_table.md#feature-signal-only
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
[gen-s]: operation-support.md#generated-columns-schema-changes
[cdf-d]: operation-support.md#cdf-remove-files-and-update-dvs
[cdf-s]: operation-support.md#cdf-schema-changes
[rt-n]: operation-support.md#row-tracking-create-table
[rt-w]: operation-support.md#row-tracking-data-writes
[rt-c]: operation-support.md#row-tracking-cdf
[ib2]: operation-support.md#iceberg-v2
[ib3-w]: operation-support.md#iceberg-v3-create-table-and-append-files
[cm]: operation-support.md#column-mapping-writes
[dv-r]: operation-support.md#deletion-vectors-kernel-row-reads-and-cdf
[dv-w]: operation-support.md#deletion-vectors-file-changes-and-rewrites
[tw]: operation-support.md#type-widening-schema-changes
[tw-c]: operation-support.md#type-widening-cdf
[ntz]: operation-support.md#timestamp-without-time-zone
[vs]: operation-support.md#variant-shredding
[ft]: operation-support.md#file-references-reading-and-writing-values
[ft-n]: operation-support.md#file-references-create-table
[cl-n]: operation-support.md#clustering-create-table
[cl-w]: operation-support.md#clustering-data-writes
[co]: operation-support.md#collations-reads-and-existing-table-writes
[co-n]: operation-support.md#collations-create-table
[cat-r]: operation-support.md#catalog-managed-tables-snapshot-reads
[cw]: operation-support.md#catalog-managed-tables-writes
[cat-o]: operation-support.md#catalog-managed-tables-optimize
[cl]: operation-support.md#catalog-managed-tables-log-compaction-writes
[ict]: operation-support.md#in-commit-timestamps-crc-writes
[v2]: operation-support.md#v2-checkpoints-checkpoint-writes
[rt-d]: operation-support.md#row-tracking-snapshot-file-discovery
[rt-r]: operation-support.md#row-tracking-kernel-row-reads
[ib3-d]: operation-support.md#iceberg-v3-snapshot-file-discovery
[ib3-k]: operation-support.md#iceberg-v3-kernel-row-reads
[ib3-c]: operation-support.md#iceberg-v3-cdf
[cm-d]: operation-support.md#column-mapping-snapshot-file-discovery
[cm-c]: operation-support.md#column-mapping-cdf
[read-rows]: operation-support.md#kernel-row-reading-requirements
[log-req]: operation-support.md#common-log-write-requirements
[cat-p]: operation-support.md#catalog-managed-tables-checkpoint-writes
[cat-c]: operation-support.md#catalog-managed-tables-crc-writes
[cm-r]: operation-support.md#column-mapping-kernel-row-reads
[dv-d]: operation-support.md#deletion-vectors-snapshot-file-discovery
