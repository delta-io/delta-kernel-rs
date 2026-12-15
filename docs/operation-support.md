# Table feature and operation support

Rust Kernel support by table feature. Use the revision matching your connector's Kernel version.

✅ Supported · ⚠️ Conditional (follow the link) · ❌ Unsupported · ⛔ Prohibited by protocol

## Reads

| Feature | Snapshot construction | Scan metadata | CDF reads |
|---|---|---|---|
| `appendOnly` | ✅ | ✅ | ✅ |
| `invariants` | ✅ | ✅ | ✅ |
| `checkConstraints` | ✅ | ✅ | ✅ |
| `checkpointProtection` | ✅ | ✅ | ✅ |
| `changeDataFeed` | ✅ | ✅ | ✅ |
| `generatedColumns` | ✅ | ✅ | ✅ |
| `identityColumns` | ✅ | ✅ | ✅ |
| `inCommitTimestamp` | ✅ | ✅ | ✅ |
| `rowTracking` | ✅ | [⚠️][rt-s] | [⚠️][rt-c] |
| `domainMetadata` | ✅ | ✅ | ✅ |
| `icebergCompatV1` | ✅ | ✅ | ✅ |
| `icebergCompatV2` | ✅ | ✅ | ✅ |
| `icebergCompatV3` | ✅ | [⚠️][ib3-s] | [⚠️][ib3-c] |
| `icebergNativeV4` | ✅ | ❌ | ❌ |
| `icebergNativeV4-preview` | ✅ | ❌ | ❌ |
| `icebergNativeV4-dev` | ✅ | ❌ | ❌ |
| `clustering` | ✅ | ✅ | ✅ |
| `materializePartitionColumns` | ✅ | ✅ | ✅ |
| `allowColumnDefaults` | ✅ | ✅ | ✅ |
| `collations` | ✅ | [⚠️][co] | [⚠️][co] |
| `collations-preview` | ✅ | [⚠️][co] | [⚠️][co] |
| `catalogManaged` | ✅ | [⚠️][cat-r] | ❌ |
| `catalogOwned-preview` | ✅ | [⚠️][cat-r] | ❌ |
| `columnMapping` | ✅ | [⚠️][cm-s] | [⚠️][cm-c] |
| `deletionVectors` | ✅ | [✅][dv-s] | [✅][dv-c] |
| `timestampNtz` | ✅ | ✅ | ✅ |
| `typeWidening` | ✅ | ✅ | [⚠️][tw-c] |
| `typeWidening-preview` | ✅ | ✅ | [⚠️][tw-c] |
| `v2Checkpoint` | ✅ | ✅ | ✅ |
| `vacuumProtocolCheck` | ✅ | ✅ | ✅ |
| `variantType` | ✅ | ✅ | ✅ |
| `variantType-preview` | ✅ | ✅ | ✅ |
| `variantShredding` | ✅ | ✅ | ✅ |
| `variantShredding-preview` | ✅ | ✅ | ✅ |
| `fileType` | ✅ | ✅ | [⚠️][ft] |
| `fileType-preview` | ✅ | ✅ | [⚠️][ft] |
| `adaptiveMetadata` | ✅ | ❌ | ❌ |
| `adaptiveMetadata-preview` | ✅ | ❌ | ❌ |
| `adaptiveMetadata-dev` | ✅ | ❌ | ❌ |
| `geospatial` | ❌ | ❌ | ❌ |

## Writes

| Feature | CREATE TABLE | Append files | Remove files / update DVs | Schema changes |
|---|---|---|---|---|
| `appendOnly` | ✅ | ✅ | ⛔ | ✅ |
| `invariants` | [⚠️][inv] | [⚠️][inv] | [⚠️][inv] | [⚠️][inv] |
| `checkConstraints` | ❌ | ❌ | ❌ | ❌ |
| `checkpointProtection` | ❌ | ✅ | ✅ | ✅ |
| `changeDataFeed` | ✅ | ✅ | [⚠️][cdf-d] | [⚠️][cdf-s] |
| `generatedColumns` | ❌ | [⚠️][gen-w] | [⚠️][gen-w] | [⚠️][gen-s] |
| `identityColumns` | ❌ | ❌ | ❌ | ❌ |
| `inCommitTimestamp` | ✅ | ✅ | ✅ | ✅ |
| `rowTracking` | [⚠️][rt-n] | [⚠️][rt-w] | [⚠️][rt-w] | ✅ |
| `domainMetadata` | ✅ | ✅ | ✅ | ✅ |
| `icebergCompatV1` | ❌ | ❌ | ❌ | ❌ |
| `icebergCompatV2` | [⚠️][ib2] | [⚠️][ib2] | [⚠️][ib2] | ❌ |
| `icebergCompatV3` | [⚠️][ib3-w] | [⚠️][ib3-w] | ❌ | ❌ |
| `icebergNativeV4` | ❌ | ❌ | ❌ | ❌ |
| `icebergNativeV4-preview` | ❌ | ❌ | ❌ | ❌ |
| `icebergNativeV4-dev` | ❌ | ❌ | ❌ | ❌ |
| `clustering` | [⚠️][cl-n] | [⚠️][cl-w] | [⚠️][cl-w] | ✅ |
| `materializePartitionColumns` | ✅ | ✅ | ✅ | ✅ |
| `allowColumnDefaults` | ❌ | [⚠️][def] | [⚠️][def] | ❌ |
| `collations` | [⚠️][co-n] | [⚠️][co] | [⚠️][co] | [⚠️][co] |
| `collations-preview` | ❌ | [⚠️][co] | [⚠️][co] | [⚠️][co] |
| `catalogManaged` | [⚠️][cw] | [⚠️][cw] | [⚠️][cw] | [⚠️][cw] |
| `catalogOwned-preview` | ❌ | [⚠️][cw] | [⚠️][cw] | [⚠️][cw] |
| `columnMapping` | [⚠️][cm] | [⚠️][cm] | [⚠️][cm] | [⚠️][cm] |
| `deletionVectors` | ✅ | ✅ | [⚠️][dv-w] | ✅ |
| `timestampNtz` | [⚠️][ntz] | ✅ | ✅ | ✅ |
| `typeWidening` | ✅ | ✅ | ✅ | [⚠️][tw] |
| `typeWidening-preview` | ❌ | ✅ | ✅ | [⚠️][tw] |
| `v2Checkpoint` | ✅ | ✅ | ✅ | ✅ |
| `vacuumProtocolCheck` | ✅ | ✅ | ✅ | ✅ |
| `variantType` | ✅ | ✅ | ✅ | ✅ |
| `variantType-preview` | ❌ | ✅ | ✅ | ✅ |
| `variantShredding` | [⚠️][vs] | [⚠️][vs] | ✅ | ✅ |
| `variantShredding-preview` | ❌ | [⚠️][vs] | ✅ | ✅ |
| `fileType` | ❌ | [⚠️][ft] | [⚠️][ft] | ✅ |
| `fileType-preview` | [⚠️][ft-n] | [⚠️][ft] | [⚠️][ft] | ✅ |
| `adaptiveMetadata` | ❌ | ❌ | ❌ | ❌ |
| `adaptiveMetadata-preview` | ❌ | ❌ | ❌ | ❌ |
| `adaptiveMetadata-dev` | ❌ | ❌ | ❌ | ❌ |
| `geospatial` | ❌ | ❌ | ❌ | ❌ |

## Maintenance

| Feature | OPTIMIZE | Checkpoint | CRC | Log compaction |
|---|---|---|---|---|
| `appendOnly` | ✅ | ✅ | ✅ | ✅ |
| `invariants` | [⚠️][inv] | [⚠️][inv] | [⚠️][inv] | [⚠️][inv] |
| `checkConstraints` | ❌ | ❌ | ❌ | ❌ |
| `checkpointProtection` | ✅ | ✅ | ✅ | ✅ |
| `changeDataFeed` | ✅ | ✅ | ✅ | ✅ |
| `generatedColumns` | [⚠️][gen-w] | ✅ | ✅ | ✅ |
| `identityColumns` | ❌ | ❌ | ❌ | ❌ |
| `inCommitTimestamp` | ✅ | ✅ | [⚠️][ict] | ✅ |
| `rowTracking` | [⚠️][rt-w] | ✅ | ✅ | ✅ |
| `domainMetadata` | ✅ | ✅ | ✅ | ✅ |
| `icebergCompatV1` | ❌ | ❌ | ❌ | ❌ |
| `icebergCompatV2` | [⚠️][ib2] | ✅ | ✅ | ✅ |
| `icebergCompatV3` | ❌ | ✅ | ✅ | ✅ |
| `icebergNativeV4` | ❌ | ❌ | ❌ | ❌ |
| `icebergNativeV4-preview` | ❌ | ❌ | ❌ | ❌ |
| `icebergNativeV4-dev` | ❌ | ❌ | ❌ | ❌ |
| `clustering` | [⚠️][cl-w] | ✅ | ✅ | ✅ |
| `materializePartitionColumns` | ✅ | ✅ | ✅ | ✅ |
| `allowColumnDefaults` | [⚠️][def] | ✅ | ✅ | ✅ |
| `collations` | [⚠️][co] | ✅ | ✅ | ✅ |
| `collations-preview` | [⚠️][co] | ✅ | ✅ | ✅ |
| `catalogManaged` | [⚠️][cat-o] | [⚠️][cat-p] | [⚠️][cat-c] | [⚠️][cl] |
| `catalogOwned-preview` | [⚠️][cat-o] | [⚠️][cat-p] | [⚠️][cat-c] | [⚠️][cl] |
| `columnMapping` | [⚠️][cm] | ✅ | ✅ | ✅ |
| `deletionVectors` | [⚠️][dv-w] | ✅ | ✅ | ✅ |
| `timestampNtz` | ✅ | ✅ | ✅ | ✅ |
| `typeWidening` | ✅ | ✅ | ✅ | ✅ |
| `typeWidening-preview` | ✅ | ✅ | ✅ | ✅ |
| `v2Checkpoint` | ✅ | [⚠️][v2] | ✅ | ✅ |
| `vacuumProtocolCheck` | ✅ | ✅ | ✅ | ✅ |
| `variantType` | ✅ | ✅ | ✅ | ✅ |
| `variantType-preview` | ✅ | ✅ | ✅ | ✅ |
| `variantShredding` | [⚠️][vs] | ✅ | ✅ | ✅ |
| `variantShredding-preview` | [⚠️][vs] | ✅ | ✅ | ✅ |
| `fileType` | [⚠️][ft] | ✅ | ✅ | ✅ |
| `fileType-preview` | [⚠️][ft] | ✅ | ✅ | ✅ |
| `adaptiveMetadata` | ❌ | ❌ | ❌ | ❌ |
| `adaptiveMetadata-preview` | ❌ | ❌ | ❌ | ❌ |
| `adaptiveMetadata-dev` | ❌ | ❌ | ❌ | ❌ |
| `geospatial` | ❌ | ❌ | ❌ | ❌ |

## Scope

Supported operations still require valid schemas, protocols, feature dependencies, and a compatible
engine. Conditional cells link to additional requirements. Prohibited means the Delta protocol
forbids the operation while the feature is active. Combining features combines their restrictions.

A listed feature can be inactive: `appendOnly` restricts changes only when `delta.appendOnly=true`.
Feature notes describe the active state unless stated otherwise; legacy protocols can imply features
without listing them.

The tables assume the [experimental build flags](operation-support.md#experimental-builds) are off.
`internal-api` interfaces are experimental; `declarative-plans` requires a compatible plan executor.
Availability through one execution path does not establish support in every engine or language
binding.

This page owns the compatibility overview. Rustdoc owns API contracts; the linked user-guide pages
explain connector workflows. The matrix is not a performance guarantee.

## Operation definitions

### Read operations

- **Snapshot construction** loads a table version's schema, protocol, and properties.
- **Scan metadata** lists the snapshot's data files, partition values, statistics, DV descriptors,
  and row transforms. The connector reads the files and applies transforms and deletion vectors.
- **CDF reads** return changed rows over an inclusive version range, with `_change_type`,
  `_commit_version`, and `_commit_timestamp`. CDF must be enabled throughout that range.

### Write operations

Kernel commits file actions and metadata; connectors supply row processing and file contents.

- **CREATE TABLE** creates an empty table or one with initial data, schema, features, and
  properties.
- **Append files** adds files without removing existing files or updating their deletion vectors.
- **Remove files / update DVs** records data-changing file removals or deletion-vector updates,
  optionally with replacement files (`dataChange=true`). A DV marks deleted rows within a file.
  These are building blocks for connector-side DELETE, UPDATE, and MERGE.
- **Schema changes** add nullable fields or relax nullability. Drops, renames, type changes, tighter
  nullability, and partitioning/clustering changes are unsupported. Property-only updates are
  separate. See [schema changes][alter-table].

### Maintenance operations

- **OPTIMIZE** replaces data files while preserving logical rows (`dataChange=false`). The connector
  chooses and writes replacement files; Kernel commits them. Kernel does not supply an optimizer.
- **Checkpoint** writes table state at a version, reducing earlier commit replay.
- **CRC** writes a version checksum with table-state summaries for loading and validation;
  it does not checksum data-file contents.
- **Log compaction** summarizes transaction-log commits to reduce log replay. It neither rewrites
  data files nor deletes original commits.

File removal actions do not physically delete files. Kernel does not run VACUUM, clean up log
history, or schedule maintenance.

## Common requirements

### Read requirements

- Snapshot construction/update can target a specified or latest discoverable version. Successful
  construction does not imply scan, replay-backed metadata, or write support.
- Scan metadata requires a nonempty schema. File skipping is conservative: apply the original row
  filter after reading. Projection and metadata-column requests have their own input requirements.
- The scan column covers ordinary scan metadata. Reusing cached scan metadata rejects supplied
  timezones on `TIMESTAMP` partition columns. Declarative scans require `declarative-plans` and a
  plan executor, and reject adaptive-metadata checkpoint actions and those timezone requests.
- [Incremental scans][incremental] return file changes/summaries, not row changes. They require
  original commits after the base version; unavailable history requires a full-scan fallback.
  Typed partition-value output is unsupported. Schema changes within the interval still matter.
- [CDF][cdf] requires retained compatible history and identical logical schemas across the checked
  versions. Schema evolution within the range can prevent CDF reads even when snapshot scans work.
- Row-tracking change listings are separate from CDF row reads. They require row tracking throughout
  the range and materialized row ID/commit-version column names. The connector reads files, applies
  DVs, and reconciles rows by stable ID/version. Additive nullable fields and relaxed nullability
  are allowed; datatype changes are not. CDF reader-feature restrictions still apply.
- Commit inspection/summaries require original history; inspecting a CDC action does not read its
  rows. Timestamp/history queries depend on retained history and timestamp information.
- Missing cached statistics do not mean zero. Replay-backed metadata lookups reject load-only
  features. User-domain metadata reads cannot access system-controlled `delta.*` domains.

### Write requirements

- CREATE TABLE supports unpartitioned, partitioned, or clustered layouts. Partitioning and
  clustering are mutually exclusive; replace-table operations are unsupported. Listing a feature
  differs from using its schema annotations or active properties.
- Writes do not automatically upgrade protocols. Schema additions cannot introduce an unsupported
  feature. Metadata-only schema changes require `dataChange=false` and cannot stage file actions.
- Added files need valid physical schemas/data, partition values, and required statistics. Empty,
  all-void, or unsupported void-containing data schemas cannot be written. Removals/DV updates need
  correct matching metadata for existing files.
- `dataChange=false` rewrites must preserve logical rows and active-feature obligations. Kernel does
  not verify rewritten values. Defaults, generated columns, and CHECK constraints can require
  connector evaluation and acknowledgment.
- Property, domain-metadata, and application-transaction commits still require table write support.
- [User-domain metadata][domains] requires `domainMetadata` and cannot modify `delta.*` domains.
  Repeated domains or setting/removing the same domain in one transaction are rejected. Removing
  a nonexistent user domain is a no-op.
- [Idempotent writes][idempotent] require the connector to check the recorded application version
  and supply a consistent ID. Retention affects lookups; recording an ID alone is insufficient.

### Common log-write requirements

- Checkpoint, CRC, and declarative log compaction require both read and write support. Writer-only
  features can prevent them. Copying table state does not require data-write acknowledgments.
- [Checkpoints][checkpointing] need complete state, a published snapshot, and engine support for
  checkpoint reads, Parquet writes, and metadata lookups. V2 supports sidecars or a single file.
  Selecting V2 without `v2Checkpoint`, or V1 with it, is rejected; the latter is a Kernel
  limitation. Declarative checkpoint writing supports V1 only; use the imperative writer for V2.
- [CRC writing][checksums] needs reconstructible statistics and required commit timestamps.
  Non-incremental operations or incomplete counted-file metadata can leave statistics indeterminate
  and prevent writing. Existing CRC files are not overwritten.
- [Log compaction][log-compaction] requires `declarative-plans`, a plan executor, a fresh latest
  snapshot built with checkpoint discovery, and published original commits after the checkpoint.
  Adaptive-metadata tables and staged commit paths are unsupported. The legacy writer is
  unavailable.
- Publication copies catalog-ratified commits into the published log. Use the returned published
  snapshot. It is a no-op without catalog commits, rejects load-only features, and is separate from
  checkpointing.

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

#### Row tracking: scan metadata

Requesting row ID or row commit-version metadata requires enabled row tracking and configured
materialized column names. Scan metadata supplies the values and transforms the connector must apply
when reading.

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

#### Iceberg V3: scan metadata

Scan metadata uses the feature's column-mapping and row-tracking dependencies. The [column-mapping
scan obligations][cm-s] and [row-tracking metadata requirements][rt-s] apply.

#### Iceberg V3: CDF

CDF reads inherit the [row-tracking CDF restriction][rt-c].

### Column mapping, types, and layout

#### Column mapping: scan metadata

Name and ID modes require valid field annotations. Connectors must read with the physical schema
and column identities, then map back to logical names. Scan metadata supplies per-file transforms
unless they were disabled.

#### Column mapping: CDF

CDF reads apply column mapping but still require exact logical schema equality across the checked
versions. Renames or other logical schema changes within the range are not made readable merely by
enabling column mapping.

#### Column mapping: writes

New mapped fields need fresh IDs/physical names. A property value alone does not establish valid
protocol support. Writers must use valid mapping annotations and physical schemas.

#### Deletion vectors: scan metadata

Scan metadata returns each file's DV descriptor. The connector must read and apply its deleted-row
mask.

#### Deletion vectors: CDF

CDF reads apply deletion-vector masks, including differences between paired vectors when deriving
inserted and deleted rows, through the supplied Engine.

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
[dv-c]: operation-support.md#deletion-vectors-cdf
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
[rt-s]: operation-support.md#row-tracking-scan-metadata
[ib3-s]: operation-support.md#iceberg-v3-scan-metadata
[ib3-c]: operation-support.md#iceberg-v3-cdf
[cm-s]: operation-support.md#column-mapping-scan-metadata
[cm-c]: operation-support.md#column-mapping-cdf
[log-req]: operation-support.md#common-log-write-requirements
[cat-p]: operation-support.md#catalog-managed-tables-checkpoint-writes
[cat-c]: operation-support.md#catalog-managed-tables-crc-writes
[dv-s]: operation-support.md#deletion-vectors-scan-metadata
