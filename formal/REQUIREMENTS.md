# Protocol clauses and evidence

This checklist covers the **declared modeled subset**, not every requirement in Delta. The source
is the unmodified [pinned PROTOCOL.md](protocol/PROTOCOL.md), at the revision and digest in
[source.json](protocol/source.json). Links below identify the normative clauses; identifiers name
reviewable definitions and proofs. [CONFORMANCE.md](CONFORMANCE.md) lists remaining areas.
The separate [source inventory](PROTOCOL_INVENTORY.md) retains every source block, including
unmodeled prose and schema rows. Indexing all source does not establish full semantic coverage.

Evidence has three different meanings:

- **Proof:** universal over the stated abstract inputs and assumptions. It verifies Lean properties;
  it does not establish that a file decoder, SQL evaluator, storage service, or Rust refines them.
- **Finite semantics:** explicit nullable-integer rows and named constraint evaluations, checked
  against an independent Python reference. These do not decode actual data or evaluate arbitrary SQL.
- **Rust reads:** selected snapshot observations compared through public APIs. Raw log fixtures do
  not test Rust write rejection, physical row decoding, or concurrent publication.
- **Public writes:** the separate `write_space.py` campaign checks actual nullable-long rows,
  selected emitted representations and append-only rejections. It supplies no arbitrary SQL or
  column-feature write-validation guarantee and performs no crash/concurrent-writer experiment.
- **Physical reads:** `physical_space.py` writes independent Parquet and portable DV fixtures,
  and submits actual outputs with occurrence certificates. The checker is proved sound and
  complete against the independent declarative read contract; physical interpretation and
  translation remain tested boundaries, with no universal Rust refinement proof.

## Atomic history and observations

| Protocol clause | Definition and useful proof | Executable evidence | Limit |
| --- | --- | --- | --- |
| [Delta log entries](protocol/PROTOCOL.md#delta-log-entries): one atomic action set per version; unique keys | [Model.lean](DeltaProtocol/Model.lean): `Commit.Unique`, `applyCommit`; [Proofs.lean](DeltaProtocol/Proofs.lean): `applyCommit_permutation`, `applyCommit_preserves_invariants` | `DeltaProtocolTests.lean`; `harness.py`; `test_harness.py`; `legality_space.py` duplicate/action-order cases | Selected action types and fields only; transport decoding is outside the proofs. |
| [Delta table specification](protocol/PROTOCOL.md#delta-table-specification): ordered, contiguous versions and snapshot state | `applyCommit`, `replayFrom`; `replayFrom_append`, `replayFrom_preserves`, `replayFrom_nextVersion` | Version-gap examples; independent storage inventories; incremental base/target schedules | Timestamp-to-version resolution and arbitrary discovery races remain open. |
| [Action reconciliation](protocol/PROTOCOL.md#action-reconciliation): latest reference at each key | `SnapshotResult`, `SnapshotResult.unique`, `SnapshotResult.of_reconstruction`; `reconcile_lookup_latest` | Actual Rust snapshots pass `checkSnapshot_iff`; separate transaction/domain/file histories and corruption tests | Selected observation projection and retention are explicit, not inferred from Kernel. Commit provenance is checked separately. |
| [Add/Remove](protocol/PROTOCOL.md#add-file-and-remove-file): `(path,DV)` identity, refresh, per-path restrictions | `FileKey`, `TableState.WellFormed`; `activeFile_tombstone_disjoint`, `add_replaces_tombstone`, `remove_suppresses_add` | Metadata-refresh and DV permutations in Lean, legality search, and Rust reads | Actual DV bytes and physical-file immutability require a refinement. |
| [Transaction identifiers](protocol/PROTOCOL.md#transaction-identifiers): latest transaction version, not maximum | `TableState.transactionVersion`; `transaction_latest_wins` | Decreasing and independent application IDs in Lean and Rust histories | Transaction expiry and write idempotence are not implemented by this law. |
| [Domain metadata](protocol/PROTOCOL.md#domain-metadata): last configuration; removals suppress old values | `TableState.domain`; `removed_domain_is_absent` | Removed/recreated domain fixtures and independent checkpoint/CRC records | Feature-specific configuration contents remain opaque. |
| [Commit provenance](protocol/PROTOCOL.md#commit-provenance-information): target-version information | `Commit.commitInfo`, `TableState.commitInfo`; `applyCommit` replaces it atomically | Target-only examples; optional provenance campaign and CRC diagnostic | Optional fields are not mandatory operation-name contracts. |

## Physical row reads

| Protocol clause | Definition and useful proof | Executable evidence | Limit |
| --- | --- | --- | --- |
| [DV reader requirements](protocol/PROTOCOL.md#reader-requirements-for-deletion-vectors): exactly the live undeleted occurrences | `TableState.rowVisible`, `ReadResult`, `ReadResult.unique`, `ReadResult.countP_eq`, `ReadPartition.correct` by induction; `physical_certificate_sound` and `physical_certificate_complete` | `physical_space.py`, `test_physical.py`, independent portable DV bytes, actual Rust outputs certified by Lean; lost/extra/changed rows and forged certificates rejected | Codec correctness, arbitrary types, absolute-path DV storage and corruption behavior remain separate obligations. |
| [Deletion Vectors](protocol/PROTOCOL.md#deletion-vectors): reads honor existing DVs when creation is disabled | Indexed row meaning depends on the live `(path,DV)` and physical rows | Property false/unset after DV creation, followed by cold/forward/latest row observations | Feature enablement is not a full Rust writer-legality check. |
| [Column mapping](protocol/PROTOCOL.md#reader-requirements-for-column-mapping): physical names/ids survive logical renames | Schema remains opaque to core row selection | Physical Parquet field names and ids, `name`/`id` modes, logical rename and NULL/duplicate rows | Nested schemas, missing field ids/columns and broader schema evolution remain open. |

`Conformance/Physical.lean` proves `visibleOccurrences_exact`: its finite inventory agrees with the
core visibility predicate at every file and position. `Conformance/ReadCertificate.lean` proves
acceptance implies the core read relation, and every correct output has an accepted certificate.
The Python generator is untrusted; expected-row generation stays outside the core as a diagnostic
cross-check. This certifies supplied interpreted outputs, not all Rust executions.
`SnapshotResult.reads_sound` and `Conformance.snapshot_and_rows_sound` compose the snapshot and read
contracts: the row domain comes from an accepted actual snapshot. A missing or rejected snapshot
cannot be replaced with a generated expected state. The target comes from the request. Full and
incremental accepted outputs have equal required totals by `SnapshotOutput.totals_unique`.
[The review guide](REVIEW.md#what-lean-contributes) records the contribution of proofs
to individual bug discoveries.

## Writer obligations

All rows here connect to [ProtocolLegalCommit](DeltaProtocol/Legality.lean), rather than being
unattached predicates. [Validation.lean](DeltaProtocol/Validation.lean) proves
`Commit.checks_iff_legal`, `applyLegalCommit_sound`, and `applyLegalCommit_complete` for that modeled
relation. `replayLegalFrom_sound` connects executable histories to its inductive history relation.
These are decision-procedure proofs for the selected obligations, not complete Delta legality.

| Protocol clause | Definition and useful proof | Executable evidence | Limit |
| --- | --- | --- | --- |
| [Table features](protocol/PROTOCOL.md#table-features-for-new-and-existing-tables): supported versions/features, writer also reads | `ClientCapabilities.canRead`, `canWrite`, `Protocol.validFeatureDeclarations`; legal commit `readsBefore`/`writesAfter` | Capability and declaration examples; finite missing-feature/client cases | Complete version dependencies and inherited historical feature-use analysis remain open. |
| [Supported features](protocol/PROTOCOL.md#supported-features), [protocol evolution](protocol/PROTOCOL.md#protocol-evolution): retain explicit features and increase versions | `protocolTransitionAllowed`, legal commit `transition` | Finite feature-removal and version-decrease cases | Only the named Type Widening removal exception is modeled. |
| [Type Widening writer requirements](protocol/PROTOCOL.md#writer-requirements-for-type-widening): removal prerequisites | `protocolTransitionAllowed`: absent enablement property and no type-change metadata | All four presence combinations in `curated_cases`; Lean examples | Schema traversal and actual type-change rules are not modeled. |
| [Append-only](protocol/PROTOCOL.md#append-only-tables): active property prohibits data-changing removals | `Protocol.appendOnlyActive`, `appendOnlyAllows`; `ProtocolLegalCommit.append_only_forbids_remove` | Finite append-only histories, rearrangements and property clearing; Lean negative example | Logical contents and flag interpretation are supplied. |
| [Add/Remove](protocol/PROTOCOL.md#add-file-and-remove-file): false-marked actions only rearrange data or add statistics within an atomic version | `Commit.DataUnchanged`; `ProtocolLegalCommit.preserves_rows`; `ProtocolLegalHistory.preserves_rows` by induction | [Rearrangement.lean](DeltaProtocolTests/Rearrangement.lean); four row profiles over refresh, compaction, DV and mixed-flag commits | Net reconciliation is compared as a row multiset. Rust comparisons observe files/metadata, not these physical rows. |
| [CHECK constraints](protocol/PROTOCOL.md#check-constraints): validate existing rows when adding checks; every new row returns TRUE | `RowsSatisfy`, legal commit `existingChecks`/`addedRows`; `checks_hold` via retained/new file origins; `ProtocolLegalHistory.preserves_checks` by induction | FALSE/NULL/positive/nonnegative finite cases; constraint creation even when old invalid rows are removed; failure retains prior rows/version | No SQL parser, schema-name/type validation, or real Rust transaction rejection. |
| [Column invariants](protocol/PROTOCOL.md#column-invariants): newly added rows reject FALSE and NULL | Legal commit `metadataSupported`/`insertedRows`; `checkRows_iff` | Same finite evaluation vocabulary, empty/nonempty and nullable rows | Inserted-row meanings are explicit; refresh, compaction and DV-only deletion do not inherently insert rows. Faithful write provenance and arbitrary SQL remain explicit; CHECK still covers all live rows. |
| [Domain writer rules](protocol/PROTOCOL.md#writer-requirements-for-domain-metadata): feature, system authority, conflicting domains | `domainWriteAllowed`, `domainWriteConflict`; legal commit `domainFeature`/`domainAuthority` | User/system domains, understood/unknown authority, removals and missing support | Actual catalog authorization and concurrent conflict-validation traces remain open. |

The finite adapter [Conformance/Legality.lean](Conformance/Legality.lean) requires explicit metadata,
logical-file and per-commit inserted-row meanings. File meanings depend on `(path,DV)`, not an Add payload, so a stats refresh
cannot invent different contents for the same logical file. Missing or duplicate meanings, unknown
constraints, and missing `dataChange` are input errors. `test_legality.py` checks these boundaries
and deliberately corrupts acceptance and row multiplicities to test disagreement detection.

## Column writer obligations

[ColumnLegalCommit](DeltaProtocol/ColumnWrites.lean) augments the base legal-commit relation.
[ColumnValidation.lean](DeltaProtocol/ColumnValidation.lean) proves the additional executable
checks equivalent to this relation given base legality. SQL results, actual written rows, default
requests, column-addition intent, identity proposals, and live column projections are explicit
semantic inputs. Their faithful interpretation remains a refinement obligation.

| Protocol clause | Definition and useful proof | Executable evidence | Limit |
| --- | --- | --- | --- |
| [Generated columns](protocol/PROTOCOL.md#generated-columns): every data write satisfies NULL-safe equality | `GenerationRule.accepts`, `generated_null_safe`, `ColumnLegalCommit.generated_matches` | Nullable scalar cells, finite expression results, and rewrites versus metadata-only refreshes in `test_columns.py` | Arbitrary SQL, schema/type restrictions and complete write-row provenance remain open. Actual rewrites count even when `dataChange=false`. |
| [Defaults](protocol/PROTOCOL.md#default-columns): omitted/DEFAULT expressions, explicit NULL, add-column restriction, variant NULL | `resolveDefault`, `resolveDefault_preserves_explicit`, `DefaultAssignment.valid`; legal commit `newColumns`/`variantDefaults` | All finite request/evaluated/written combinations; add-column and variant controls | Complete affected-cell coverage and SQL/type decoding are supplied meanings. Read semantics do not apply defaults. |
| [Identity](protocol/PROTOCOL.md#identity-columns): immutable attributes, long arithmetic, sequence, freshness, atomic directional watermark | `generateIdentityBatch`; `generated_values_unique`, `generated_values_well_formed`, `generated_values_bounded`, `generated_threshold_bounded`, `generated_watermark_origin` by induction; `ColumnLegalCommit.identity_values_unique`/`identity_values_fresh` | Positive/negative/zero steps, gaps, arbitrary batch order, duplicates, prior values, overflow and wrong watermarks; independent finite oracle | Detailed generation checks model explicit insertion disabled. Explicit-enabled mode checks immutable attributes and long bounds. Live column projections and identity names require faithful schema/row interpretation. |

`generated_values_fresh` additionally derives freshness from an old watermark bounding previous
values, without a membership premise about the new batch. The connected checker also checks
absence from the interpreted live column directly, so it does not assume that old bound.
Together, final bounds and watermark origin characterize a directional extremum rather than an
arbitrarily inflated watermark. These are laws over arbitrary batch lengths; the finite tests
provide separate evidence for the executable interpretation.

[Conformance/Columns.lean](Conformance/Columns.lean) supplies optional `legality.columnWrites`.
It requires meanings for every metadata action and commit, including explicit empty write lists,
and names each current identity column exactly once. [column_space.py](column_space.py) uses a
set/arithmetical Python oracle rather than the Lean recursive generator. These comparisons do
not exercise Rust write validation. [The report](diagnostics/column-writes.md) records the bounds.

## Stored representations and loading

| Protocol clause | Definition and useful proof | Executable evidence | Limit |
| --- | --- | --- | --- |
| [Log compactions](protocol/PROTOCOL.md#log-compaction-files): latest actions for an exact range, including suppression | `CompactedRange.validForHistory`; `PlanWitness.preserves_reconcile`; `replayPlans_iff` | Independent interval-graph search: 4,096 inventories and 28,672 queries, including whole-range paths without all raw commits | Supported Kernel disables consumption. Optional reconstructibility does not validate missing required raw history. Physical discovery remains open. |
| [Checkpoint specs](protocol/PROTOCOL.md#checkpoint-specs): V1/V2 layout and all-inline/all-sidecar file actions | `Checkpoint.validLayout`, `StoredCheckpoint.complete`/`usable` | V1 classic/multipart and V2 inline/sidecar independent fixtures; malformed layouts | Physical codecs, every schema variant, sidecar corruption and all naming forms are not proved. |
| [Checkpoint contents](protocol/PROTOCOL.md#checkpoints-1): reconciled state plus tail | `StoredCheckpoint.validForHistory`; `checkpoint_then_tail`; `RootWitness`, `ReconstructionWitness.matches_legal_history` | Independent checkpoint contents and forced reconstruction after cleanup | Untimed witness retains all tombstones. The time-aware witness below allows expiry. |
| [Version checksums](protocol/PROTOCOL.md#version-checksum-file-schema): reconciled metrics, optional collections and histograms | `VersionChecksum.validForHistory`; `field_sound`; `histogramBins_append`, `histogramBins_conserve` | Independent field/bin combinations and fault tests; actual emitted CRC validation; full/incremental read campaigns | A supplied collection proves only its namespace. Actual DV contents, long bounds and physical publication ordering remain open. |
| [Delta table specification](protocol/PROTOCOL.md#delta-table-specification): reconstruct target from available history | `loadPaths`, `loadTail`; `loadTail_replays_available`, `loadTail_cannot_skip_gap`, `checkpoint_load_sound` | All commit masks over three versions, competing complete/incomplete checkpoints, no-op/chained/branched updates | No mandated cache, hint, or preferred root policy; CRC/hints cannot authorize a history gap. |
| [Metadata cleanup](protocol/PROTOCOL.md#metadata-cleanup): retain cutoff checkpoint's JSON and newer history | `retainLogVersion`, `retainCompactedRange`; `cleanup_retains_cutoff_commit` | Independent cleanup inventories, missing-anchor controls | Invalid producer storage may allow rejection or correct reconstruction; no invented mandatory error. |
| [Add/Remove](protocol/PROTOCOL.md#add-file-and-remove-file): tombstone expiry; active data stays live | `tombstoneExpired`, `retainedAction`, `vacuumEligible`; `tombstone_retained_at_boundary`, `vacuum_protects_live_path` | Lean boundary and shared-path/DV examples | Known data paths only. Physical deletion, orphan discovery, DV-blob liveness and crash-safe cleanup are open. |
| [Catalog reads](protocol/PROTOCOL.md#reading-catalog-managed-tables), [publication](protocol/PROTOCOL.md#publishing-commits): ratified authority and identical published copies | `CatalogView`; `catalog_reference_has_precedence`, `retained_ratification_survives_publication`, `catalog_publication_preserves_replay` | Catalog bounds, staged-tail and migration reader campaigns | Server/RPC concurrency is not proved. Upgrade/downgrade orchestration also uses the maintainer-supplied UC contract. |

## Transaction storage contracts

| Protocol clause | Definition and useful proof | Executable evidence | Limit |
| --- | --- | --- | --- |
| [Overview](protocol/PROTOCOL.md#overview): fixed historical snapshots and isolated observations | `readAt`, `Noninterfering`; `historical_read_isolation`, `transactions_preserve_reads` | Lean examples and Rust historical/incremental observations | Abstract read footprint, not a full serializable stale-read validator or predicate analyzer. |
| [New log entries](protocol/PROTOCOL.md#creation-of-new-log-entries): atomic version publication and no overwrite | `publish`; `publication_is_atomic`, `concurrent_version_has_one_winner` | Lean publication/rejection examples | Atomic storage publication is an explicit service contract; no concurrent Rust write test. |
| [Overview](protocol/PROTOCOL.md#overview): data available before publication, acknowledged data survives failures | `TransactionStorage`, `StorageStep`, `StorageExecution`; `committed_data_survives`, `acknowledged_publication_survives`, `recovery_preserves_consistency` | Universal induction over staging/persistence/publication/acknowledgment/crash traces; concrete recovery examples | Assumes persisted immutable content and prefix recovery. Does not promise indefinite time travel after retention deletion. |

Public Delta error identity is independently pinned and checked by `check_error_catalog.py`.
Modeled structural and writer rejection categories are **not** claimed to be mandatory public
Delta error codes. Catalog-backed conditions preserve code, SQLSTATE, and named parameters where
modeled; arbitrary implementation error messages are not protocol requirements.

`CheckpointProjection.lean` additionally proves `ActionProjection.latest` and
`StoredCheckpoint.projected_with_tail`: dropping permitted payload details preserves projected
observations through arbitrary subsequent actions. The codec checks the protocol's omission of
Remove statistics/tags independently of this proof. Physical V1 producer validation found a
[counterexample](diagnostics/public-writes.md#v1-checkpoints-preserve-remove-statistics); corrected
omission is accepted, while altered tombstone timestamps and non-null checkpoint details fail.
[Retention.lean](DeltaProtocol/Retention.lean) checks which checkpoint records are required at
the production clock. Its tail and load theorems preserve the records required at a later clock
under the same interval, and its cleanup theorem preserves the cutoff entry and later replay.
The [retention campaign](retention_space.py) submits observed Rust snapshots after cleanup to the
time-aware checker. Statistics encoding and physical VACUUM remain separate obligations.

[ChangeData.lean](DeltaProtocol/ChangeData.lean) models the
[Add CDC File reader requirements](protocol/PROTOCOL.md#reader-requirements-for-addcdcfile).
Its per-version source and timestamp
rules compose across arbitrary adjacent intervals. The [change data campaign](change_data_space.py)
checks actual rows against the proved multiset contract. It supplies the file contents independently.

Run summaries and precise bounds belong in [diagnostics](diagnostics/README.md), alongside the
revision tested. A passing aggregate count cannot close any limit in this checklist.
