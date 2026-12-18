# Conformance gaps and completion criteria

The current implementation provides partial conformance evidence. It does not cover every Delta
table state or snapshot-loading state, and it does not prove the Rust implementation refines the
Lean specification. Passing the harness is not a complete conformance certification.

The separate [Aeneas experiment](aeneas/README.md) proves contracts about selected extracted Rust
components. Those results depend on explicit library models and caller preconditions. Decoding,
complete input delivery, replay scheduling, and caller composition remain unproved; a passing
component proof does not certify a full snapshot operation or close the gaps below.

The normative reference is the pinned [Delta protocol](protocol/PROTOCOL.md). A client's supported
capabilities must be supplied explicitly when testing compatibility; its implementation must not
define the specification. Public catalog errors and protocol rejection requirements are distinct.

## Trust boundary

The current approach is being extended experimentally. `Loading.lean` enumerates permitted replay
roots and checks complete commit tails; it does not implement a preferred discovery or caching
algorithm. The opt-in `--storage-only` matrix has passed an end-to-end run with independently
materialized checkpoints and checksums. Machine-checking a theorem does not establish that its
definitions faithfully interpret the prose protocol; two agent-written implementations may share
an interpretation error.

Keep the semantic core small, with reusable equivalence proofs and local checking of artifact and
replay witnesses against that core. Discovery, caching, fallback, and storage scheduling remain
implementation choices whenever the protocol permits them. Independently produced artifacts and
human review of clause-to-definition mappings remain necessary. Checking tested executions is
bounded conformance evidence, not a universal refinement proof of Rust.

`Legality.lean` now connects selected writer obligations to atomic commits and legal histories.
Its CHECK-preservation proof derives validity from retained/new Add origins and induction over
commits. Its metadata, logical-row, and SQL interpretations remain explicit inputs. The optional
JSON legality mode now invokes a checker proved equivalent to this modeled relation; default
replay remains structural. `Artifacts.lean` checks decoded checkpoint, CRC,
and compacted-range contents and proves composition of root/tail witnesses against legal replay.
The harness invokes those content validators. Witnesses assume an independent authoritative
history; they do not establish publication order, ratification, or discovery/availability.

The [bounded search](diagnostics/state-space.md) now enumerates short enabled histories, two-file
DV replacements, catalog schedules, and maintenance arrival. It found a CRC refresh overcount
and independently rejected incorrect emitted CRCs using the existing Lean checksum validator.
This adds a specific writer conformance check; transaction publication/crash traces remain open.

The [public-write campaign](diagnostics/public-writes.md) now checks actual Parquet rows, emitted
logs, checkpoint Parquet and CRC JSON, expected append-only rejections and historical/cold/
incremental reads. It found non-null Remove statistics in produced V1 checkpoints. This is an
artifact-shape discrepancy, with passing row/state controls. Histograms and optional DV metrics
are now validated from reconciled decoded inputs, with independent numeric/fault tests.

The [upstream compaction campaign](diagnostics/log-compaction-upstream.md) exercises supported
reads, `compact_log` production/recompaction, and ordinary transactions starting from reloaded
compacted history. It checks actual range bytes, JSON read requests, physical nullable-long rows,
CRC output, and V1/V2 checkpoint output. A key-preserving projected-range theorem covers every
prior map while explicitly excluding atomic-version `dataChange` flags from the range-state
certificate. The strict range checker remains unchanged. The old disabled writer findings are
historical; its targeted resurrection cases pass through the newer supported writer.

Physical reads now have a declarative occurrence contract in `ReadRows.lean`. The core proves
read uniqueness, preservation of duplicate counts, equivalent-snapshot transfer, and correctness
under arbitrary disjoint partitions by induction. A separate finite checker has soundness and
completeness proofs against that contract. The physical adapter proves its inventory enumerates
exactly the core visible domain; the harness supplies actual Rust outputs and untrusted occurrence
certificates. Independent Parquet/DV fixtures exercise NULLs, duplicates, DV replacement, disabled
DV creation, and logical column renames. Faithful JSON, Parquet, and DV interpretation remain
explicit boundaries; this is proof of checked output obligations, not universal Rust refinement.

`Snapshot.lean` now gives an independent declarative snapshot contract. It quantifies over the
latest retained reference at every key, proves uniqueness up to permutation, composes certified
roots and arbitrary tails, and derives equal full/incremental file totals. A separate finite
checker is proved equivalent to that contract. Successful Rust snapshots in the conformance
campaigns pass this checker directly. Physical certificates must carry an accepted actual snapshot;
the composed theorem derives correct reads of the authoritative history. This closes the previous
gap between checking rows against a generated canonical state and checking the actual observed
snapshot. The selected payload projection, retention, codecs and physical meanings remain explicit
assumptions. See the [bounded campaign evidence](diagnostics/snapshot-certification.md).

The [atomic-history campaign](diagnostics/commit-ranges.md) adds `CommitRange` observations and a
separate `HistoryResult` relation. An inductive proof transfers replay from every prior state;
per-version flags and provenance must be preserved. Endpoints, iteration direction, and a
snapshot handle's retained segment remain client-adapter concerns. CDF rows, incremental-scan
semantics, and staged catalog history remain outside this campaign.

The retention campaign connects the checkpoint's production clock to later projected snapshots.
It checks original and compacted replay tails, the retained anchor, and later removal of a
previously expired file key. The change data campaign supplies original per-version CDC references
and compares actual Rust change rows with the Lean contract, including duplicate counts and
both timestamp sources. See the [protocol boundaries and test results](diagnostics/retention-cdf.md).

## The comparison we need

For a protocol-valid history, a permitted stored representation of that history, an admissible
target version, client capabilities, and an optional existing snapshot, loading must produce the
specified snapshot observations. A rejected load must have a protocol-grounded reason. Optional
acceleration artifacts may permit several strategies; tests must accept every protocol-permitted
outcome rather than impose one client's selection algorithm.

The comparison fixes the logical history and varies stored representations. Lean's JSON entry
point checks decoded checkpoint and checksum fixtures against that history, then enumerates
creation/checkpoint roots with contiguous retained tails. It predicts sufficient history or
required rejection for the modeled inventories. Checksums and hints remain optional accelerators,
not independent sources of authoritative history. Missing checkpoint-anchor JSON violates the
producer's cleanup contract: those cases permit either a typed rejection or the correct projected
snapshot rather than imposing a client response on invalid storage. Whole compacted ranges are
now enumerated in every exact available partition, with soundness/completeness and content proofs.
They can demonstrate optional reconstruction without validating deletion of required raw history.
Physical codec proofs and arbitrary artifact corruption remain open. The small catalog authority layer
combines immutable ratified references with published commits and enforces the catalog's bound;
it does not implement catalog discovery, transport, or server state.

## Area-level audit

This audit identifies gaps by protocol area. The [clause-to-evidence checklist](REQUIREMENTS.md) covers the declared modeled subset.
The [source inventory](PROTOCOL_INVENTORY.md) now indexes every nonblank protocol line, including
schema rows and prose without MUST. Selected annotations bind source digests to evidence and
remaining work. Decomposing and reviewing every independent semantic obligation remains open;
source coverage is not semantic completeness.

| Area | Current evidence | Open conformance work |
| --- | --- | --- |
| Logical reconciliation | Universal Lean laws, a connected legality relation, bounded Rust reads and selected real public writes/rejections. | Complete action fields, compatibility, unknown actions, wire bounds, and broader legal/illegal classification. Rejection for arbitrary finite SQL/column meanings is not exercised through Rust writes. |
| Atomic commit history | Inductive entry-fidelity, replay, prefix/resume and composition laws; a proved finite checker; [bounded raw CommitRange observations](diagnostics/commit-ranges.md) across compactions, checkpoint/CRC roots and timestamp enablement. Client handle limits stay outside core Lean. | Raw CommitRange CDC action decoding, incremental-scan output, catalog-ratified staged tails, wider action fields, and client/storage faults. |
| Declarative metadata plans | [Bounded live-file comparisons](diagnostics/declarative-plans.md) through the test-only sync executor, paired imperative controls, and independent Lean states. Plans are absent from core Lean. | Native connector execution, arbitrary relational operators, protobuf transport, output options, schema/partition variants, and a no-false-negative predicate-pruning oracle. Declarative commits are unimplemented at the tested revision. |
| Snapshot targets | Evolving-log timelines retain real snapshot objects, cover every base/target pair over nine versions, branch/chained updates, latest/historical/no-op reads, and cleanup. | The [cached-handle cleanup diagnostic](diagnostics/README.md), missing/empty tables, retention expiry, timestamp resolution, and table identity changes. |
| Commit discovery | Filesystem histories, leading/interior gaps with checkpoint controls, and cached staged ratified tails. | Paginated listings, wider gaps around alternate roots, discovery races, and inline catalog commits. |
| V1 checkpoints | Independent classic/complete/incomplete multipart files, competing older-complete/newer-incomplete candidates, and prefix cleanup. | Spark-hash partition fidelity, multipart feature compatibility, schema variants, missing optional columns, and broader competing-candidate combinations. The interaction campaign excludes multipart fixtures. |
| V2 checkpoints | Independent UUID JSON/Parquet files with inline or sidecar file actions; forced reconstruction after cleanup; actual classic V2/sidecar production over compacted history. | Broader classic naming combinations, competing candidates, sidecar availability and corruption, metadata mismatches, and old/new feature transitions. |
| Checkpoint discovery | Missing/stale/future hints, competing checkpoints, and every commit-presence mask over a three-version history. Selection evidence is checked. | Malformed/unusable hints, wider histories and cleanup boundaries, listing faults, and concurrent publication. |
| Checkpoint contents | Decoded content/root witnesses, a key-preserving payload projection with tail composition, optional NULL normalization, and physical V1/V2 producer checks. The known Remove-statistics violation also reproduces in V2 sidecars. Independent Arrow fixtures cover selected raw/typed partition columns. | Parsed-only Add statistics, broader missing-column schemas, retention-policy changes, and full checkpoint schema rules. |
| Version checksums | Reconciled metrics/collections, supplied-field reconstruction, histogram conservation/batch-equivalence proofs, optional DV metrics and independent bin/fault tests. Existing full/incremental campaigns vary fields, roots and replay budgets; public writes add physical CRC producer checks. | Corruption/fallback behavior in Rust, actual DV-byte refinement, signed-long bounds, lifecycle ordering, combined partial-field witnesses and broader replay budgets. |
| Log compactions | Exact/projected range witnesses with arbitrary-prefix proofs, complete whole-range replay partitions, 4,096 independent inventories, and [supported reads/writes](diagnostics/log-compaction-upstream.md), including recompaction, post-compaction transactions, CRC/checkpoint roots, and distributed cleanup reads. The old disabled writer findings retain their revision. | Discovery races, storage failures, other connector executors, physical codec proofs, and broader schema/feature combinations. Consumption is optional; reconstructibility does not validate missing required raw history. |
| Retention and VACUUM | Lean expiry, live-path protection, time-aware checkpoint witnesses, and cutoff replay preservation. | Physical deletion, orphan discovery, DV blob liveness, transaction expiry, protected checkpoints, and reconstruction at retention boundaries. |
| Schema and file semantics | Selected payloads and logical DV identities; typed partitions, names, mapped renames, and compound predicates across roots. The predicate oracle permits conservative pruning. The [physical campaign](diagnostics/physical-rows.md) adds a declarative full-read contract, proved output checker, and independent portable DV bytes with NULL/duplicate row outputs. | Full statistics/partition serialization, nested schemas, arbitrary row types, absolute-path DVs, corruption, schema/data consistency, and general SQL semantics. Physical decoding and typed partition checks remain tested interpretations. |
| Protocol/table features | The legal-history relation connects capabilities, explicit feature preservation, the type-widening removal prerequisites, and selected inherited writer rules. | Complete version/feature dependencies, enablement/removal, historical legacy feature-use analysis, unsupported-feature rejection in Rust, and feature combinations. Explicit finite meanings enable JSON legality checking; ordinary replay remains structural. |
| Feature-specific semantics | Most features are retained as names or opaque metadata. | Column mapping, CDF writer obligations and broader reader cases, row tracking, timestampNtz, variants/shredding, type widening, clustering, timestamp-based time travel, Iceberg compatibility, and remaining pinned feature contracts. |
| Row/write obligations | Connected CHECK/invariant, append-only, domain and row-preservation laws; generated/default/identity finite semantics; selected public append/replace/delete/rearrangement writes with physical NULL/long rows and append-only rejection. | General physical schema/SQL and inserted-cell refinement, column identity, generated/default/identity Rust validation, and remaining explicit-enabled identity generation semantics. The separate column-law campaign still supplies explicit meanings. |
| Transactions and concurrency | Inductive read-frame, publication, recovery and durability laws under explicit storage contracts; ordinary public write/rejection traces, historical reads and immutable-byte checks. | Serializable stale/predicate reads, concurrent schedules, retries/idempotence, acknowledgment failures and storage fault injection. No concrete crash trace or durable-service refinement is established. |
| Catalog-managed tables | Protocol-derived authority/bound and publication-preservation laws; issue-driven staged-tail, publication-after-caching, bound, and checkpoint-eligibility cases. [Migration cases](diagnostics/ccv2-migrations.md) cover upgrade races, asynchronous ordinary publication, staged/published downgrades, and filesystem successors. See also [issue reproductions](diagnostics/github-issues.md). | Catalog server ratification/concurrency, inline commits, complete-hint round trips, cached unpublished downgrades, discovery, transport, and the remaining maintenance contracts. Reader comparisons omit tombstones. |
| Failures | A selected public catalog condition and a few semantic rejection fixtures. | Protocol-grounded expected outcomes for the remaining negative cases, catalog identity where specified, and acceptance of optional fallback behavior without inventing mandatory errors. |

## Implementation order

1. Extend the protocol-derived storage-load model beyond its current creation/checkpoint roots.
   The decoded artifact/reconstruction witnesses now prove composition of supplied CRC fields and
   exact compacted ranges. Connect them to available inventories without imposing a client's
   selection algorithm. Preserve inductive available-tail proofs. A cached metadata handle does
   not assert that the whole action map is retained; Rust queries still reconcile files from storage.
2. Extend independent Rust artifact materialization. Keep production checkpoint/CRC writer round
   trips as separate checks so a producer and consumer cannot hide the same defect.
3. Continue exercising the load-state dimensions systematically: checkpoint formats, naming,
   completeness, hints, CRC field sets and age, compaction ranges, cleanup, targets, bases, and
   batch boundaries.
   Record artifact availability and the paths actually exercised. A fixture's label alone is not
   evidence that its acceleration path ran.
4. Enumerate short histories exhaustively over a declared finite action alphabet and explicit
   bounds; supplement this with longer generated histories and targeted interaction cases.
   Report the bounds and covered state classes. A larger seed count alone does not close gaps.
5. The connected legal-history relation now has executable acceptance with soundness/completeness
   for its modeled obligations. Extend the finite semantic interpretation to independently justified
   physical metadata/row meanings, and compare Rust write/event traces as well as reads.

At each step, associate the relevant protocol requirements with Lean definitions, reusable
theorems, fixtures/generators, compared observations, and measured execution evidence. Distinguish
unmodeled requirements, specification-only proofs, differentially tested cases, and unsupported
client capabilities. No requirement should disappear into a passing aggregate run count.

Concrete tables and histories form an unbounded state space. Bounded exhaustive tests establish
equivalence within their stated bounds; generated tests add evidence beyond those bounds.
Universal Rust conformance would additionally require a sound refinement argument connecting the
Rust execution to the formal transition system. Universal theorems about Lean alone do not supply
that connection.
