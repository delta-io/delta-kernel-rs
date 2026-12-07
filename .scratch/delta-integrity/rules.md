# Level 1 and 2 integrity rules

An inspection checks a selected commit and resulting state. Prior versions provide comparison
state without receiving a full historical rule pass. The original JSON values establish field
presence, types, and source locations before reconciliation.

The [pinned protocol][protocol] is the baseline for established requirements. Derived consistency
checks are identified below. DBR compatibility evidence is not established: exceptions require
a reproducer or source/test reference and an explicitly recorded decision.

[protocol]:
  https://github.com/delta-io/delta/blob/72b84d0d0ee4ff22ec9b05dcd33752de9b71adc9/PROTOCOL.md

## Acquisition and representation

| Rule family | Contract |
| --- | --- |
| `LOG.ROOT` | Directory URL with a trailing slash, without query or fragment. |
| `LOG.EXECUTOR` | Storage-backed inspection requires the Engine's declarative plan executor. |
| `LOG.READ` | Listing and raw-byte reads preserve acquisition failures. |
| `LOG.HISTORY` | One source per version; retained JSON history through the selected version. |
| `LOG.BASELINE` | Preceding action keys and file replacements support unambiguous reconstruction. |
| `LOG.ARTIFACT` | Visible checkpoint/hint/checksum/compaction evidence awaits dedicated validation. |
| `LOG.JSON` | Parse original JSON without primitive coercion; locate malformed input. |
| `LOG.DUPLICATE_KEY` | Duplicate object keys are incomplete pending compatibility evidence. |
| `LOG.ACTION` | Known action payloads are non-null objects; entries identify one known action. |

Missing executors and genuine syntax/decoding/acquisition failures cannot be waived. Historical
decoding and syntax failures are inspection errors, while selected malformed JSON is a violation. Ambiguity and
explicit parser limits are coverage gaps.

Unknown actions/fields that do not advertise required feature semantics are forward-compatible
extensions. Unknown protocol features and unfamiliar reserved configuration/domains require
explicit semantic coverage. Embedded JSON in schemas, statistics, and known domains must receive
the same evidence-preserving checks as outer actions.

## Level 1

Implementation entry point: [metadata checks](../../integrity/src/metadata/mod.rs).

- Required protocol and metadata actions must be reconstructible. Required fields carry their
  declared value kinds; missing and explicit null required values are invalid.
- Protocol versions and feature-array presence agree. Feature names are unique; reader/writer
  feature placement and relationships follow each feature's contract, including legacy protocols.
- Distinguish supported, enabled, suspended, and used features. A supported but inactive feature
  is valid. Dependency checks do not inherit Kernel's operation-support restrictions.
- Validate raw metadata fields, schema serialization, nested field names/types/nullability,
  partition references, and column-mapping annotations. File schemas are a higher inspection level.
- Validate known property value syntax and its owning feature's contract. Preserve arbitrary
  user properties; do not classify unknown reserved names as definite corruption.
- Reconcile domain tombstones, reject duplicate domain updates in a commit, and apply individual
  system-domain contracts. User-domain configurations remain opaque strings.
- Validate supported constraint/default/generated expression forms against the schema. Spark SQL
  forms without established semantics remain incomplete, rather than being rejected as corrupt.
- Check established metadata transition requirements using preceding state. Feature removal and
  table replacement cannot be rejected through an invented blanket monotonicity rule.

## Level 2

Implementation entry point: [content checks](../../integrity/src/content/mod.rs).

- Validate required and optional add/remove/CDC/transaction values and nested map entries.
  Required nullability is a log contract, independent of executor schema-nullability enforcement.
- A commit has at most one add and one remove per path. An add/remove pair with the same logical
  identity is forbidden; a different-DV replacement pair is permitted. An active path changing DV
  must remove its previous identity. CDC paths have no invented uniqueness restriction.
- All add/remove actions in a commit agree on `dataChange`. Feature and operation rules can
  further constrain the flag. Its truth about row preservation requires row evidence.
- Metadata re-adds may replace statistics, tags, and other established metadata. Compare
  immutable physical-file attributes where their contract is established; apply explicit
  row-tracking preservation/backfill requirements. Logical creation time is not automatically
  object-store last-modified time.
- Validate deletion-vector descriptor fields and physical record-count/cardinality consistency.
  Actual DV bytes and membership require higher-level inspection.
- Validate partition values under the applicable physical names and types. Do not assume logical
  names equal physical names or reject permitted null partition encodings.
- Retain prior adds and their statistics schema even after removal. Restores preserve established
  defaults, and inherited statistics use their emission schema across type widening or drops.
- Statistics JSON must have valid structure and applicable leaf types. Physical `numRecords`
  and counts are nonnegative integers. DV cardinality cannot exceed physical records.
- Tight null counts are bounded by live records; wide counts are not bounded by live records.
  Intermediate wide null counts convey no information about valid rows. Compare ordered bounds
  only for supported types and meaningful non-null populations, respecting truncation.
- Validate row-tracking defaults, preserved values, fresh ranges, and high-water metadata where
  the log provides evidence. Row materialization correctness requires row inspection.
- Interpret recognized operations and parameters from `commitInfo` and compare their claims
  against actions. Unknown operation semantics are incomplete. Provenance is otherwise optional
  unless a feature or writer expectation requires it. Enforce ICT and catalog-specific requirements.
- Transaction IDs are unique per application within a commit. Application-defined transaction
  versions need not increase. No blanket positive epoch-timestamp requirement is established.

## Writer expectations

Tests can additionally require commit provenance, statistics for each selected add, and positive
file timestamps. These requirements do not redefine general table validity and cannot override
feature-mandated requirements. Operation intent always comes from `commitInfo` and its parameters.

## Completion and remaining evidence

`checked` records reached rule families; it is not a claim that every Delta feature is understood.
Incomplete findings identify applicable checks that lack evidence or implemented semantics.
Higher-level file/row checks are outside levels 1 and 2, rather than incomplete level 2 predicates.
Only incomplete findings can be waived by rule ID with a nonempty reason; definite violations and
inspection errors remain failures. Every waived finding and its reason remains available.

Checkpoint-only reconstruction, catalog discovery, advanced feature semantics, and unsupported
SQL/statistics comparisons must be reported explicitly when needed. The DBR fixture baseline is
open. The implementation's precise coverage is exercised by its regression tests; this catalog
defines the intended rule families and must not be used as an implemented-feature certification.
