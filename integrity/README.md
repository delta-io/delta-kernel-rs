# Delta integrity

`delta_integrity` inspects original Delta logs without requiring successful Kernel snapshot
construction. Its read-only local CLI requires a selected version. Earlier commits supply
prerequisite witnesses; they are not additional inspection targets. Latest-version selection and
full-history auditing are not implemented.

The `lint` API and CLI check protocol versions and feature declarations, metadata
fields, schema serialization and column mapping, supported expressions, properties, system domains,
transactions, and feature-specific transitions. Every check uses the protocol and metadata governing
the whole selected commit, including updates after the action being checked. Transitions use
distinct preceding state. Missing history differs from version-zero bootstrap; a complete local
replacement can restore current facts while historical evidence remains unavailable.

Original JSON first passes a lossless source check, followed by the standard Arrow JSON reader.
The shared Arrow pass checks declared types, required fields and nested nullability against Kernel's
action schemas. Semantic lints read prepared typed fields and canonical Kernel schemas. Preparation
advances historical metadata state once; a lint receives only the current commit and its qualified
historical witnesses. Metadata and artifact consumers share prepared action cells. Parsing and
source qualification remain outside semantic rule bodies.

Shared log syntax runs with either checking group. `LOG.JSON` checks JSON syntax, `LOG.ACTION`
checks envelopes and known payload shapes, and `LOG.DUPLICATE_KEY` reports each ambiguous decoded
object key without choosing a last value. Duplicate reader or writer feature names contradict
`metadata.protocol.features` independently of protocol-version certainty. `LOG.UNKNOWN_FIELD`
reports unexpected fields in structurally specified actions as advice with fixed Warning severity.
It recognizes feature-conditional fields and leaves arbitrary `commitInfo` client metadata, tag,
partition-value, configuration, and user-domain keys open. Unknown action names retain a semantic
gap.
`log.commitInfo.presence` separately recommends optional provenance, also a fixed Warning.

Malformed fields and independent findings remain visible when other facts are ambiguous. Coverage
records individual original occurrences and literal paths, including boundaries into decoded schema
and domain JSON. Each blocked obligation retains its own diagnostic and coverage. Original
duplicate occurrences, source bytes and evidence versions remain in the owned report.

Local inspection also reads checkpoint roots, multipart components, referenced V2 sidecars,
version CRCs and `_last_checkpoint`. Checkpoint state comparisons use independently replayed
original commits at the checkpoint's version. They check retained protocol, metadata, live files,
domains and application transactions, including omitted required entries. Transaction and tombstone
retention checks preserve uncertainty about unavailable materialization cutoffs. A later selected
commit does not change the state expected in an older artifact.

Original checkpoint containers and action structure are checked before reconciliation. V2 file
actions may be entirely inline or entirely in sidecars; mixed layouts are invalid. CRC counts,
histograms and supplied collections are compared with shared replay facts. Hint claims refer to
the exact checkpoint instance they name. Optional CRC omissions are recommendations with fixed
Warning severity; present malformed or contradictory claims are checked separately. Missing history
limits dependent comparisons while independent source and structure checks continue.
Directory inspection also recommends a CRC for the selected version when it can establish that
the file is absent. In-memory commit input has no directory evidence and cannot establish that
absence. Warning promotion applies to this advice just as it does to optional CRC fields.

Minor log-compaction checks validate action structure and reconciled effects over the actual
inclusive range. Missing original range evidence limits dependent comparisons; compaction does not
establish original commit boundaries.

Unsupported SQL/coercions, exact numeric assignment semantics beyond matching direct columns,
unresolved preview contracts, catalog semantics, unknown reserved properties/domains and unsupported
artifact contracts retain explicit gaps. AMT is excluded. No DBR release is verified. Supplied
sidecar schema tags retain specific gaps where their semantics are not implemented. Content
selection checks command-qualified action relationships, CDF eligibility and an optional
`commitInfo.dataChange` claim against the OR of the same commit's add/remove flags; CDC actions do
not contribute to that summary. Prepared statistics and partition values are checked against
compatible checkpoint and CRC representations, using historical emission associations and the
applicable mapping. Unknown associations, scalar precision and writer timezones retain gaps. Known
clustering requirements check file and per-column statistics over resulting live files. Broader
feature-required statistics presence remains explicitly unimplemented under
`content.stats.required`; the available count and bound checks do not certify those requirements.
Other unsupported content obligations remain gaps. Metadata-only selection makes no content or
physical-file claims. The authoritative inventory is `lint::inventory`. The public configuration is
exactly:

```rust
use delta_integrity::lint::Config;
let config = Config { metadata: true, content: false, warnings_as_errors: true };
```

These are the defaults. Each registry lint has a fixed Warning or Error severity and a separate
protocol, consistency or recommendation basis. Warnings are promoted to effective errors by default;
disabling promotion leaves their basis unchanged. Individual lints and group severities cannot be
changed. The CLI has no configuration file or per-lint overrides.

```sh
cargo run -p delta_integrity --bin delta-integrity -- ./table --version 0 --format json
cargo run -p delta_integrity --bin delta-integrity -- ./table --version 0 --no-warnings-as-errors
```

`--metadata` / `--no-metadata` and `--content` / `--no-content` select whole checking groups.
Shared Log checks run when either is selected. `--warnings-as-errors` /
`--no-warnings-as-errors` controls promotion. Disabling both groups performs no I/O or Engine
lookup, retains every exclusion, and leaves the requested target unresolved. That successful
zero-check result makes no table-integrity claim.

With content enabled, local and storage-backed inspection reads referenced live and retained-remove
data files and external DV objects for availability, lengths and Parquet footer metadata. It checks
supported physical schemas, field IDs and row-group counts without decoding data rows. Portable
DV payloads are decoded to check framing, checksums, cardinality and row-index bounds against
qualified footer counts. Objects and shared DV ranges are read and decoded once per inspection,
retaining each reference witness. Whole buffers are released after checking; reports own original
footer and DV fragments at actual offsets.
Missing historical or tombstone objects are recommendations, including legal VACUUM cases. A
matching log head alone does not prove object generation or a definite current-live contradiction.
Storage mtimes alone do not establish logical creation time. Default metadata-only I/O is unchanged.

Local paths and `file:` directory URLs are accepted. Both renderers write the same owned report to
stdout; command errors go to stderr. Exit codes are 0 for success, 1 for effective error
diagnostics,
and 2 for command, acquisition or output failures. Operational failures retain partial reports.
JSON schema version 2 contains the three-field `config`; resolved policy records and configured lint
levels are absent. Text remains the default. Success and complete coverage are separate properties;
unsupported Error checks still fail when warning promotion is disabled. These checks do not
certify data pages, row values, unsupported DV formats or DBR compatibility. Checkpoint
Parquet files are inspected independently, including present page checksums through parquet-rs.

Rust callers use the same configuration directly:

```rust,no_run
use delta_integrity::lint::{self, Config};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::default();
    let report = lint::inspect_local("./table", 0, &config)?;
    println!("{}", report.to_json()?);
    Ok(())
}
```

For original in-memory JSON evidence use `lint::inspect_commits`. `lint::inspect_table` accepts a
`delta_kernel::engine::plans::PlanBasedEngine`; wrap a custom `PlanExecutor` with
`PlanBasedEngine::new(None, executor)`. Acquisition submits listing and original-byte read
operations directly to that executor. Operational failures retain a finalized owned report through
`InspectionFailure::partial_report`. Public rustdoc is authoritative for these API contracts.

`lint::inspect_arrow` accepts all Arrow batches for one commit. `lint::inspect_plan` executes a
declarative action plan through a `PlanBasedEngine` and converts every output batch through typed
visitors. Both use the same structural, metadata and commit-checking backend. Native inputs have
logical batch/row locations; original-JSON checks remain blocked. Native and raw inputs have no
object-I/O evidence and retain applicable physical-check gaps. Preceding table state is unavailable
for versions after zero through these single-commit entry points. Unsupported faithful conversions
produce coverage gaps; executor, stream or getter failures retain a partial report with exit 2.

The development spec and rule catalog live in
[`.scratch/delta-integrity/`](../.scratch/delta-integrity/spec.md).

Building requires the `protoc` tool used by Kernel's declarative-plan feature. The optional
`delta_kernel/vendored-protoc` dependency feature supplies it when a system toolchain is
unavailable.

```sh
cargo test -p delta_integrity
cargo clippy -p delta_integrity --tests -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc -p delta_integrity --no-deps
```
