# Kernel metrics

Kernel emits most metrics as `tracing` spans. A connector installs `ReportGeneratorLayer`
(`reporter.rs`), which turns each span carrying the `report` field into a `MetricEvent`
(`events.rs`) and hands it to the connector's `MetricsReporter`. Kernel does no aggregation.
Scan planning builds a report locally and emits its fields on completion for every outcome.

## Two mechanisms

The difference is *when a metric's values are known*:

- **Span-based** (`#[instrument]` on a function): values arrive over the function's life. Some at
  the start, some mid-call (`Span::current().record(...)`), the duration at the end.
- **Emit-based** (an `emit_*` helper): all values are known at once, so the helper fires a single
  `span!` carrying every field (including `duration_ns`) and drops it. Nothing arrives later.

`from_attrs` builds the event from a span's fields. It reads them with a `Visit` (the trait whose
`record_*` methods receive one field at a time). Emit events run one `Visit` over the whole struct;
span-based events reuse small per-field helpers like `MetricId::from_attrs`, each a `Visit` inside.

Scan planning records its completed report on a short `scan.plan_generation_completed` span.
The layer reconstructs the report through `from_attrs` and delivers it through normal `on_close`
handling. Scalar fields remain typed; column paths and complete checkpoint information use JSON
string fields. The planning duration is recorded explicitly and preserved at span close.

## Failure events

Operations with separate success and failure variants emit the success span, then fire `error`
on it (`#[instrument(err)]` does this on `Err`; an emit helper calls
`tracing::info!(error = ...)`). The layer sees `error` and flips the event via
`MetricEvent::into_failure`.

Snapshot-build failures receive elapsed time when the lifecycle span closes. Log-segment and
protocol/metadata failures preserve the operation duration passed to their emit helper; timing the
helper span itself would omit the failed work.

`CheckpointWriteOutcome::Written` carries completed-checkpoint contents in `CheckpointWriteStats`.
Both checkpoint events retain the attempt's processing and output metrics, including work performed
before an error or an `AlreadyExists` return. Both durations stop after checkpoint data writes and
verification, before hint publication. Recording `duration_ns` preserves that boundary when the
reporting span closes after the final API result is known. Calls that return before data completion
use span-close timing.

## Incremental checksum writes

`ChecksumWriteSuccess` carries two boolean flags for successfully written CRCs.
`incremental_with_retention` is true when the CRC was derived from a base CRC and
`delta.setTransactionRetentionDuration` is configured at the base or written version.
`incremental_with_retention_and_base_set_transactions` is true for the same writes
whose base has a complete transaction set, including an empty set. Both flags are false for
`AlreadyExists` and full reconstruction. Reporters can count true flags to calculate the fraction.
These flags are available in Rust metric events; the C FFI payload omits them.

Kernel retains the base's transaction-field presence and retention setting when precomputing CRCs
during snapshot loading or commit, so these writes contribute even when their resolution mode is
`Cached`.
Snapshot copies and Rust snapshot-hint round trips preserve that information. A connector-supplied
CRC with no derivation information does not establish an incremental write. The flags describe
configured retention and field presence, regardless of whether any entries have expired.

## Declarative checkpoint completion

`DeclarativeCheckpointWriteReport` reports every `write_declarative_checkpoint` attempt through
`DeclarativeCheckpointWriteCompleted`. Its typed outcome distinguishes planning, execution,
validation and existing-file failures from `CheckpointWritten { output, hint }`, which carries
validated counts and bytes even when hint handling fails. Hint handling is `Written`,
`SkippedNewer`, or `Failed`, each carrying its measurements. Early failures have neither validated
output nor hint handling. An existing file reported during hint handling remains a hint failure.
Original API errors are preserved.

The report retains `planning` measurements and top-level `execution_duration_ns`, including failed
execution or result decoding. Planning copies selected input sizes and the commit range from
`MetadataPlanningReport` and retains input-checkpoint lookup metrics in
`planning.input_checkpoint`. Input sizes describe planned replay files, not measured reads, and
exclude `_last_checkpoint` hint reads and writes. Numeric measurements default to zero, which may
also be an observed value. Commit versions and input-checkpoint discovery remain optional. Total
elapsed time includes hint handling and stops before report encoding and callback delivery.

Hint `serialized_size_bytes` means prepared JSON bytes, not confirmed bytes written; it is zero
before serialization succeeds or when the hint is skipped. Flat span labels and C fields derive
from the typed outcome. The private attribute decoder assembles the outcome after recording all
fields; unknown or inconsistent labels warn and produce `ValidationError` without validated output.
The completion emitter uses one span without a synthetic error event. Imperative checkpoint events
retain their existing data-completion timing and iterator counters. Declarative execution does not
expose those internal processing counters.

## Completion outcomes

`LastCheckpointReadCompleted` reports every `_last_checkpoint` read attempt with an outcome and
elapsed time through storage access, parsing, and validation. Its outcome describes the hint read,
not the enclosing snapshot build. `Success` means a parsed hint was retained; it does not guarantee
that the caller can use the checkpoint it names. See the type's rustdoc for outcome semantics.

The span records `outcome` explicitly. The error channel fills an unrecorded outcome with `Error`
without overwriting an explicit classification. Malformed outcome labels decode to `Unknown` and
defer warnings until the extension lock is released.

Snapshot build events report `checkpoint_hint_outcome` independently of that read. A conventional
hint counts as `used_hint` only when the selected complete checkpoint matches its identity.
A newer checkpoint or another checkpoint at the same version has its own outcome. If the initial
listing finds no complete checkpoint, count `recovered` on build success or `recovery_failed` on
build failure. Builds that never reach a conventional hint decision report `not_evaluated`.

Use a flat outcome enum when every outcome has the same payload. When payloads differ, tagged
variants can carry success-only statistics or a failure-only reason without optional fields.
Existing success/failure event pairs also express that distinction; changing them requires an
explicit compatibility decision.

`PublishCompleted` reports every `Snapshot::publish()` call, including errors and no-ops. Its
optional committer and snapshot-reference-update phases retain their own durations and outcomes
when a later phase fails. Submitted commits count the requested batch, not successfully copied
files. Metadata lookups count actual HEAD attempts, including the failing attempt and excluding
metadata reuse. See the event's rustdoc for timing boundaries and count semantics.

## Warnings inside layer callbacks

Tracing layer callbacks must not emit tracing events directly. Calling `warn!()` or
any tracing macro inside a `tracing_subscriber::Layer` callback (`on_event`, `on_record`,
`on_close`) while holding a span's `extensions_mut()` write lock will re-enter the layer
and deadlock on the same lock. `on_new_span` builds its event with `from_attrs` before taking
the extension lock, so direct `warn!()` is safe there. In `on_record`, store warnings in a
`pending_warnings: Vec<String>` field on the visitor, take them out after the extensions
block closes, and emit via `warn!()` only then. (`on_event`'s visitor does no
warning-eligible work, so it may run under the lock directly.) See
`reporter.rs` for the canonical pattern.

## Adding an event

1. Define the struct with a `MetricContext` and `SPAN_NAME` in `events.rs`; add a `MetricEvent`
   variant, its `context()` arm, and its `into_failure` arm. Preserve the complete context when
   converting to failure.
2. For emit, add an `emit_*` helper and a `from_attrs`; register the span name in `on_new_span`
   (`reporter.rs`).
3. Make each label a strum enum (`serialize_all = "snake_case"`).

The FFI mirror (`ffi/src/ffi_metrics.rs`) and connectors destructure these structs, so adding a
field or variant is a breaking change.
