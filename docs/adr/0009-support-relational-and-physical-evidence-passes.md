# Support relational and physical-evidence passes

Expose relational and physical-evidence passes: stages or traversals over specified evidence that
may evaluate multiple lints. Relational passes check action/row predicates, aggregations, and
relations; physical-evidence passes need original footers, physical schemas, row groups or raw rows.
Required input semantics and execution backend are orthogonal. Use plans wherever their evidence
contract suffices, and native parquet-rs/Arrow decoding or future typed physical plans where it does
not. This supersedes ADR 0005, avoiding both unnecessary native-only execution and lost evidence.

Preserve each assertion's required population, including DV-deleted physical rows when needed,
separately from live logical rows. Retain source/file/row provenance, nulls, field IDs, annotations,
and numeric precision. Never use statistics or constraints under test to prune or simplify away
violations; scans cannot repair, coerce, or synthesize evidence needing original values. Unsupported
capabilities leave explicit blocked coverage and the lint's effective-severity diagnostic, never a
weaker assertion or silent fallback. Operational failures retain the existing failure contract.

Every Engine interaction stays [declarative](0004-use-the-declarative-engine-interface.md), without
legacy evaluation/storage/JSON/Parquet handlers or fallback. `EngineData` visitors may check
values when the evidence fits; concrete downcasts are forbidden. Both pass families share catalog,
severity, diagnostics, coverage, and provenance without duplicate implementations of every rule.
No universal backend trait, DAG, runtime backend enum, or plugin API is required; public external
registration remains deferred. These are traversal choices, not new severity or backend modes.

This refines future L3/L4 design only, adds no implementation or dependencies, and leaves L1/L2
tickets 06-10 unchanged. The [architecture][arch] and [source assessment][assessment]
record concrete plan capabilities, evidence losses, and engine-support limits.

## Considered Options

- **Native-only:** retains physical detail but excludes sufficient relational plan execution.
- **Plan-only without native decoding:** existing converted results omit required physical details.
- **Hybrid, accepted:** choose execution by evidence contract, sharing lint and reporting semantics.

[arch]: ../../.scratch/delta-integrity/architecture-proposal.md#future-evidence-scoped-passes
[assessment]: ../../.scratch/delta-integrity/research/physical-evidence-plan-executor-options.md
