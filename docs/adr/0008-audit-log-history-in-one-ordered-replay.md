# Audit log history in one ordered replay

The first CLI defaults to enabled supported L1/L2 log obligations at every version `0..=H`,
pinning H once, with explicit latest-only/selected-version alternatives. We choose one acquisition
and ordered replay because [source assessment](../../.scratch/delta-integrity/research/full-log-audit-feasibility.md)
finds modest incremental engineering relative to the planned migration, while latest-only would
miss repaired historical defects.

## Considered Options

Latest-only remains an explicit narrower scope. Repeated `inspect_commits` per version repeats prefix
work; ordered replay shares acquisition and reconciliation without retaining every snapshot.

## Consequences

Runtime cheapness is unproven: repeated state-wide validation can be quadratic or worse. Each target
uses its own effective P&M and prior witnesses; findings retain evaluation target separately from
evidence origin, and later repairs cannot erase defects or determine fact certainty. Missing history
and artifact obligations, including CRCs at every relevant version, remain explicit coverage gaps
without silent narrowing. This default implies no physical/row or checkpoint/CRC/catalog support.
All-Allow performs no discovery and leaves H unresolved. This records a Design decision, not an
implemented API or implementation authorization.
