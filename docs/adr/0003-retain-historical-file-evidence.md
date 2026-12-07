# Retain historical adds and the schemas used for their statistics

The active file set alone cannot distinguish a newly created path from a restored or recommitted
file. The checker also retains the last add for each historical path and the metadata under which
its statistics were recorded. Qualified RESTORE target evidence or an unchanged schema can preserve
that association across re-adds. Equal payloads alone cannot establish an emission schema after
schema changes: qualified COMPUTE STATS or ANALYZE uses the current statistics schema, while an
unqualified re-add with an unresolved association remains incomplete.

This uses more memory than snapshot-only reconciliation, but preserves the evidence needed to
check row-tracking defaults and type-check surviving statistics after schema widening or column
drops. Physical file schema remains tied to file creation, independently of statistics
recomputation.
Current partition requirements still use the applicable table metadata; they are not inferred from
an old statistics schema. Ambiguous or unavailable evidence remains incomplete.
