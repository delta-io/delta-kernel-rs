# Reuse qualified models behind shared preparation

Lint authors use shared qualified evidence views and canonical Kernel, Arrow and SQL
representations.
A new model must carry distinct information, ownership, uncertainty or lifetime semantics, or retain
a cache whose consumers justify its cost. A per-rule projection struct usually duplicates facts and
makes adding checks require another model and conversion path.

Reuse follows meaning: raw source occurrences, typed values, logical identity, historical schema
associations and diagnostic coordinates preserve different information. Collapsing them into a
universal value or current snapshot would lose evidence. Conversely, changing a struct into an alias
or tuple does not remove duplicate ownership or interpretation. Shared preparation hides parsing,
qualification and history indexing so ordinary rules can state their predicates directly.

Semantic passes operate directly on Kernel schema, field, data-type and scalar types. Source
locations and analysis failures belong in shared context or side tables, with specialized error
results for queries that can fail or be ambiguous. A universal certainty wrapper on validated
children exposes ingestion concerns to every ordinary check and obscures the typed algebra.
Stateful visitors provide whole-tree analysis without fixed-point pass machinery.

The [lint conventions](../lint-conventions.md) describe how to justify and review model changes.
