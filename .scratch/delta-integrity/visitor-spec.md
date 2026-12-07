# Typed integrity visitors

Status: ready-for-agent; design and spec/tickets/implementation authorized by the user.
Tracker: local files. Delivery: existing dirty integration branch; no Git publication.

## Problem Statement

Writing an integrity rule requires navigating generic nodes, understanding several preparation
layers, and manually managing historical evidence. Similar lints duplicate context handling and
rule-ID dispatch obscures individual invariants. Adding checks should require stating the
invariant over an established type, rather than rebuilding parsing and traversal infrastructure.
The migration must retain the checker’s existing findings, coverage and original evidence.

## Solution

Provide typed visitor builders with three authoring recipes: a terminal expression assertion, a
terminal Rust assertion with declared shared state, and one related multi-hook pass with optional
local scratch, ending in finish_commit(). The driver prepares inputs and shared analyses once,
resolves whole-commit configuration, orders checks, and collects all independent failures. Ordinary
rules borrow Kernel actions, schemas and scalars. Source and reconstruction uncertainty stays in
specialized preparation/provider results, with evidence owned by shared diagnostic context.

Commit and log-history visitors have distinct local-state lifetimes. Artifact and physical views
join inputs by actual version, checkpoint instance, range, and file identity. History observation
and history initialization are separate operations. Aggregation is the final implementation stage,
after nonaggregate visitors and invariant ports are verified.

## User Stories

1. As a lint author, I want to check a canonical Add so I can read its fields without parsing JSON.
2. As a lint author, I want canonical Remove and other action callbacks with the same conventions.
3. As a lint author, I want simple expression assertions for independent readable fields.
4. As a lint author, I want to declare TableConfiguration as a dependency and receive a typed getter.
5. As a lint author, I want current-only commitInfo so an absent summary cannot inherit a prior one.
6. As a lint author, I want a scoped domain provider rather than an unrelated universal state bag.
7. As a lint author, I want one mutable commit-local accumulator shared by my related action hooks.
8. As a lint author, I want that accumulator reset at each original commit.
9. As a history-rule author, I want branch-local state retained across original commit transitions.
10. As a history-rule author, I want forks to isolate mutations and equal relevant states to merge.
11. As a lint author, I want providers installed before hooks so callback types remain stable.
12. As a lint author, I want invalid unfinished recipes rejected by the Rust compiler.
13. As a lint author, I want to register a named finished rule without implementing visitor traits.
14. As a lint author, I want shared schema traversal with preorder, postorder and subtree pruning.
15. As a lint author, I want to select multiple action kinds without copying the commit.
16. As a user, I want P&M to govern a whole commit regardless of action line order.
17. As a user, I want independent checks to continue beside malformed actions or unavailable schemas.
18. As a user, I want every applicable failure collected rather than only the first failing action.
19. As a user, I want real original source identities and bytes attached to each finding and gap.
20. As a lint author, I want whole-checkpoint views encompassing multipart roots and sidecars.
21. As a lint author, I want commit/CRC views paired by version with independent expected state.
22. As a lint author, I want compaction range views without inventing original commit boundaries.
23. As a history-rule author, I want artifact observation independent from using it as a root.
24. As a user, I want invalid reconstruction branches checked rather than filtered away.
25. As a lint author, I want action/footer joins to use the original physical schema association.
26. As a lint author, I want future action/batch adapters without replacing canonical Arrow types.
27. As a user, I want immutable preparation and traversal shared between compatible rules.
28. As a maintainer, I want each invariant ported with a small reviewable behavior comparison.
29. As a maintainer, I want duplicate models and superseded pipelines removed once unused.
30. As an aggregate-rule author, I want a query over the complete input bounded by my visitor.
31. As an aggregate-rule author, I want strongly typed results using ToSchema/TryFromStructData.
32. As a user, I want compatible aggregates fused into as few executor queries as possible.
33. As a user, I want an aggregate runtime failure to fail inspection with its owned partial report.

## Implementation Decisions

### Canonical inputs and evidence

Use Kernel Add, Remove, Protocol, Metadata, TableConfiguration, StructType, StructField, DataType and
Scalar. Use Arrow/Parquet types for physical evidence. Do not create parallel semantic schemas,
scalars or a general partial-action algebra. Existing node/fact adapters may remain inside source
preparation during expand-migrate-contract; ordinary new callbacks do not navigate them.

Only invoke full-action callbacks when a canonical action can be constructed without fabricated
required fields. Construction must not reject semantic violations such as negative sizes. A bad
field blocks dependent callbacks, while a size-only expression can still run. Canonical decoding
must not erase the source evidence needed for duplicate keys or explicit null partition values.
Construct each canonical input once per occurrence and share borrowed references across rules.

Keep source syntax/structural analyses, schema resolution, failed configuration construction,
history availability and acquisition results in scoped analyses. Do not wrap every semantic value
in an ambiguity enum. A failed TableConfiguration construction blocks its consumers, never all
P&M/source checks. Preserve statistics-emission, physical-file and artifact-materialization schema
associations separately. Adapters may not silently substitute the latest schema.

### Authoring and typestate

The recipes are terminal assert_add_expr(predicate, name), with_state(provider).assert_add(check),
and a multi-hook on_add/on_remove/on_commit pass ending in parameterless finish_commit(). Provide
corresponding scopes where real consumers require them. Each finished assertion has one terminal;
a multi-hook pass represents one related rule with shared scratch. Descriptors retain fixed IDs,
severity and basis. No semantic rule-ID switches.

The registry accepts finished checks only. Declare shared providers and the single optional local
state before installing hooks. Once hooks exist, single-assertion terminals are unavailable.
finish_commit requires a checking hook. A provider-only builder cannot finalize. A finished check
has no builder methods. Unfinished builders are must-use. Use a small number of generic
infrastructure types/markers, not a named wrapper for every combination or lint. Ordinary authors
need no trait implementations. Compiler misuse tests cover these boundaries.

with_state installs an immutable typed provider capability; getters are available only for
installed capabilities. Prepare providers once per relevant input/change and share their storage.
Configuration/domains carry forward; commitInfo resets per commit. Add narrowly scoped providers
against concrete consumers instead of a universal runtime type map. with_local_state occurs once
and provides explicit mutable rule-private scratch. Callbacks use Fn; all mutable analysis state
must be explicit. Immutable captures are allowed; hidden semantic mutation and undeclared global
lookups violate the contract. Reporting is not an escape hatch for semantic dependencies.

Commit-local state resets per original commit and need not Clone. History-local state persists
per branch and requires Clone and comparison: Eq or a supplied equivalence function. Do not wrap
canonical types solely for Eq or require Hash. Framework fingerprints select merge candidates;
equality verifies relevant state and qualifications.
Initializers produce mutation-isolated local state. A history clone must isolate subsequent
mutations; sharing immutable storage is allowed, but cloning a shared mutable handle alone does
not satisfy the branch-isolation contract.

### Ordering and shared traversal

The fixed pipeline is source/structural preparation; whole-commit P&M and current commitInfo;
qualified adjacent BEFORE checks; one replay advance with historical binding; source-order action
hooks; end-of-commit summaries; version-matched artifacts and requested physical checks.
Independent source/artifact self-checks run as soon as their own inputs exist. There are no rule
priority knobs, repeated prefix replay or per-rule copies. Supplied Arrow order is not evidence of
original JSON positions. Reuse Kernel schema/expression transforms for walks. Separate selection
from pruning, and never infer an unknown subtree irrelevant. No fixed-point execution.

Share dispatch for compatible roots/phases and shared provider storage, while preserving each
rule’s diagnostics, local state and qualification. The driver handles context lifetimes. Avoid
large callback chains or generic event-bus infrastructure without concrete migrated consumers.

### Histories and artifacts

Distinct roots describe original commits, whole logical checkpoints, same-version commit/CRC,
compaction ranges, action/footer and future action/batch inputs. A history declares selected source
kinds separately from observation hooks and root policies. on_checkpoint/on_crc observe;
starting_from_checkpoint/starting_from_crc initialize qualified candidate states. Observation does
not reset replay. CRC roots establish only their qualified fields, not a complete snapshot.

Assertion bounds and reconstruction bounds are separate. A selected-version history asserts only
that version and can explicitly bootstrap shared analyses from an earlier prefix. Bootstrap events
do not invoke assertion hooks, observations or rule-local mutations and do not add assertion
coverage. Gaps in that prefix reduce what the analyses can prove; independently qualified positive
witnesses remain usable. Missing requested originals still fail the history's coverage contract,
including initial, interior and tail omissions for full-history bounds. A bootstrap start after
the assertion start is a rule-definition error. Grouping includes both bounds; aggregate inputs
follow assertion bounds rather than bootstrap events.

Missing original history remains a gap after reconstruction. A root cannot be its own independent
expected state. Compaction transitions do not manufacture original commit visits. Check invalid
branches; do not filter corruption away. Share immutable equal table contents, but merge execution
only for the same rule/version/position/phase and equivalent relevant providers, qualification,
local state and aggregate state. Retain provenance and prior findings. Group identical obligations
with all witnesses when a small mechanism suffices; keep distinct bad evidence separate. Avoid
full per-version snapshots, repeated replay and default exponential path enumeration.

### Column paths and definition failures

Bind rule-owned expression paths against the scoped canonical schema. Misspelled paths in a rule
are definition errors, not table corruption. Table-owned references become table lints when the
correct governing schema proves them invalid; missing schema/unsupported resolution leaves a gap.
Respect historical schema epochs and logical/physical namespaces. Preserve independent checks
when one dependency is unsupported.

### Aggregates: final stage

A query runs over the entire input bounded by its visitor (commit, checkpoint, whole file or
selected history). The query expresses filtering/grouping/joins. There is no separate mandatory
population argument, abstraction or configuration. Never replace original-event input with a
compaction merely because original commits are missing.

aggregate<T> uses ToSchema and TryFromStructData and gives callbacks &T. Exact field names, types
and nullability are required; no implicit casts or nullability widening. Project a wider fused
result into each declared consumer schema before standard conversion. Reuse output types when
their meaning matches. Aggregate alone does not assert; it requires assert_expr or on_commit and
finish_commit. Provider capabilities remain available.

Fuse compatible aggregate declarations and deduplicate identical computation. Use the existing
synchronous executor through an appropriate supported production boundary over retained prepared
relations, with no production test-utils dependency and no implicit file scans/writes. Begin with
its exact supported operators/types. Unknown contributors are not zero or legitimate NULL.
Unsupported/incomplete dependencies block dependent consumers before execution. Runtime query
failure, including overflow, fails the whole inspection with its owned partial report. Do not
subdivide, retry, saturate, widen or invent per-aggregate partial results. Ordinary lint failures
continue collecting. Queries must not prune with the statistics they are checking.

### Migration and delivery

Expand beside the existing implementation, port complete rule families, then contract unused
models/dispatch. Preserve stable public configuration and diagnostic contracts. The old pipeline
is a temporary behavior reference, not a permanent second implementation. Keep local tickets,
ADRs/conventions and implementation evidence current. Independent Standards/Spec reviews gate
frozen slices and final migration. User authorization covers the graph; do not ask again to start.

After migration, audit the complete integrity implementation, CLI and tests for dead code,
redundant types, duplicate state and algorithms, and remaining consolidation opportunities.
Enumerate modules and actual type consumers so the audit's scope is explicit. Findings must name
concrete deletions or shared owners and the invariants, evidence and tests that a change must
preserve. This final delivery audit is tracked separately from the functional migration slices.

## Testing Decisions

Use existing public raw-commit, native Arrow, local/table, CLI and archived-table seams. Keep source
bytes, exact source identities, occurrence ordering, warning policy, coverage gaps and partial
operational reports under test. Reuse existing fixtures and parameterized cases. Meaningful
compiler tests demonstrate invalid unfinished/provider/hook/local-state combinations. Add an
author-facing runnable example with canonical Add and typed configuration. Verify callbacks collect
multiple failures, share preparation, reset scratch, reset commitInfo, and retain independent
checks beside bad actions/configuration. Each port preserves prior behavior unless a separately
recorded correctness fix has a demonstrated failing case. Do not bless archived expectations as a
side effect of a refactor. The known pending archive comparisons remain explicit until their final
reviewed acceptance; all other package tests and golden helpers run normally. Run build, relevant
nextest, doctests, strict Clippy, rustdoc and formatting on the same frozen candidate. Broader
workspace checks are required when Kernel APIs change. Reviewers receive a fixed base/candidate.

## Out of Scope

AMT, full physical row scans, new configuration knobs, a parallel schema/scalar algebra, universal
uncertainty wrappers, fixed-point execution, automatic publication, Git mutations, aggregate
failure recovery and unbounded reconstruction-path enumeration. This spec does not silently close
separately tracked missing semantic lints, including artifact dataChange uniformity.

## Further Notes

The user completed the design interview and authorized spec, tickets and implementation. Aggregate
work is explicitly last. Existing expression/lifecycle checks are the starting behavior reference.
The dedicated visitor tickets are an expand-migrate-contract sequence and share the existing
integration branch because the intended changes are already dirty and serialized. No branch or
tracker publication is authorized or required.
