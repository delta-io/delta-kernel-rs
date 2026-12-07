# Writing integrity lints

Read this before adding or refactoring a lint, its preparation, or its evidence models. The
[project spec](../.scratch/delta-integrity/spec.md) defines scope; the
[rule catalog](../.scratch/delta-integrity/rules.md) records requirements and their evidence.
Public API behavior belongs in rustdoc. These conventions govern internal implementation.
The [typed visitor spec](../.scratch/delta-integrity/visitor-spec.md) defines the authoring and
migration contract; its local tickets record which capabilities are implemented.

## Give each rule an explicit entry point

Register a named function for each lint, using the narrowest existing typed input that contains its
evidence. Keep applicability and assertions readable in that function. A lint may call shared
helpers; neither a file nor a trait or struct is required per lint. Use stateful types when history
requires retained state, preferring existing shared indexes.

The registry chooses the function and fixed prerequisites. The framework dispatches evidence phases.
`run.id` labels diagnostics or filters prepared issues; it must not select semantic behavior.
Splitting `domain_row_tracking` and `domain_clustering` is clearer than a domain checker
interpreting their identifiers. Replacing the identifier with a rule-mode enum or boolean preserves
that coupling. Share preparation, traversals and concrete predicates without hiding rule selection
in a helper.
See [the entry-point decision](adr/0010-use-explicit-lint-entry-points.md).

For behavior-preserving ports, retain the check's evidence phase and relative execution position.
Moving an end check into an earlier action batch changes cause allocation and public references.
Share the prepared frame across fixed positions; shared preparation does not require earlier
execution. Review intentional phase changes with their resulting report deltas.

Declare each lint's fixed severity and factual basis in registration. Follow the
[outcome contract](adr/0007-use-severity-based-lint-outcomes.md); distinguish in diagnostic wording
an observed violation, advice and an uncompleted check. Record the protocol requirement or pinned
DBR producer and relevant tests behind a predicate. Respect its feature, operation and configuration
preconditions; an exception name or optional DBR assertion alone does not establish a table rule.

## Prepare once; check typed facts

Source frontends preserve syntax, duplicate occurrences, field presence and original kinds. Shared
structural passes use canonical action schemas for declared types and nested nullability. Semantic
rules consume prepared typed views, canonical schemas and scalar values. Parse embedded JSON or SQL
once in preparation and retain qualification and origins; rule bodies do not reparse text.

Acquire through [declarative engine I/O](adr/0004-use-the-declarative-engine-interface.md), then
check commit views and parsed artifacts in Rust. Read physical metadata with Arrow/parquet-rs.
Aggregation uses the separately specified synchronous-executor path described below. Keep source
checks separate from facts Arrow can establish; decoding cannot recreate missing source evidence.

## Share compiler-style traversals and analyses

Separate source checks, typed preparation, reusable analyses and lint predicates, as a compiler
separates syntax, type checking and semantic passes. Keep each stage's evidence contract explicit.
Use Kernel's canonical schema, field, data-type and scalar types directly in semantic passes.
Keep source locations and analysis results in the shared context or side tables. Do not introduce
parallel semantic schema/scalar models or a JSON-shaped facade over canonical types.

Let a shared walker own recursive structure, paths and traversal order. Prefer a callback when one
hook suffices. Reuse Kernel's schema/expression transforms where canonical inputs retain the needed
evidence; introduce visitor hooks only for genuinely different recurring node operations. A
qualified-evidence walk must also expose malformed or ambiguous branches and their origins, and
continue through independent siblings. Derived transformations preserve the original evidence.

Rule authors compose visitors with a small builder: register typed action or schema hooks and,
when needed, provide one shared mutable pass state. A pass can subscribe to several action kinds.
Use `with_state` for borrowed read-only shared providers and `with_local_state` for one mutable
rule-owned accumulator. The builder's type records installed capabilities; getters exist only for
requested providers. A rule can install local state once; the visitor root determines its lifetime.
Commit and log-history visitation are distinct interfaces. Commit visitors get fresh local scratch
for each original commit; history visitors retain local state per branch. The shared history driver
can dispatch every original commit to commit visitors without making their scratch history-scoped.
P&M and other shared analyses carry forward independently. A compaction remains a range event and
does not manufacture original commit visits. No configurable local-state lifetime flag is needed.
History-local state must support Clone for isolated branch forks; commit-local scratch need not.
Branchable history checks also supply a comparison capability, using Eq or an explicit equivalence
function for existing canonical types. Do not introduce wrapper models solely to make them Eq.
Local-state initializers must isolate subsequent mutations between executions. History cloning
must preserve that isolation between branches; sharing immutable storage is fine, while cloning
a shared mutable handle does not satisfy the contract merely because it implements Clone.

Domain collectors can expose one named domain or a derived
value, reusing their underlying keyed state. Compose paired checks from a root visitor and indexed
state providers rather than introducing a visitor type for every possible artifact combination.
The driver owns filtering, traversal, commit lifecycle and effective whole-commit configuration;
ordinary rules receive established Kernel types. Provenance, source occurrence identities,
decoding failures and history lookups belong in the shared context or analysis results rather than
per-value navigation wrappers. Trait implementations and raw-value traversal are infrastructure
work, not required lint-author boilerplate. Explicit state arguments let several handlers share
state without interior-mutability scaffolding. Configuration construction failures block dependent
checks only; protocol and metadata checks must still inspect their independently usable inputs.

Use root-specific visitor inputs: a commit, a complete checkpoint instance, a same-version
commit/CRC association, or a compacted-log range. These are borrowed views of established evidence,
not duplicate semantic models. Shared state collectors update once in the ordered driver and can
serve several visitors. Configuration and live domains carry forward; commitInfo resets for every
commit. Resolve whole-commit P&M before action callbacks, independently of action line order.
Join artifacts by their actual version, instance or inclusive range, regardless of acquisition or
iteration order. CRC comparisons use independently replayed resulting state; compaction comparisons
use range effects, including surviving removals, rather than only the ending live-file set. Keep
available artifact self-checks runnable when a paired source is missing. Retain one replay and
shared indexes instead of full per-version snapshots or per-rule range rescans.

A history-root visitor declares sources such as commits, checkpoints, CRCs and compacted ranges,
separately from its root policies and observation hooks. These determine candidate reconstruction
paths and evidence visible to that pass. Infrastructure shares preparation and common prefixes,
isolates state at forks and compares qualified results at joins. Do not silently merge incompatible
states or substitute a reconstruction for missing original provenance. Check invalid branches rather
than filtering them out. Avoid enumerating equivalent path combinations when edge and join checks
suffice. Path-dependent rules require explicitly branch-scoped state. Branch traversal is acyclic
and does not introduce fixed-point execution. Implementation slices name supported history roots.

Observation hooks and reconstruction roots have separate meanings. `on_checkpoint` and `on_crc`
inspect artifacts without resetting replay state. `starting_from_checkpoint` or `starting_from_crc`
create candidate histories from qualified contents at the artifact's version, followed by later
transitions. A CRC initializes only the state its present, qualified fields establish; it is not
implicitly a complete snapshot. Missing preceding history remains unavailable. Do not use a root's
own claims as independent expected values for that root. Well-formedness checks run whether or not
an artifact can initialize another history.

Equivalent reconstructed state can share immutable storage across commit and compaction paths.
Use incremental fingerprints to find candidates, then verify the complete relevant state before
sharing; a hash match or equal live-file set alone is insufficient. Keep evaluation versions,
derivation provenance, historical associations and rule-local state distinct. Shared contents across
versions do not make the versioned frames interchangeable. Merging execution requires equivalent
path-sensitive analyses and local state, not just equal table state. Every artifact and transition
still receives its own checks; unknown evidence cannot establish equivalence. Reuse persistent or
copy-on-write indexes rather than retaining a full independent snapshot per version.

Comparison enables execution merging for the same rule at the same traversal position and phase,
with equivalent qualifications, requested shared analyses, aggregate accumulators and local state.
Framework fingerprints select candidates; equality must verify them, so local state need not Hash.
Retain already-observed failures and derivation provenance. State comparison must cover every
semantic dependency; mutation outside explicit local state is incompatible with this contract.
Use Fn callbacks with explicit mutable local state rather than FnMut captures. Immutable captures
are permitted. Callbacks must be deterministic over declared inputs and state; hidden globals,
interior mutation or reporting-context reads that affect assertions violate this contract even
though Rust cannot prohibit all such effects. Semantic analyses are declared state dependencies.

Group an identical failing obligation reached through equivalent histories when a small shared
mechanism preserves every relevant witness and each path's coverage. Keep distinct offending
evidence or requirement instantiations separate. Diagnostic deduplication is an optimization;
correctness must not depend on a large provenance reconstruction subsystem.

Prepare reusable analyses once, such as column lookup, mapping identities and schema inventories,
then let named rules query them. Choose traversal by input: tree walks for schemas and expressions,
commit views for action relationships, the ordered cursor for history, and existing readers for
physical metadata. Keep diagnostics with rule predicates and shared analyses independent of rule
selection. Share an existing traversal when its evidence and visitation semantics match; forcing
different inputs through one visitor moves their differences into every consumer.

Borrow optimizer traversal idioms where they simplify a pass: preorder for inherited context,
postorder for child-derived facts, and enter/exit hooks for scoped state. Keep node selection
separate from subtree pruning: selecting primitive types still traverses their struct and collection
parents. Prune only when shared analysis establishes that the subtree is irrelevant; unknown or
malformed evidence cannot prove irrelevance. Lint visits observe original evidence. Transformations
produce explicit derived views, and checks never normalize away a contradiction. Run lint passes
once over their prepared inputs. Stateful whole-tree analysis still uses one traversal; this checker
does not need a fixed-point pass executor.

### Scoped assertions and callback passes

The visitor interface has three authoring recipes. A callback pass installs action hooks such as
`on_add` and `on_remove`, then `finish_commit()` terminates its construction. A declarative helper
such as `assert_add_expr(predicate, name)` returns one finished expression check. A single Rust
callback uses `assert_add(check_fn)`, with requested context supplied through `with_state`.
Callbacks receive canonical inputs, requested read-only shared state, optional mutable local state
and diagnostic context. Both `assert_add_expr` and `assert_add` consume the builder; assertions
cannot be chained. Each finished assertion represents one requirement at one scope. Use a compound
predicate for related conditions, and separate registrations for independent requirements.

The registry accepts finished checks only. `with_state` returns an unfinished builder that must
reach a terminal assertion or install hooks and call `finish_commit()` before registration.
Declare providers and the optional local accumulator before hooks so callback state types remain
fixed. Installing hooks removes the single-assertion terminals; `finish_commit()` requires a hook.
Typestate also prevents installing local state twice or appending hooks to a finished assertion.
Mark unfinished builders must-use to catch accidental abandonment; Rust still permits explicit
discard, so the hard guarantee is that an unfinished check cannot be registered or executed.

Scoped helpers own action selection, presence guards and relative field binding. An assertion over
`size` on an add applies to every observed add; another action kind is inapplicable. Unknown or
malformed action presence is not established absence. Reuse Kernel expressions, predicates and
scalars with shared typed evaluation. The requirement name supplies diagnostic wording; the rule
descriptor owns the ID, fixed severity and factual basis. Infrastructure captures actual operands
and their original locations rather than requiring an error-payload struct per assertion.

Finishing means construction is complete, never that execution stops after one failure. Collect
all failures across actions, assertions and rules. A failed predicate does not end a pass;
a missing prerequisite blocks only dependent obligations. Keep expression NULL separate from a
successful assertion, preserve independent contradictions, and retain coverage gaps alongside
violations. Do not use a first-error reduction or discard unknown rows as if this were a query
filter. Reuse Kernel precommit's predicate-and-evidence pattern without its summary aggregation or
first-failure behavior. Both authoring flavors share the ordered driver, preparation and analyses.
These are authoring contracts; each implementation slice records which capabilities are available.

### Aggregate structured results before asserting

History summaries use `on_history(check).finish_history()` with providers scoped to that graph.
The [aggregate module](../integrity/src/lint/visit/aggregate/mod.rs) documents supported adapters.
Keep query and invariant declarations with their owning lint; reusable input
qualification, fusion and exact result decoding belong in aggregate infrastructure.

Declarative checks can aggregate per commit or across an explicit history range, produce strongly
typed structured results, then evaluate a terminal assertion. Reuse Kernel aggregate declarations,
expressions, schemas and scalar/Arrow results. Define meaningful Rust result types with ToSchema
and TryFromStructData, sharing a result type among checks with the same contract. Derived schemas
and standard TryFrom<StructData> decoding replace manually maintained schemas and decoders.
Aggregation is a preparation stage, not an assertion terminal. A rule still finishes with one
requirement; independent requirements register separately.

Shared providers can precede aggregation. aggregate::<T> validates its output schema against
T::to_schema() and decodes through T's TryFrom<StructData> implementation. Its downstream callbacks
receive &T, preserving shared provider capabilities. Fused execution projects each consumer's
declared fields before decoding; a wider fused result does not leak into the consumer contract.
Match the declared field names, data types and nullability exactly. Do not implicitly widen a
non-null result into Option or cast numeric types. Deliberate defaulting or conversion belongs in
an explicit query expression, with a matching result type.
Mismatched result schemas or failed conversion are definition/execution failures, not evidence of
table corruption. Semantic NULL uses Option fields; missing or uncertain evidence remains in the
specialized analysis context and must not become a default Rust value.

The aggregate builder exposes strongly typed summary input. A terminal
`assert_expr(predicate, name)` uses an expression; `on_commit(check_summary)` followed by
`finish_commit()` uses Rust. A provider/aggregate-only
builder cannot be registered or finalized without a checking hook. Typestate tracks the changed
input, so an add callback cannot accidentally receive a summary. Keep pointwise requirements in
separate registrations when they need action inputs; shared execution still combines compatible
preparation and scans.

The visitor bounds the query's entire input: one commit, checkpoint, whole file or selected history.
Filtering, grouping and joins belong in the query. Do not add a separate mandatory population
argument, enum or configuration. Missing original events cannot be replaced with a compaction's
reconciled actions for an original-event query.

Collect aggregate dependencies across registrations before execution. Fuse compatible aggregates
into as few queries as possible, deduplicate identical computations and share prepared inputs.
Each rule reads its typed view of the shared structured result. Compatibility includes visitor
bounds, schema, grouping keys, branch/cohort and required qualification. Queries with different
groupings can share acquisition without conflating results. Use retained prepared inputs; do not
replay every prefix or issue one query per rule.

Begin with the synchronous executor's supported exact operations and types. Unsupported valid
declarations leave capability gaps; do not invent another evaluator or block supported consumers
on a complete numeric/temporal type expansion.

Aggregate schemas define empty-input and NULL semantics. Unsupported valid declarations and
incomplete inputs identified before execution leave localized gaps. A runtime executor failure,
including arithmetic overflow, fails inspection through the operational-error path and retains
the owned partial report. Do not split or retry failed jobs, widen values, wrap, saturate or add
per-aggregate partial-result machinery to compensate. Missing or ambiguous inputs do not become an
empty group, zero or an ignored NULL that certifies completeness. Keep qualification and contributor
provenance in shared analysis context, with independently provable contradictions still reported.
Evaluate every applicable assertion for every produced group; precommit's first-error reduction
does not apply. Fused aggregation jobs use the existing synchronous executor over prepared retained
inputs. This scoped plan-execution path shares Kernel's aggregate implementation; ordinary typed
checks remain Rust/Arrow. Production use requires an appropriate supported executor interface,
not importing test-only machinery through a production test-utils dependency. Acquisition stays
explicit through PlanBasedEngine; check plans must not introduce hidden scans, writes or legacy
handler calls from integrity code. Dependency gating, completeness and provenance remain the
checking framework's obligations even when execution is fused. Ordinary violations accumulate;
runtime query failures retain the standard fail-fast operational contract.

## Scope facts and history precisely

Use the commit's effective P&M, including its updates regardless of action order. Transition checks
need qualified adjacent BEFORE state; historical rules use shared indexes updated by one ordered
cursor. Expose one commit at a time, retaining the historical witnesses needed for lookbacks rather
than replaying prefixes or cloning snapshots per lint. Compare artifacts against their own version
and checkpoint instance. See [version scoping](adr/0006-use-version-scoped-rule-environments.md).

Keep statistics-emission schema, physical file-creation schema and artifact materialization schema
distinct. Equal statistics payloads alone cannot establish their emission schema after evolution.
Use [qualified historical associations](adr/0003-retain-historical-file-evidence.md). Preserve UTC
instants versus timestamp-NTZ values, writer-zone uncertainty and recorded precision; compare typed
values only when their mapping and precision make the relation provable.

Resolve rule-authored column references against the check's declared input schema. An invalid
framework reference is a rule-definition error, not evidence of table corruption. Table-authored
references such as partition or clustering paths are lint inputs: report an invalid reference when
the appropriate governing schema proves it invalid. Missing schema or unsupported resolution leaves
a localized gap. Reuse the resolver but retain reference ownership, source origins, schema epoch
and logical/physical namespace. Do not substitute current schema for a historical association.

Name the population an assertion concerns: active adds, retained tombstones, live logical records,
all physical records including DV-deleted rows, or a nested repeated column's values. Derive counts,
bounds and null-count checks from that population. Check an artifact's own internal consistency
even when missing original evidence prevents comparing it with expected state. Never use the stats
under test to prune the evidence that could contradict them.

## Preserve uncertainty and independent contradictions

At evidence boundaries, distinguish absence, null, malformed, ambiguous and unavailable inputs.
A false applicability predicate is inapplicable; an unknown one is a localized gap.
Represent uncertainty at the source, resolution, history or acquisition query that introduces it.
Validated schema children and ordinary scalar values use their established types directly; avoid a
universal certainty wrapper around every semantic field. Keep errors and conflicting witnesses in
the appropriate analysis result so typed passes can continue over independently usable input.
Known initial absence differs from missing history. A complete population is required to prove an
omission or negative assertion. An independently qualified positive contradiction can survive an
unrelated unknown field or incomplete population.

Keep every original duplicate witness; do not choose a first or last value to manufacture certainty.
Check independent fields and siblings even if another is malformed. Close only the subjects and
enumerations whose obligations are satisfied. Coverage must still expose a missing comparison after
an independent malformed-field violation; a finding alone does not complete the rule.

Acquisition and executor failures are operational failures with usable partial reports. Unsupported
checking semantics or representation capabilities leave precise gaps. Successfully acquired corrupt
evidence is assessed by lints. Preserve these distinctions instead of converting every failure into
either corruption or an unavailable value.

## Make diagnostics actionable and reproducible

State the requirement, observed value and relevant version or identity. Anchor the primary finding
to the offending field, and include the governing or prior witness as related evidence. Anchor a
missing field to its real parent. Every source reference must resolve to owned original bytes or an
explicit logical location; never invent byte spans for Arrow or reserialize JSON as source evidence.
Retained physical fragments use real object offsets. Diagnostic grouping must preserve independent
findings, duplicate witnesses and coverage obligations.

## Reuse models and bound work

Before adding a type, inspect constructors and consumers of existing integrity, Kernel, Arrow and
SQL models. Explain its additional information or ownership, constructors, readers and lifetime.
Keep meaningful source/history distinctions; consolidate representations with the same semantics.
Prefer a private helper or existing qualified view over a wrapper that only forwards fields. See
[the model decision](adr/0011-reuse-qualified-models.md).

When auditing types, enumerate declarations, constructors, readers, trait uses and re-exports across
modules. Use configured CodeGraph or Serena tools when available, verifying repository, index and
dirty-source coverage. Reconcile results with source; zero search references do not prove a public,
serialized or trait-dispatched type unused. Record unavailable tool coverage honestly.

Share decoded actions, schema preparation and indexes across rules. Read each required object once,
consume every batch and trailing error, and release a whole physical-file buffer before reading the
next. Retain the original fragments and compact summaries required by reporting and dependent
checks. Justify a cache by avoided work and bounded lifetime; avoid per-rule action copies.

## Verify the rule's evidence boundary

Use [repository testing guidance](../AGENTS/testing.md) and existing public test seams. Cover valid,
corrupt and uncertain inputs, including an independent contradiction beside unavailable evidence.
For history or physical checks, include a control that would fail if current schema, row population,
source cohort or artifact version were substituted. Assert qualification, provenance and coverage
alongside the finding where those distinctions matter.

For behavior-preserving refactors, preserve findings, coverage, ordering, source bytes and output
streams exactly. For behavior changes, review each semantic and printed delta using the
[golden maintenance workflow](../integrity/tests/golden/README.md). Keep original table evidence and
case settings intact when updating expectations; use a separate fixture for an evidence mutation.
