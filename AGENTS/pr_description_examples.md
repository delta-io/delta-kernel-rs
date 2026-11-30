# PR description examples

Annotated examples for the [PR description guide](pr_description.md). Start with the complete
short descriptions; consult the section examples for additional context only when needed.

The complete short descriptions are illustrative. Section examples come from merged PRs in this
repository or paraphrase patterns in them. They are inlined so readers do not need to fetch the
source PRs. The guide contains the authoring rules.

## Complete short descriptions

**Good, a small documentation fix:**

```markdown
## What changes

Correct the broken link to the checkpoint guide.

## How do you know it works?

Opened the replacement link and confirmed it reaches the checkpoint guide.
```

The change explains its purpose. A separate `## Why` would repeat it; call-path and design sections
would add nothing.

**Good, a small internal test-helper fix:**

```markdown
## What changes

The test helper now returns an empty list for empty input; previously it panicked.

## How do you know it works?

The empty-input regression test fails before the fix and passes after it. Nonempty cases still pass.
```

The description distinguishes the failure before the fix from the result after it. Testing covers
the regression and the ordinary case without listing tests or counts. This wording reports executed
validation; if the tests had only been added, it would need to say so instead. No public API
changes, separate motivation, call path, or design notes need explaining here.

These examples show the appropriate amount of detail for their changes. Do not add sections to
make them look more substantial.

## Why

In the last 200 merged PRs, 62 openings said only what the PR does, 39 implied the
cost without stating it, and 15 pointed at another PR instead of giving a reason.

**Good:**

```text
`Snapshot::publish()` currently copies ratified staged commits to published Delta commit files,
but returns a snapshot that still references the staged files. If a connector caches that
snapshot and the staged files are later deleted, scans and other operations on the cached
snapshot fail even though the published Delta commit files still exist.
```
Today's behavior, the trigger, and the connector that hits it. (fix)

```text
Exposing a `PlanExecutor` currently makes Kernel use declarative protocol and metadata (P&M)
replay. An executor limited to file scans and storage I/O, such as a Hadoop-backed executor,
therefore cannot build snapshots without also implementing relational P&M plans.
```
What callers cannot do today, and which kind of caller is blocked. (feat)

```text
Each Miri shard restores a dependency cache, then recompiles dependencies anyway. That costs
about 1-2 minutes per shard, and a Miri shard is usually the last job to finish in the merge
queue.
```
The wasted work, its cost in minutes, and who waits for it. (ci)

```text
At some point in the past, `ParsedLogPath::try_from` returned Err for invalid/unknown log paths.
But all the invalid cases have since changed to `Ok(None)` instead, leaving behind unnecessary
complexity.
```
The stale behavior and the complexity it leaves at every call site. (refactor, chore)

```text
Add debug logging for snapshot construction so failures are easier to diagnose.
```
For a small logging-only PR, this may be enough motivation. Add the specific diagnostic gap only
when it helps explain the logging change; do not invent a cost or affected caller to fill `## Why`.

**Medium:**

```text
Snapshot hints now accept compacted log paths.
```
The new behavior is clear, but the reason is not. Explain the old behavior and its consequence if
`## What changes` does not already do so. Otherwise omit `## Why` rather than repeating that
explanation.

**Bad:**

```text
Catch panics in the exported FFI functions with an inline closure.
```
Mechanism only. It never says what happens today when a panic crosses the FFI boundary.

```text
Split out a refactor from #NNNN.
```
A pointer. The reader must open another PR to learn why this one exists.

```text
Renamed, added, and removed the following manifest fields: ...
```
A field inventory. No mismatch, wrong result, or failing caller is named.

## What changes

**Good:**

```text
`LogSegment::try_new` now drops log compactions that start at or before the checkpoint, matching
its handling of commits. With a checkpoint at version 10, commits 11 and 12, and a compaction
covering versions 3 through 8, the commit cover was `[12, 11, 3.8]`. It is now `[12, 11]`, because
the checkpoint already covers versions 3 through 8.
```
The old and new commit covers make the difference explicit on concrete data. For a small PR, this
can supply the change and its reason; a separate `## Why` or call-path section may be unnecessary.

```text
| Expression                           | Before     | After      |
|--------------------------------------|------------|------------|
| ParseJson(NULL)                      | {a: NULL}  | NULL       |
| ParseJson('{}')                      | {a: NULL}  | {a: NULL}  |
| COALESCE(ParseJson(NULL), {a: 42})   | {a: NULL}  | {a: 42}    |
```
Before and after on the inputs that matter, including the one that does not change.

```text
This PR exposes them as `MaxUnpublishedCommitsExceeded`, allowing connectors to recognize when
they need to publish ratified, unpublished commits before retrying ratification.
```
The new behavior and what the caller can now do with it.

**Medium:**

```text
Expose a report method with statistics and partition options, timezone, collations, filter
presence, replay base and version, and selected commit bounds. Follow-up: #NNNN.
```
A field inventory and a pointer. What a caller does with the report, and what it could not do
before, is missing.

**Bad:**

```text
ParseJson(NULL) returns a NULL struct.
```
Without context, a reviewer cannot tell whether this is the old behavior, the new behavior, or a
problem the PR fixes. State the before/after difference, as in the table above. No fixed sentence
formula is needed.

```text
1. snapshot/builder.rs - add freshness flag
2. snapshot/incremental.rs - recompute built_as_latest
3. snapshot/mod.rs - expose is_built_as_latest
```
A file list. It gives a reading order, not a behavior.

```text
The main implementation idea is: (1) build the plan from the schema, (2) walk the plan nodes,
(3) emit the validation operators ...
```
Names implementation steps without explaining what the resulting validation does for the caller.

```text
- Impact: a retried reviewer starts from the same input as a first attempt.
- Benefit: a retried reviewer starts from the same input as a first attempt.
```
Labeled bullets that restate each other. One sentence carries the same information.

## Call path and data flow

**Good, a real log-replay data flow:**

Adapted from [PR #3981](https://github.com/delta-io/delta-kernel-rs/pull/3981). Direct segment
construction retained log compactions starting at or before the checkpoint. Scans could then replay
those compactions before the checkpoint and reintroduce superseded state. The PR filters them out
during construction. Storage listing, snapshot hints, and incremental construction already applied
this bound; the change protects direct construction.

The flow below shows a scan without adaptive metadata:

```text
Input: checkpoint 10; commits 11, 12; log compaction 3-8
Construction: LogSegment::try_new -> try_new_impl       * changed retention bound
  -> retained LogSegment files exclude compaction 3-8
Later scan: Scan::scan_metadata -> replay_for_scan_metadata
  -> read_scan_commit_actions -> find_commit_cover
  -> selected commit/compaction actions, then checkpoint actions
Consumer: scan_metadata_inner builds scan metadata from those actions
Before: commit cover [12, 11, 3.8], then checkpoint 10
After:  commit cover [12, 11], then checkpoint 10
```

This source-derived flow abbreviates intermediate calls; construction and scanning are separate
phases, not one call stack. It connects the changed retention rule to the unchanged consumer and
shows the effect on concrete data. It is not an executed trace.

Include this level of detail only when that relationship matters to the review. If the shorter
[What changes example](#what-changes) is enough, omit the call-path section.

**Bad:**

```text
0: delta_kernel::snapshot::incremental::Snapshot::try_new_from
1: delta_kernel::snapshot::builder::SnapshotBuilder<Mode>::build
... 36 more frames ...
39: core::ops::function::FnOnce::call_once
```
A pasted stack trace. Nothing is marked, so the reviewer cannot tell what changed or what data
reaches each frame.

## Public API changes

In the last 200 merged PRs, 25 of 48 breaking PRs gave the caller no migration step.

**Good:**

```text
`CommitRangeBuilder::build` now takes `self` instead of `&self`, consuming the builder so its
owned inputs can be moved without cloning. Callers cannot reuse the builder after `build()`;
create a new builder for each range.
```
The signature change, the caller step, and the reason, in three sentences.

```text
Rust connectors that detect a missing table by matching `KernelError::EmptyLog` or
`KernelError::InvalidTableLocation` should match `Error::Delta(e)` with
`e.condition() == DeltaErrorCondition::DeltaPathDoesNotExist`.
Silent mismatches: a match on `Error::Kernel(KernelError::EmptyLog)` still compiles, but no
longer matches.
```
The replacement match, and a warning about code that compiles and silently stops working.

```text
`FfiStatsOptions` becomes a tagged union, and the setter now takes an options pointer and an
engine handle and returns `ExternResult`. Connectors must regenerate headers and update calls
together with the library.
```
An FFI change: the ABI shape, the regeneration step, and the ownership rule.

```text
Adds `KernelError::UnsupportedFileUri` with an FFI code. Both enums are `#[non_exhaustive]`, so
this is not breaking.
```
An additive change that says in one clause why it is safe.

**Medium:**

```text
`ScanMetadata` gains a private field, so code outside Kernel can no longer build it with a
struct literal.
```
The break is named; the replacement constructor is not.

```text
The create and update builders now require the `data_change` value. Callers pass the value they
previously got by default.
```
The migration is given; the reason the default was removed is not.

**Bad:**

```text
New plan IR enum (`FirstNonNull` aggregate).
```
Names-only for a `feat!`. Nothing about how exhaustive matches or executors must handle it.

```text
(A public API changed, but only a "Breaking:" list appears under What changes.)
```
The public API change is described outside the section reviewers and tooling look for.

```text
<!-- Uncomment this section if there are any changes affecting public APIs ... -->
```
The template comment left in place. The heading renders with no text.

## Design notes

**Good:**

```text
It is a predicate rather than a string-valued expression because no caller needs the scheme
itself, and a predicate drops straight into `CASE WHEN` branches and assert conditions.
```
The alternative and the reason it lost, in one sentence.

```text
Building the new checkpoint action always looks up the latest checkpoint action, and that lookup
already fails for this case, so this PR just adds a test for it rather than a separate check.
```
Records that an existing lookup is the guard, which the code does not say.

```text
Going even higher would bring in a couple more relevant language goodies, but it's not worth
jumping ahead of the rest of the ecosystem just to use them.
```
A rejected option with its reason: why the version stops where it does.

**Medium:**

```text
Keeps the restriction added in the earlier PR rather than restoring the older behavior.
```
A decision and its alternative, with no reason.

```text
Removing properties is left to a separate PR (#NNNN).
```
A scope cut with a pointer and no reason for the cut.

**Bad:**

```text
How a review commit range is selected:
  if base is ancestor of head: range = base..head
  else: ...
```
Pseudo-code of the function under a design label. The function belongs in the source.

## How do you know it works?

In the last 200 merged PRs, 74 testing sections were a
single line naming no behavior, and 26 more listed commands or counts.

**Good:**

```text
- `leaf_filter_reads_only_leaves_the_stats_cannot_rule_out`: a table of comparisons, junctions,
  IS [NOT] NULL, strings, NaN counts, signed zero and sub-millisecond timestamps.
- Reader tests: a ruled-out leaf points at a file that does not exist, so the read fails if it
  is opened.
```
The coverage identifies the relevant comparisons and a failure that would expose an incorrect
skip. This excerpt describes coverage; an actual description must also make clear whether it ran.

```text
- Domain metadata adds, updates, removes, and remove then re-add end up in the new checkpoint
  action.
- A classic checkpoint before the checkpoint action works, and a standalone checkpoint after it
  is rejected.
```
The coverage describes the state transitions and an accept/reject pair. It does not by itself
claim those tests were run.

```text
Temporarily removing the new checkpoint filter made the regression cases fail; they passed after
restoring it.
```
A result that could have failed: the change is shown to be what makes the tests pass.

```text
Not verified here: the speedup. CI on this PR has no cache to restore.
```
An honest gap: the unchecked claim, and why it cannot be checked in this PR.

**Medium:**

```text
All 94 relevant tests pass. Cases covered: concurrent callers waiting on one load, cache reuse
without discovery reads, retry after an error, invalid sidecar sizes.
```
The behaviors are useful evidence, but the count adds nothing. Lead with those behaviors and what
the results establish; mention unrun scenarios only when the gap matters to this change.

```text
- `tests/nested_nulls.rs`: reordered sub-fields, null file rows, sliced lists.
- `tests/list_views.rs`: list views, fixed-size lists, null map slots.
```
Behaviors are there, but each bullet leads with a file name instead of the behavior.

**Bad:**

```text
All new and existing tests pass.
```
Names no behavior or edge case, so reviewers cannot assess what the passing result establishes.

```text
13,103 tests passed.
    cargo +nightly fmt && cargo clippy --workspace --all-features -- -D warnings
    cargo nextest run --workspace --all-features
```
A count and a command block in place of the behaviors the tests protect.

```text
Many existing unit tests cover this code.
```
Names no relevant behavior or result, so it gives reviewers no evidence to assess.
