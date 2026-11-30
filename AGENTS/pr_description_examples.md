# PR description examples

Examples for the [PR description guide](pr_description.md). Start with the complete short
descriptions; consult the section examples when needed.

The complete descriptions and testing statements are illustrative. Other excerpts are adapted
from merged PRs in this repository.

## Complete short descriptions

**Good, a small documentation fix:**

```markdown
## What changes

Correct the broken link to the checkpoint guide.

## How do you know it works?

Opened the replacement link and confirmed it reaches the checkpoint guide.
```

The purpose is clear without a separate `## Why`.

**Good, a small internal test-helper fix:**

```markdown
## What changes

The test helper now returns an empty list for empty input; previously it panicked.

## How do you know it works?

The empty-input regression test fails before the fix and passes after it. Nonempty cases still pass.
```

Shows before/after behavior and an executed regression check without extra sections.

## Why

**Good:**

```text
`Snapshot::publish()` currently copies ratified staged commits to published Delta commit files,
but returns a snapshot that still references the staged files. If a connector caches that
snapshot and the staged files are later deleted, scans and other operations on the cached
snapshot fail even though the published Delta commit files still exist.
```

```text
Each Miri shard restores a dependency cache, then recompiles dependencies anyway. That costs
about 1-2 minutes per shard, and a Miri shard is usually the last job to finish in the merge
queue.
```

**Bad:**

```text
Split out a refactor from #NNNN.
```

A pointer. The reader must open another PR to learn why this one exists.

## What changes

**Good:**

```text
`LogSegment::try_new` now drops log compactions that start at or before the checkpoint, matching
its handling of commits. With a checkpoint at version 10, commits 11 and 12, and a compaction
covering versions 3 through 8, the commit cover was `[12, 11, 3.8]`. It is now `[12, 11]`, because
the checkpoint already covers versions 3 through 8.
```

```text
| Expression                           | Before     | After      |
|--------------------------------------|------------|------------|
| ParseJson(NULL)                      | {a: NULL}  | NULL       |
| ParseJson('{}')                      | {a: NULL}  | {a: NULL}  |
| COALESCE(ParseJson(NULL), {a: 42})   | {a: NULL}  | {a: 42}    |
```

The unchanged input distinguishes SQL NULL from valid empty JSON.

**Bad:**

```text
ParseJson(NULL) returns a NULL struct.
```

The reader cannot tell whether this is the old behavior or the change introduced by the PR.

```text
1. snapshot/builder.rs - add freshness flag
2. snapshot/incremental.rs - recompute built_as_latest
3. snapshot/mod.rs - expose is_built_as_latest
```

A file list. It gives a reading order, not a behavior.

## Call path and data flow

**Good, a real log-replay data flow:**

Adapted from [PR #3981](https://github.com/delta-io/delta-kernel-rs/pull/3981). Direct segment
construction retained compactions starting at or before the checkpoint; scans could replay
superseded state. The PR filters them out during construction. Storage listing, snapshot hints,
and incremental construction already filtered these files.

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

This source-derived flow omits intermediate calls; construction and scanning are separate phases.

Use the [shorter summary](#what-changes) instead when the extra flow adds no needed context.

**Bad:**

```text
0: delta_kernel::snapshot::incremental::Snapshot::try_new_from
1: delta_kernel::snapshot::builder::SnapshotBuilder<Mode>::build
... 36 more frames ...
39: core::ops::function::FnOnce::call_once
```

A stack trace alone does not identify the changed step or the data it receives.

## Public API changes

**Good:**

```text
`CommitRangeBuilder::build` now takes `self` instead of `&self`, consuming the builder so its
owned inputs can be moved without cloning. Callers cannot reuse the builder after `build()`;
create a new builder for each range.
```

```text
Rust connectors that detect a missing table by matching `KernelError::EmptyLog` or
`KernelError::InvalidTableLocation` should match `Error::Delta(e)` with
`e.condition() == DeltaErrorCondition::DeltaPathDoesNotExist`.
Silent mismatches: a match on `Error::Kernel(KernelError::EmptyLog)` still compiles, but no
longer matches.
```

```text
Adds `KernelError::UnsupportedFileUri` with an FFI code. Both enums are `#[non_exhaustive]`, so
this is not breaking.
```

**Bad:**

```text
New plan IR enum (`FirstNonNull` aggregate).
```

Names no caller impact or migration.

## Design notes

**Good:**

```text
`UnaryPredicateOp::HasUriScheme` is a predicate rather than a string-valued expression so
callers can use the URI scheme check directly in `CASE WHEN` branches and assertions.
```

**Bad:**

```text
How a review commit range is selected:
  if base is ancestor of head: range = base..head
  else: ...
```

Describes an algorithm without explaining the design rationale.

## How do you know it works?

**Good, what ran and what did not:**

```text
Existing checkpoint tests passed for domain metadata additions, updates, and removals.
Added regressions for remove/re-add and a preceding classic checkpoint, plus expected rejection
of a later standalone checkpoint; these new cases have not been run.
```

**Good, regression evidence:**

```text
Temporarily removing the new checkpoint filter made the regression cases fail; they passed after
restoring it.
```

**Good, an unverified performance claim:**

```text
Not verified here: the speedup. CI on this PR has no cache to restore.
```

**Bad:**

```text
13,103 tests passed.
    cargo +nightly fmt && cargo clippy --workspace --all-features -- -D warnings
    cargo nextest run --workspace --all-features
```

The count and commands do not say which behavior was checked.
