# File identity, mutable recording, and checkpoint suppression

This package proves production file-key equality, mutable file-key recording, and the read-only
deduplication decision used by the parallel checkpoint scan. The contracts reuse the pinned
[Delta protocol's Action Reconciliation rules](../../../protocol/PROTOCOL.md#action-reconciliation):
logical files are identified by `(path, deletion-vector unique ID)`, and a newer action suppresses
an older action for the same identity, including a Remove suppressing a checkpoint Add.

The extracted functions are `FileActionKey::eq`,
`FileActionDeduplicator::check_and_record_seen`, and
`CheckpointDeduplicator::check_and_record_seen`. The mutable method is compiled with
`--cfg=delta_kernel_aeneas`, which removes its two trace calls before macro expansion. Its state
updates and decisions remain unchanged. The key equality underlies scans, incremental scans, and
action reconciliation for checkpoint and compaction workflows. Those broader callers are not
proved by this package.

## Run

With the [pinned tools configured](../../README.md#reproduce), run from the repository root:

```sh
python3 formal/aeneas/scripts/replay_demo.py
python3 formal/aeneas/scripts/probe_replay.py
python3 formal/aeneas/scripts/probe_replay.py --verification-cfg --target file-deduplication
```

The demo extracts the production Cargo package in a disposable worktree, checks for partial Charon
output and unexpected external dependencies, and compiles the generated Lean. It then checks a
frozen proof against equivalent comparison/recording refactors and intentional correctness bugs.

| Rust variant | Required outcome |
| --- | --- |
| Production baseline | Proof and axiom audit pass |
| Compare DV ID before path | Same proof passes with different extracted control flow |
| Reverse the branch layout without changing recording | Same proof passes |
| Record in checkpoint mode instead of commit mode | Mutable recording proof fails |
| Omit recording unseen commit keys | Mutable recording proof fails |
| Report an already-seen commit key as unseen | Mutable recording proof fails |
| Ignore DV ID in equality | Equality proof fails |
| Ignore path in equality | Equality proof fails |
| Never suppress a checkpoint file | Checkpoint membership proof fails |
| Always suppress a checkpoint file | Checkpoint membership proof fails |

Mutants still invoke the same library operations but discard a result, keeping the external
interface fixed. Rejection must happen in a semantic proof after compilation and extraction
succeed. These are seeded bugs, not discovered Kernel bugs. No case-specific proof repair is
installed by the runner.

Fresh baseline extraction must match the checked-in generated files. After an intentional source
change, review the source pins, regenerate with `--refresh-generated`, and review the diff.
Changing pins is not proof evidence. Reports and per-case Rust diffs, extracted code, and
diagnostics are written under `../../build/file_replay`. Neither script modifies production Rust in the
working branch. The probes report extraction outcomes; extraction alone is not a correctness proof.

## Reading the proof

[ReplayProof.lean](ReplayProof.lean) establishes these connected contracts:

- `equality_refines_identity`: for every pair of Rust keys, comparison terminates and returns true
  if and only if their protocol identities are equal.
- `distinct_vectors_do_not_alias` and `distinct_paths_do_not_alias`: changing either component
  makes identities distinct, including `None` versus any `Some` DV ID.
- `equality_matches_add_remove`: Add and Remove use the same reconciliation key regardless of
  payload. The abstraction copies both identity fields without normalizing or repairing them.
- `checkpoint_membership`: the extracted checkpoint method rejects exactly the logical files
  already present in the input set and preserves the entire abstract deduplicator state.
- `checkpoint_refines_protocol`: if that input set represents the keys mentioned by the newer
  history, the method rejects a file exactly when a newer action supersedes it.
- `newer_remove_suppresses_checkpoint` and `unmentioned_checkpoint_not_suppressed`: derive
  suppression by a newer Remove and completeness for files absent from newer actions.

The key proof follows equality branches and Option constructors. An induction over logical set
contents lifts the extracted key comparison to membership. The checkpoint theorem then uses that
result to prove the actual Rust method, and the protocol consequences follow from the independent
`latestAction_eq_none_iff` lemma. Protocol definitions are reused unchanged.

`SeenFor` is an input invariant: the set contains exactly the logical file identities mentioned by
the newer history. Both Adds and Removes contribute keys. It does not assume anything about the
checkpoint decision or output.

[MutableReplay.lean](MutableReplay.lean) establishes that invariant by composing the extracted
mutable method:

- `record_spec`: the Boolean reports prior membership; commit mode records the queried identity;
  other identities and all configuration fields are preserved. Checkpoint mode leaves state intact.
- `recordKeys_spec`: induction over any finite sequence proves that the resulting seen set is
  exactly the initial set union the supplied identities. Repeated identities are allowed.
- `recordKeys_append`: splitting a sequence across batches preserves the resulting state, provided
  the same state is threaded across the boundary.
- `establishes_seen`: an empty initial set, commit mode, and input keys covering the history's
  Add/Remove identities establish `SeenFor`.
- `checkpoint_after_recording`: composing recording with the extracted checkpoint decision rejects
  exactly identities mentioned by newer history. The Remove-suppression and unmentioned-file
  theorems specialize this result.

`recordKeys` is a Lean driver composing extracted calls, not an extracted Rust visitor loop.
`record` applies the generated backward continuation to end the mutable reborrow; simply discarding
that continuation would leave the state connection incomplete. `checkpointView` describes the
required phase handoff; the production constructor and scheduling are not extracted. The caller
must supply every decoded Add/Remove key, start empty, select commit mode, and hand off the same
seen set. Newest-first ordering is needed for first-occurrence output selection, but not for the
seen-set membership theorem. Neither the executor nor scan filters are verified here.

## Library boundary and scope

String and Option equality come from the shared [StdEquality.lean](../../models/StdEquality.lean).
The logical HashSet model in `ReplayGenerated/FunsExternal.lean` invokes the extracted Rust key
comparison through its Eq instance for both membership and insertion; it does not silently
substitute protocol equality. A list represents set contents, with duplicates harmless to
membership observations.
The model trusts Rust's logical set semantics, including the Eq/Hash compatibility required by
HashSet, and does not verify hashing or allocation. A change to the key's hashing implementation
therefore requires review of this assumption even if these membership proofs still pass.

[StdHashing.lean](../../models/StdHashing.lean) supplies shared unobservable hasher-state types and
fails closed on unsupported direct hashing calls. `url.Url` is an uninterpreted payload preserved
without inspection by the extracted method; URL operations are outside extraction. The imported
external definitions are transparent, and the axiom audit checks their transitive dependencies.
An axiom audit does not validate a library model against Rust. rustc, Charon, Aeneas,
standard-library semantics, and Lean's kernel remain trusted.

Paths and DV IDs are already decoded. The proof does not establish correct path normalization,
DV-ID construction, scan predicates, replay order, version selection, or the full snapshot API.
The call-sequence proof does not establish that the production visitor supplies every required
Remove or that its input represents the requested target version.

## Logging configuration and extraction boundary

The verification cfg removes only the mutable method's trace calls and their import. Logging is
assumed observational: logging arguments must remain side-effect free. Subscriber panics,
termination, and other effects are outside the proof. This proves the logging-disabled
configuration, not an equivalence theorem between logging-enabled and disabled binaries. The
normal build retains tracing.

The probe attempts production entry points without hiding application methods:

| Boundary | Extraction result with the pinned tools |
| --- | --- |
| File-key equality | Extracts and is proved here |
| Read-only checkpoint deduplicator | Extracts and is proved here |
| Mutable deduplicator, default configuration | Blocked by dynamic tracing types |
| Mutable deduplicator, `--verification-cfg` | Extracts and is proved here |
| `ActionReconciliationVisitor::check_file_action` | Blocked by mixed recursive declarations |

`tracing/max_level_off` alone leaves unsupported tracing callsite types. The optional
`--without-logging` probe disables the log facade in a disposable manifest and enables
`tracing/max_level_off`; `--optimized-mir` additionally requests compiler simplification. These
configurations still encounter tracing or formatting types. Reports record source hashes,
compiler arguments, and any manifest patch. The successful demo uses the pinned tools with the
source cfg, without either manifest changes or compiler optimization experiments.

The next boundary is the production visitor: decoding and complete key delivery, replay order,
phase transitions, and output selection must be established before claiming snapshot correctness.
